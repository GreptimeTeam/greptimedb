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

//! Narthex reader access to shared SST metadata, byte pages, and cached files.

use std::num::NonZeroU64;
use std::ops::Range;
use std::sync::Arc;
use std::time::Instant;

use common_cache::page::PageLayout;
use datatypes::arrow::datatypes::SchemaRef;
use snafu::IntoError;
use store_api::storage::FileId;

use crate::cache::file_cache::{FileCacheRef, FileType, IndexKey};
use crate::cache::index::result_cache::{IndexResultCache, SeriesIndexKey};
#[cfg(feature = "enterprise")]
use crate::cache::remote_cache::{ObjectKind, RemoteCacheRef, RemoteReadContext, RemoteReadTarget};
use crate::cache::sst_page::{PageReadMode, SstPageCache};
use crate::cache::write_cache::WriteCacheRef;
use crate::cache::{
    CacheManagerRef, CacheStrategy, DecodedMeta, MetaValue, NarthexPrefilterBlock, PrefilterKey,
    SstDecodedMetaCache, SstDecodedMetaKey, UsageRegistration,
};
use crate::error::Result;
use crate::metrics::{CACHE_HIT, CACHE_MISS};
use crate::read::scan_util::{FetchIo, SourceIoRef};
use crate::series_index::columnar as series;
use crate::series_index::samples;
use crate::sst::byte_range;

/// Identifies one immutable part across the metadata and byte caches.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(crate) struct NarthexPartKey {
    /// The region and file prefix further distinguish samples at different locations.
    pub(crate) samples_location: Option<(store_api::storage::RegionId, Arc<str>)>,
    pub(crate) generation: FileId,
    pub(crate) part_id: u32,
}

// Published Narthex file generations are immutable.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(crate) enum MetadataIdentity {
    SeriesCatalog(FileId),
    SamplesTails(crate::sst::file::RegionFileId),
    SeriesTrailer(NarthexPartKey),
    SamplesDirectory(NarthexPartKey),
    SamplesKeyFrame {
        part: NarthexPartKey,
        range: std::ops::Range<u64>,
        decoded: usize,
    },
    SeriesPage {
        part: NarthexPartKey,
        reference: series::PageReference,
        depth: u32,
    },
    SamplesPage {
        part: NarthexPartKey,
        reference: samples::PageReference,
        depth: u32,
    },
}

impl MetadataIdentity {
    /// Returns the file that holds the metadata.
    pub(crate) fn file_id(&self) -> FileId {
        match self {
            Self::SeriesCatalog(file_id) => *file_id,
            Self::SamplesTails(file_id) => file_id.file_id(),
            Self::SeriesTrailer(part)
            | Self::SamplesDirectory(part)
            | Self::SamplesKeyFrame { part, .. }
            | Self::SeriesPage { part, .. }
            | Self::SamplesPage { part, .. } => part.generation,
        }
    }
}

pub(crate) const COLUMNAR_META: &str = "columnar_metadata";
const SAMPLE_KEY_FRAME: &str = "columnar_sample_key_frame";

#[derive(Clone)]
pub(crate) enum NarthexMetadata {
    SeriesCatalog(Arc<(Arc<series::Catalog>, SchemaRef)>),
    SamplesTails(Arc<samples::reader::SamplesDescriptor>),
    SeriesTrailer(Arc<series::Trailer>),
    SamplesDirectory(Arc<Vec<samples::Group>>),
    SamplesKeyFrame(bytes::Bytes),
    SeriesPage(Arc<series::Page>),
    SamplesPage(Arc<samples::CachedPage>),
}

pub(crate) trait MetadataValue: Sized {
    fn wrap(value: Arc<Self>) -> NarthexMetadata;
    fn extract(value: NarthexMetadata) -> Arc<Self>;
}

macro_rules! metadata_value {
    ($ty:ty, $variant:ident) => {
        impl MetadataValue for $ty {
            fn wrap(value: Arc<Self>) -> NarthexMetadata {
                NarthexMetadata::$variant(value)
            }
            fn extract(value: NarthexMetadata) -> Arc<Self> {
                let NarthexMetadata::$variant(value) = value else {
                    unreachable!("metadata identity selects its value kind")
                };
                value
            }
        }
    };
}
metadata_value!((Arc<series::Catalog>, SchemaRef), SeriesCatalog);
metadata_value!(samples::reader::SamplesDescriptor, SamplesTails);
metadata_value!(series::Trailer, SeriesTrailer);
metadata_value!(Vec<samples::Group>, SamplesDirectory);
metadata_value!(series::Page, SeriesPage);
metadata_value!(samples::CachedPage, SamplesPage);

#[derive(Clone)]
pub(crate) struct DecodedValue {
    value: NarthexMetadata,
    pub(crate) weight: u32,
}

#[cfg(test)]
impl DecodedValue {
    pub(crate) fn empty_directory(weight: u32) -> Self {
        Self {
            value: NarthexMetadata::SamplesDirectory(Arc::default()),
            weight,
        }
    }
}

/// Purpose of a Narthex byte range, so a shared cache can classify its slice.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum SliceKind {
    /// Part header, trailer, catalog or tail.
    Metadata,
    /// Metadata pages, key frames and series column chunks.
    Index,
    /// Sample column payload and IPC data.
    Data,
}

/// Classifies the absolute byte ranges of one immutable part.
///
/// A samples part holds a header, then for every group its column payload area
/// followed by its key and metadata areas, and finally the tail. A read can
/// cross those areas -- an IPC read-ahead window does -- so the ranges are
/// split at the boundaries and each piece keeps the purpose of its own bytes.
#[derive(Clone)]
pub(crate) enum SliceSpans {
    Uniform(SliceKind),
    /// A samples part classified from the directory every stream of a scan shares.
    ///
    /// A multi-ID read has no per-stream group subset, so it classifies its ranges
    /// against the shared group list instead of rebuilding a boundary table per stream.
    Groups(Arc<Vec<samples::Group>>),
    /// A samples part classified from its fixed-width directory on demand.
    ///
    /// A single-ID read decodes only the groups it selects, so an aligned page
    /// that reaches a neighbouring group walks the directory by byte position
    /// instead of needing the whole part inventory.
    Directory(samples::PartTailIndex),
}

impl SliceSpans {
    /// Appends the pieces of `range`, split at every boundary it crosses, in order.
    ///
    /// The error only describes a damaged directory entry, so a caller that wants to
    /// serve the request without a shared route can discard the pieces.
    fn split_into(
        &self,
        range: &Range<u64>,
        pieces: &mut Vec<(SliceKind, Range<u64>)>,
    ) -> Result<()> {
        if range.is_empty() {
            return Ok(());
        }
        match self {
            Self::Uniform(kind) => {
                pieces.push((*kind, range.clone()));
                Ok(())
            }
            Self::Groups(groups) => split_at_groups(groups, range, pieces),
            Self::Directory(directory) => split_at_directory(directory, range, pieces),
        }
    }
}

/// Appends the pieces of `range` from the shared group list of one samples part.
fn split_at_groups(
    groups: &[samples::Group],
    range: &Range<u64>,
    pieces: &mut Vec<(SliceKind, Range<u64>)>,
) -> Result<()> {
    // Group starts are contiguous, so the group holding `range.start` is the last one
    // that starts at or before it.
    let first = groups
        .partition_point(|group| group.start <= range.start)
        .saturating_sub(1);
    let areas = groups[first..]
        .iter()
        .map(|group| -> Result<(u64, u64)> { Ok((group.payload_end, group.root.payload.end()?)) });
    split_areas(range, pieces, areas)
}

/// Appends the pieces of `range` from the fixed-width directory of one samples part.
fn split_at_directory(
    directory: &samples::PartTailIndex,
    range: &Range<u64>,
    pieces: &mut Vec<(SliceKind, Range<u64>)>,
) -> Result<()> {
    let areas = directory.groups_from(range.start)?.map(|group| {
        let group = group?;
        Ok((group.payload_end, group.root.payload.end()?))
    });
    split_areas(range, pieces, areas)
}

/// Appends the pieces of `range` from the payload and index area of every group it
/// reaches.
///
/// `areas` yields `(payload_end, group_end)` in file order, starting with a group that
/// holds `range.start`. Both classifiers share this loop, so no group boundary is
/// computed twice, and a damaged entry ends it before any piece goes missing.
fn split_areas<I>(
    range: &Range<u64>,
    pieces: &mut Vec<(SliceKind, Range<u64>)>,
    areas: I,
) -> Result<()>
where
    I: IntoIterator<Item = Result<(u64, u64)>>,
{
    let mut position = range.start;
    // The header is metadata and needs no directory entry.
    if position < samples::HEADER_SIZE {
        let end = samples::HEADER_SIZE.min(range.end);
        pieces.push((SliceKind::Metadata, position..end));
        position = end;
    }
    let mut areas = areas.into_iter();
    while position < range.end {
        // Pull one group at a time, so a range that ends early never decodes the entries
        // past it.
        let Some(area) = areas.next() else {
            // Past the last group only the metadata tail remains.
            pieces.push((SliceKind::Metadata, position..range.end));
            return Ok(());
        };
        let (payload_end, group_end) = area?;
        // One decode yields both areas of the group.
        for (kind, end) in [
            (SliceKind::Data, payload_end),
            (SliceKind::Index, group_end),
        ] {
            let end = end.min(range.end);
            if position < end {
                pieces.push((kind, position..end));
                position = end;
            }
        }
    }
    Ok(())
}

/// Selects the caches a Narthex reader may access for a given operation.
#[derive(Clone)]
pub(crate) struct NarthexCache {
    memory: MemoryCache,
    disk: Option<WriteCacheRef>,
    download_on_miss: bool,
    /// Read route through the shared cache and the scan-wide identity its
    /// objects carry. `None` keeps every read on the object store.
    #[cfg(feature = "enterprise")]
    shared: Option<SharedRoute>,
}

/// Shared cache of one scan together with what only the scan knows.
#[cfg(feature = "enterprise")]
#[derive(Clone)]
struct SharedRoute {
    cache: RemoteCacheRef,
    context: RemoteReadContext,
}

#[derive(Clone)]
enum MemoryCache {
    All(CacheManagerRef),
    MetadataOnly(CacheManagerRef),
    /// Local series merges reuse completed pages without populating any cache.
    LookupOnly(SstPageCache),
    Disabled,
}

impl CacheStrategy {
    /// Selects Narthex read caches for the current scan.
    pub(crate) fn narthex_cache(&self) -> Option<NarthexCache> {
        match self {
            Self::EnableAll(manager) => Some(NarthexCache::local(
                MemoryCache::All(manager.clone()),
                manager.write_cache().cloned(),
                true,
            )),
            Self::BulkOnce(manager) => Some(NarthexCache::local(
                MemoryCache::MetadataOnly(manager.clone()),
                manager.write_cache().cloned(),
                false,
            )),
            Self::Compaction(manager) => NarthexCache::maintenance(manager.write_cache()),
            Self::Disabled => None,
        }
    }
}

impl NarthexCache {
    fn local(memory: MemoryCache, disk: Option<WriteCacheRef>, download_on_miss: bool) -> Self {
        Self {
            memory,
            disk,
            download_on_miss,
            #[cfg(feature = "enterprise")]
            shared: None,
        }
    }

    /// Adds the shared-cache read route to the selected caches.
    ///
    /// `cache` may be `None`: a maintenance or merge pass has no local write
    /// cache, and the shared cache then serves those reads alone.
    #[cfg(feature = "enterprise")]
    pub(crate) fn with_remote(
        cache: Option<Self>,
        remote: Option<RemoteCacheRef>,
        context: RemoteReadContext,
    ) -> Option<Self> {
        let Some(remote) = remote else {
            return cache;
        };
        let shared = SharedRoute {
            cache: remote,
            context,
        };
        Some(match cache {
            Some(mut cache) => {
                cache.shared = Some(shared);
                cache
            }
            None => Self {
                memory: MemoryCache::Disabled,
                disk: None,
                download_on_miss: false,
                shared: Some(shared),
            },
        })
    }

    /// Returns the shared-cache identity of one part, when this reader has a route.
    #[cfg(feature = "enterprise")]
    fn shared_target(
        &self,
        file: &crate::sst::file::FileHandle,
        kind: FileType,
        path: &str,
        size: u64,
    ) -> Option<Arc<RemoteReadTarget>> {
        let shared = self.shared.as_ref()?;
        Some(Arc::new(RemoteReadTarget {
            cache: shared.cache.clone(),
            object: shared.context.object_for(
                file.meta_ref(),
                path.to_owned(),
                size,
                object_kind(kind),
            ),
        }))
    }

    /// Allows maintenance reads to use files already present on disk.
    pub(crate) fn maintenance(disk: Option<&WriteCacheRef>) -> Option<Self> {
        Some(Self::local(
            MemoryCache::Disabled,
            Some(disk?.clone()),
            false,
        ))
    }

    /// Keeps file-cache fallback and leaves decoded metadata and downloads disabled.
    pub(crate) fn series_merge(manager: &CacheManagerRef) -> Option<Self> {
        let Some(pages) = &manager.page_cache else {
            return Self::maintenance(manager.write_cache());
        };
        Some(Self::local(
            MemoryCache::LookupOnly(pages.clone()),
            manager.write_cache().cloned(),
            false,
        ))
    }

    /// Returns the write cache used for local reads and merged output.
    pub(crate) fn write_cache(&self) -> Option<&WriteCacheRef> {
        self.disk.as_ref()
    }

    /// Allows preloading while the decoded metadata cache has spare capacity.
    pub(crate) fn preload(manager: &CacheManagerRef) -> Option<Self> {
        let cache = manager.sst_decoded_meta_cache.as_ref()?;
        if manager.columnar_load_metrics.is_none() || cache.weighted_size() >= cache.capacity() {
            return None;
        }
        Some(Self::local(
            MemoryCache::All(manager.clone()),
            manager.write_cache().cloned(),
            false,
        ))
    }

    /// Whether decoded metadata is retained after a read.
    pub(crate) fn retains_metadata(&self) -> bool {
        self.metadata_manager()
            .is_some_and(|manager| manager.sst_decoded_meta_cache.is_some())
    }

    fn metadata_manager(&self) -> Option<&CacheManagerRef> {
        match &self.memory {
            MemoryCache::All(manager) | MemoryCache::MetadataOnly(manager) => Some(manager),
            MemoryCache::LookupOnly(_) | MemoryCache::Disabled => None,
        }
    }

    fn data_manager(&self) -> Option<&CacheManagerRef> {
        match &self.memory {
            MemoryCache::All(manager) => Some(manager),
            _ => None,
        }
    }
}

/// One slot per requested range: the bytes the shared cache answered, or `None`
/// where the caller must read the object store.
type SharedSlots = Vec<Option<bytes::Bytes>>;

/// Byte chunk every reader this module opens splits its ranges into.
const READ_CHUNK: usize = 256 * 1024;

/// Reads each immutable object locally when resident. The remote reader retains
/// its coalescing options and serves the same ranges on eviction. Ranges the
/// file cache cannot answer are looked up in the shared cache before the object
/// store, and only what the store serves queues a refill.
#[derive(Clone)]
pub(crate) struct ObjectReader {
    io: Option<SourceIoRef>,
    remote: object_store::Reader,
    refill_on_read: bool,
    coalesce_local_ranges: bool,
    refill: Option<Arc<NarthexRefill>>,
    local: Option<(FileCacheRef, IndexKey)>,
    /// Shared Series part of this reader, so disjoint misses of a genuine partial hit
    /// can be fetched without coalescing. `None` for every other read.
    #[cfg(feature = "enterprise")]
    shared_series: Option<Arc<SharedSeries>>,
    /// Shared-cache route of this object. `None` reads the object store directly.
    #[cfg(feature = "enterprise")]
    shared: Option<Arc<RemoteReadTarget>>,
}

/// Store and path of a shared Series part, shared by the reader clones of one part.
#[cfg(feature = "enterprise")]
struct SharedSeries {
    store: object_store::ObjectStore,
    path: Arc<str>,
}

struct NarthexRefill {
    store: object_store::ObjectStore,
    path: String,
    size: u64,
    pin: crate::sst::file::FileHandle,
    queued: std::sync::atomic::AtomicBool,
}

impl FetchIo {
    fn record<'a>(
        &mut self,
        elapsed: std::time::Duration,
        buffers: impl IntoIterator<Item = &'a bytes::Bytes>,
    ) {
        self.elapsed += elapsed;
        for bytes in buffers {
            if !bytes.is_empty() {
                self.ranges += 1;
                self.bytes += bytes.len() as u64;
            }
        }
    }
}

impl ObjectReader {
    /// Binds only the stream's copy. Shared part readers remain uninstrumented.
    pub(crate) fn with_io(mut self, io: Option<SourceIoRef>) -> Self {
        self.io = io;
        self
    }

    fn start_fetch(&self) -> Option<(&SourceIoRef, Instant)> {
        self.io.as_ref().map(|io| (io, Instant::now()))
    }

    pub(crate) async fn open(
        cache: Option<&NarthexCache>,
        file: Option<&crate::sst::file::FileHandle>,
        kind: FileType,
        store: &object_store::ObjectStore,
        path: &str,
        size: u64,
    ) -> Result<Self> {
        use snafu::ResultExt;
        let download = cache.is_some_and(|c| c.download_on_miss);
        let local = cache
            .and_then(NarthexCache::write_cache)
            .zip(file)
            .map(|(cache, file)| {
                let disk = cache.file_cache();
                let key = IndexKey::new(file.region_id(), file.file_id().file_id(), kind);
                (disk, key)
            });
        let refill = file.filter(|_| download && local.is_some()).map(|file| {
            Arc::new(NarthexRefill {
                store: store.clone(),
                path: path.to_owned(),
                size,
                pin: file.clone(),
                queued: false.into(),
            })
        });
        let gap = match (kind, cache.map(|c| &c.memory)) {
            // OpenDAL splits each merged range into chunks. Skipping a cached
            // gap of at least one chunk can never add a request. Smaller gaps
            // stay coalesced to avoid fragmenting a sequential merge.
            (FileType::Series(_), Some(MemoryCache::LookupOnly(_))) => READ_CHUNK - 1,
            (FileType::Series(_), _) => byte_range::MERGE_GAP,
            _ => 0,
        };
        let remote = Self::reader(store, path, gap)
            .await
            .context(crate::error::OpenDalSnafu)?;
        #[cfg(feature = "enterprise")]
        let shared =
            file.and_then(|file| cache.and_then(|c| c.shared_target(file, kind, path, size)));
        // Only a shared Series part may need a second, uncoalesced reader.
        #[cfg(feature = "enterprise")]
        let shared_series = shared
            .as_ref()
            .filter(|_| matches!(kind, FileType::Series(_)))
            .map(|shared| {
                Arc::new(SharedSeries {
                    store: store.clone(),
                    path: Arc::from(shared.object.path.as_str()),
                })
            });
        Ok(Self {
            io: None,
            remote,
            refill_on_read: false,
            coalesce_local_ranges: false,
            local,
            refill,
            #[cfg(feature = "enterprise")]
            shared_series,
            #[cfg(feature = "enterprise")]
            shared,
        })
    }

    /// Opens the object with this module's chunking and the given coalescing gap.
    async fn reader(
        store: &object_store::ObjectStore,
        path: &str,
        gap: usize,
    ) -> object_store::Result<object_store::Reader> {
        store
            .reader_with(path)
            .concurrent(byte_range::FETCH_PARALLELISM)
            .chunk(READ_CHUNK)
            .gap(gap)
            .await
    }

    /// Enables refill on a miss for payload reads.
    pub(crate) fn with_refill(mut self) -> Self {
        self.refill_on_read = true;
        self
    }

    /// Queues a download of the whole object when this reader refills on read and
    /// a write cache can hold it.
    fn queue_refill(&self) {
        if !self.refill_on_read {
            return;
        }
        if let (Some(refill), Some((disk, key))) = (&self.refill, &self.local)
            && !refill
                .queued
                .swap(true, std::sync::atomic::Ordering::Relaxed)
        {
            disk.queue_download(
                *key,
                refill.path.clone(),
                refill.store.clone(),
                refill.size,
                Some(refill.pin.clone()),
            );
        }
    }

    pub(crate) fn has_shared_cache(&self) -> bool {
        #[cfg(feature = "enterprise")]
        {
            self.shared.is_some()
        }
        #[cfg(not(feature = "enterprise"))]
        {
            false
        }
    }

    /// Reader for the misses of a genuine partial hit, or `None` for the ordinary one.
    ///
    /// A single miss cannot merge across cached bytes and Samples already read without
    /// a gap, so only a shared Series part with several disjoint misses reopens it.
    async fn miss_reader(
        &self,
        cached: bool,
        missing: usize,
    ) -> object_store::Result<Option<object_store::Reader>> {
        #[cfg(feature = "enterprise")]
        {
            if cached
                && missing > 1
                && let Some(series) = self.shared_series.as_ref()
            {
                return Self::reader(&series.store, &series.path, 0).await.map(Some);
            }
        }
        #[cfg(not(feature = "enterprise"))]
        let _ = (cached, missing);
        Ok(None)
    }

    pub(crate) async fn fetch(
        &self,
        kind: SliceKind,
        ranges: Vec<std::ops::Range<u64>>,
    ) -> object_store::Result<Vec<bytes::Bytes>> {
        if ranges.iter().all(Range::is_empty) {
            return Ok(vec![bytes::Bytes::new(); ranges.len()]);
        }
        if !self.has_shared_cache() {
            return self.fetch_direct(ranges).await;
        }
        let pieces = ranges
            .into_iter()
            .map(|range| (kind, range))
            .collect::<Vec<_>>();
        self.fetch_pieces(&pieces).await
    }

    /// Reads the original ranges from the local file or object store without classifying them.
    async fn fetch_direct(
        &self,
        ranges: Vec<std::ops::Range<u64>>,
    ) -> object_store::Result<Vec<bytes::Bytes>> {
        if ranges.iter().all(Range::is_empty) {
            return Ok(vec![bytes::Bytes::new(); ranges.len()]);
        }
        if let Some(bytes) = self.fetch_local(&ranges).await {
            return Ok(bytes);
        }
        self.fetch_origin(ranges).await
    }

    /// Reads the original ranges from the object store after a local cache miss.
    async fn fetch_origin(
        &self,
        ranges: Vec<std::ops::Range<u64>>,
    ) -> object_store::Result<Vec<bytes::Bytes>> {
        if ranges.iter().all(Range::is_empty) {
            return Ok(vec![bytes::Bytes::new(); ranges.len()]);
        }
        self.queue_refill();
        self.fetch_store(&self.remote, ranges).await
    }

    async fn fetch_store(
        &self,
        reader: &object_store::Reader,
        ranges: Vec<Range<u64>>,
    ) -> object_store::Result<Vec<bytes::Bytes>> {
        let timer = self.start_fetch();
        let result = byte_range::fetch_from_reader(reader, ranges).await;
        if let Some((io, started)) = timer {
            let elapsed = started.elapsed();
            io.lock()
                .unwrap()
                .store
                .record(elapsed, result.iter().flatten());
        }
        result
    }

    /// Fetches one buffer per piece, in request order. A piece carries its own
    /// purpose, so one request may mix slices of one object.
    async fn fetch_pieces(
        &self,
        pieces: &[(SliceKind, std::ops::Range<u64>)],
    ) -> object_store::Result<Vec<bytes::Bytes>> {
        if pieces.iter().all(|(_, range)| range.is_empty()) {
            return Ok(vec![bytes::Bytes::new(); pieces.len()]);
        }
        let ranges = pieces
            .iter()
            .map(|(_, range)| range.clone())
            .collect::<Vec<_>>();
        if let Some(bytes) = self.fetch_local(&ranges).await {
            return Ok(bytes);
        }
        self.fetch_remote_pieces(pieces).await
    }

    /// Fetches one buffer per piece from the shared cache and object store after a local miss.
    async fn fetch_remote_pieces(
        &self,
        pieces: &[(SliceKind, std::ops::Range<u64>)],
    ) -> object_store::Result<Vec<bytes::Bytes>> {
        if pieces.iter().all(|(_, range)| range.is_empty()) {
            return Ok(vec![bytes::Bytes::new(); pieces.len()]);
        }
        let ranges = pieces
            .iter()
            .map(|(_, range)| range.clone())
            .collect::<Vec<_>>();
        let Some(mut slots) = self.shared_slices(pieces).await else {
            return self.fetch_origin(ranges).await;
        };
        let mut cached = false;
        let mut missing = Vec::new();
        for (index, range) in ranges.iter().enumerate() {
            if slots[index].is_some() {
                // An empty range only leaves a placeholder; it is not a cache hit.
                cached |= !range.is_empty();
            } else {
                missing.push(range.clone());
            }
        }
        if !missing.is_empty() {
            // A whole-part refill would download the bytes the shared cache just served.
            if !cached {
                self.queue_refill();
            }
            // The ordinary reader would merge a gap across the bytes the cache already
            // answered, so the disjoint misses of a genuine partial hit stay separate.
            let reader = self.miss_reader(cached, missing.len()).await?;
            let fetched = self
                .fetch_store(reader.as_ref().unwrap_or(&self.remote), missing)
                .await?;
            let mut fetched = fetched.into_iter();
            for slot in slots.iter_mut().filter(|slot| slot.is_none()) {
                *slot = fetched.next();
            }
        }
        slots
            .into_iter()
            .collect::<Option<Vec<_>>>()
            .ok_or_else(|| {
                object_store::Error::new(
                    object_store::ErrorKind::Unexpected,
                    "missing Narthex range response",
                )
            })
    }

    /// Answers the pieces the shared cache holds, or `None` without a route.
    async fn shared_slices(
        &self,
        pieces: &[(SliceKind, std::ops::Range<u64>)],
    ) -> Option<SharedSlots> {
        #[cfg(feature = "enterprise")]
        if let Some(shared) = &self.shared {
            let timer = self.start_fetch();
            let slots =
                crate::cache::remote_cache::read_slices(&shared.cache, &shared.object, pieces)
                    .await;
            if let Some((io, started)) = timer {
                let elapsed = started.elapsed();
                io.lock()
                    .unwrap()
                    .shared_cache
                    .record(elapsed, slots.iter().flatten());
            }
            return Some(slots);
        }
        let _ = pieces;
        None
    }

    /// Reads a single range, falling back to the object store on a shared-cache miss.
    pub(crate) async fn read(
        &self,
        kind: SliceKind,
        range: Range<u64>,
    ) -> object_store::Result<bytes::Bytes> {
        if range.is_empty() {
            return Ok(bytes::Bytes::new());
        }
        if let Some(bytes) = self.read_local(&range).await {
            return Ok(bytes);
        }
        self.read_remote(Some(kind), range).await
    }

    /// Reads one range from the shared cache (when `kind` is `Some`) or object store
    /// after a local cache miss.
    ///
    /// A shared-cache classification is only an optimization, so a request it cannot
    /// describe passes `None` instead of a guessed slice kind.
    async fn read_remote(
        &self,
        kind: Option<SliceKind>,
        range: Range<u64>,
    ) -> object_store::Result<bytes::Bytes> {
        if range.is_empty() {
            return Ok(bytes::Bytes::new());
        }
        if let Some(kind) = kind
            && let Some(bytes) = self
                .shared_slices(std::slice::from_ref(&(kind, range.clone())))
                .await
                .and_then(|mut slots| slots.first_mut().and_then(Option::take))
        {
            return Ok(bytes);
        }
        self.queue_refill();
        let timer = self.start_fetch();
        let result = self.remote.read(range).await.map(|b| b.to_bytes());
        if let Some((io, started)) = timer {
            let elapsed = started.elapsed();
            io.lock().unwrap().store.record(elapsed, &result);
        }
        result
    }

    fn has_local_file(&self) -> bool {
        self.local
            .as_ref()
            .is_some_and(|(cache, key)| cache.contains_key(key))
    }

    /// Reads every range from the file cache when the object is resident there.
    async fn fetch_local(&self, ranges: &[std::ops::Range<u64>]) -> Option<Vec<bytes::Bytes>> {
        let (cache, key) = self.local.as_ref()?;
        let timer = self.start_fetch();
        let result = if self.coalesce_local_ranges {
            // Local reads aren't chunked. Keep a merge window to one read,
            // even if the first and last missing pages are far apart.
            cache.read_ranges_with_gap(*key, ranges, usize::MAX).await
        } else {
            cache.read_ranges(*key, ranges).await
        };
        if let Some((io, started)) = timer {
            let elapsed = started.elapsed();
            let mut io = io.lock().unwrap();
            if result.is_some() {
                io.write_cache_hit += 1;
            } else {
                io.write_cache_miss += 1;
            }
            io.write_cache.record(elapsed, result.iter().flatten());
        }
        result
    }

    async fn read_local(&self, range: &Range<u64>) -> Option<bytes::Bytes> {
        self.fetch_local(std::slice::from_ref(range)).await?.pop()
    }
}

/// Byte ranges are relative to one validated payload or key area of an immutable part.
#[derive(Clone)]
pub(crate) struct PartArea {
    pub(crate) reader: ObjectReader,
    cache: Option<NarthexCache>,
    part: NarthexPartKey,
    bounds: std::ops::Range<u64>,
    spans: SliceSpans,
}

impl PartArea {
    pub(crate) fn part_id(&self) -> u32 {
        self.part.part_id
    }

    /// Validated byte range of this area inside its object: for a series part this is
    /// `[HEADER_SIZE, payload_end)`, which holds every column chunk contiguously.
    pub(crate) fn bounds(&self) -> std::ops::Range<u64> {
        self.bounds.clone()
    }

    pub(crate) fn new(
        reader: ObjectReader,
        cache: Option<NarthexCache>,
        part: NarthexPartKey,
        bounds: std::ops::Range<u64>,
        kind: SliceKind,
    ) -> Self {
        Self::with_spans(reader, cache, part, bounds, SliceSpans::Uniform(kind))
    }

    /// An area whose byte ranges span more than one purpose.
    pub(crate) fn with_spans(
        reader: ObjectReader,
        cache: Option<NarthexCache>,
        part: NarthexPartKey,
        bounds: std::ops::Range<u64>,
        spans: SliceSpans,
    ) -> Self {
        Self {
            reader: reader.with_refill(),
            cache,
            part,
            bounds,
            spans,
        }
    }

    /// Reads one range of this area, splitting the request where the purpose changes
    /// and rejoining the pieces into one buffer.
    pub(crate) async fn read(&self, range: Range<u64>) -> object_store::Result<bytes::Bytes> {
        self.read_reserved(range, None).await
    }

    /// Reads one range of this area, accounting temporary split-piece reassembly
    /// against `reservation` when provided.
    pub(crate) async fn read_reserved(
        &self,
        range: Range<u64>,
        reservation: Option<&datafusion::execution::memory_pool::MemoryReservation>,
    ) -> object_store::Result<bytes::Bytes> {
        if range.is_empty() {
            return Ok(bytes::Bytes::new());
        }
        // Check the local file cache before classifying spans so local hits pay
        // neither directory lookup nor split-piece reassembly.
        if let Some(bytes) = self.reader.read_local(&range).await {
            return Ok(bytes);
        }
        if !self.reader.has_shared_cache() {
            return self.reader.read_remote(None, range).await;
        }
        if let SliceSpans::Uniform(kind) = self.spans {
            return self.reader.read_remote(Some(kind), range).await;
        }
        let mut pieces = Vec::new();
        // A directory entry this read never selected may not decode. Classification is only
        // a remote optimization, so the request is served like a reader without a route.
        if self.spans.split_into(&range, &mut pieces).is_err() {
            return self.reader.read_remote(None, range).await;
        }
        if let [(kind, piece)] = pieces.as_slice() {
            return self.reader.read_remote(Some(*kind), piece.clone()).await;
        }
        let Ok(len) = usize::try_from(range.end - range.start) else {
            return self.reader.read_remote(None, range).await;
        };
        // Rejoining split pieces temporarily holds both the piece buffers and the
        // contiguous copy; fall back to a direct unsplit read if the pool cannot cover it.
        let join_charge = match reservation {
            Some(res) => {
                if res.try_grow(len).is_err() {
                    return self.reader.read_remote(None, range).await;
                }
                Some(res.split(len))
            }
            None => None,
        };
        let buffers = self.reader.fetch_remote_pieces(&pieces).await?;
        let mut joined = bytes::BytesMut::with_capacity(len);
        for buffer in &buffers {
            joined.extend_from_slice(buffer);
        }
        drop(buffers);
        drop(join_charge);
        Ok(joined.freeze())
    }

    /// Fetches one buffer per range, in request order. Ranges that cross a purpose
    /// boundary are split and rejoined.
    pub(crate) async fn fetch(
        &self,
        ranges: Vec<Range<u64>>,
    ) -> object_store::Result<Vec<bytes::Bytes>> {
        if ranges.iter().all(Range::is_empty) {
            return Ok(vec![bytes::Bytes::new(); ranges.len()]);
        }
        if let Some(bytes) = self.reader.fetch_local(&ranges).await {
            return Ok(bytes);
        }
        if !self.reader.has_shared_cache() {
            return self.reader.fetch_origin(ranges).await;
        }
        if let SliceSpans::Uniform(kind) = self.spans {
            let pieces = ranges
                .into_iter()
                .map(|range| (kind, range))
                .collect::<Vec<_>>();
            return self.reader.fetch_remote_pieces(&pieces).await;
        }
        let mut pieces = Vec::with_capacity(ranges.len());
        let mut counts = Vec::with_capacity(ranges.len());
        for range in &ranges {
            let before = pieces.len();
            if self.spans.split_into(range, &mut pieces).is_err() {
                // As for [Self::read_reserved]: a damaged entry costs only the classification.
                return self.reader.fetch_origin(ranges).await;
            }
            counts.push(pieces.len() - before);
        }
        let mut buffers = self.reader.fetch_remote_pieces(&pieces).await?.into_iter();
        let mut joined = Vec::with_capacity(ranges.len());
        for (count, range) in counts.into_iter().zip(ranges) {
            match count {
                0 => joined.push(bytes::Bytes::new()),
                1 => joined.push(buffers.next().ok_or_else(|| {
                    object_store::Error::new(
                        object_store::ErrorKind::Unexpected,
                        "missing range response",
                    )
                })?),
                _ => {
                    let mut range_bytes = bytes::BytesMut::with_capacity(
                        range.end.saturating_sub(range.start) as usize,
                    );
                    for _ in 0..count {
                        let Some(piece) = buffers.next() else {
                            return Err(object_store::Error::new(
                                object_store::ErrorKind::Unexpected,
                                "missing split read result",
                            ));
                        };
                        range_bytes.extend_from_slice(&piece);
                    }
                    joined.push(range_bytes.freeze());
                }
            }
        }
        Ok(joined)
    }

    pub(crate) fn prefilter(
        &self,
        block_offset: u64,
        exprs: &Arc<[datafusion::logical_expr::Expr]>,
    ) -> Option<(&CacheManagerRef, PrefilterKey)> {
        let manager = self.cache.as_ref()?.data_manager()?;
        manager.prefilter_result_cache.as_ref()?;
        let mut key = PrefilterKey::new(self.part.generation, 0, None, 0, Default::default());
        key.narthex_block = Some(NarthexPrefilterBlock {
            part_id: self.part.part_id,
            offset: block_offset,
            predicates: exprs.clone(),
        });
        Some((manager, key))
    }

    /// Returns the index result cache and the location of a series payload.
    pub(crate) fn series_index(&self, offset: u64) -> Option<(&IndexResultCache, SeriesIndexKey)> {
        let cache = self.cache.as_ref()?.data_manager()?.index_result_cache()?;
        Some((
            cache,
            SeriesIndexKey {
                generation: self.part.generation,
                part_id: self.part.part_id,
                offset,
            },
        ))
    }

    /// Reuses decoded exact-key metadata within the existing SST metadata budget.
    /// The loader belongs to this scan, so its memory reservation and fetch metrics stay local.
    pub(crate) async fn load_sample_key_frame(
        &self,
        range: std::ops::Range<u64>,
        decoded: usize,
        loader: impl Future<Output = Result<bytes::Bytes>>,
    ) -> Result<bytes::Bytes> {
        let Some(cache) = self
            .cache
            .as_ref()
            .and_then(NarthexCache::metadata_manager)
            .and_then(|manager| manager.sst_decoded_meta_cache.as_ref())
        else {
            return loader.await;
        };
        let Some(weight) = decoded_metadata_weight(cache, decoded) else {
            return loader.await;
        };
        let key = SstDecodedMetaKey::Narthex(MetadataIdentity::SamplesKeyFrame {
            part: self.part.clone(),
            range,
            decoded,
        });
        if let Some(value) = cache.get(&key).await
            && let DecodedMeta::Narthex(entry) = value.metadata
            && let NarthexMetadata::SamplesKeyFrame(bytes) = entry.value
        {
            CACHE_HIT.with_label_values(&[SAMPLE_KEY_FRAME]).inc();
            return Ok(bytes);
        }

        CACHE_MISS.with_label_values(&[SAMPLE_KEY_FRAME]).inc();
        let bytes = loader.await?;
        cache
            .insert(
                key,
                DecodedMeta::Narthex(DecodedValue {
                    value: NarthexMetadata::SamplesKeyFrame(bytes.clone()),
                    weight,
                })
                .into(),
            )
            .await;
        Ok(bytes)
    }

    /// Peak temporary bytes for aligned pages and slices of ranges sorted by start.
    pub(crate) fn sorted_page_fetch_bytes(&self, ranges: &[Range<u64>]) -> Option<usize> {
        let pages = self.cache.as_ref()?.data_manager()?.page_cache.as_ref()?;
        aligned_page_fetch_bytes(&self.bounds, pages.page_size(), ranges)
    }

    fn relative_range(&self, range: &Range<u64>) -> Range<u64> {
        range.start - self.bounds.start..range.end - self.bounds.start
    }

    /// When both edges miss, one contiguous local read covers the entire
    /// window. An eviction falls back to page lookup for the remote read.
    async fn read_local_window(&self, window: &Range<u64>) -> Option<bytes::Bytes> {
        let MemoryCache::LookupOnly(pages) = &self.cache.as_ref()?.memory else {
            return None;
        };
        if !self.reader.has_local_file() {
            return None;
        }
        let layout = PageLayout::new(
            NonZeroU64::new(pages.page_size())?,
            self.bounds.end - self.bounds.start,
        );
        let mut ids = layout.page_ids(self.relative_range(window)).ok()?;
        let cached = |id| pages.contains_narthex_page(&self.part, &self.bounds, id);
        if cached(ids.next()?).await {
            return None;
        }
        if let Some(last) = ids.next_back()
            && cached(last).await
        {
            return None;
        }
        self.reader.read_local(window).await
    }

    /// Returns the series payload and bytes loaded for misses, excluding gaps
    /// read while coalescing ranges.
    pub(crate) async fn read_payload(&self, range: Range<u64>) -> Result<(bytes::Bytes, u64)> {
        use snafu::ResultExt;

        if let Some(bytes) = self.read_local_window(&range).await {
            return Ok((bytes, range.end - range.start));
        }
        if let Some((mut buffers, stats)) = self
            .cached_ranges(std::slice::from_ref(&range), None)
            .await?
        {
            let bytes = buffers
                .pop()
                .ok_or_else(|| series::invalid("missing series payload range"))?;
            return Ok((bytes, stats.loaded_bytes()));
        }
        let bytes = self.read(range).await.context(crate::error::OpenDalSnafu)?;
        let fetched = bytes.len() as u64;
        Ok((bytes, fetched))
    }

    fn page_cache(&self, ranges: &[Range<u64>]) -> Option<(&SstPageCache, PageReadMode<'_>)> {
        let cache = self.cache.as_ref()?;
        match &cache.memory {
            MemoryCache::Disabled | MemoryCache::MetadataOnly(_) => None,
            MemoryCache::All(manager) => Some((
                manager.page_cache.as_ref()?,
                PageReadMode::Load(manager.narthex_load_pool()),
            )),
            MemoryCache::LookupOnly(pages) => {
                // A merge must never read beyond its window, even after an
                // oversized chunk shifts the next window off a page boundary.
                let aligned = |offset: u64| {
                    offset == self.bounds.end
                        || (offset - self.bounds.start).is_multiple_of(pages.page_size())
                };
                ranges
                    .iter()
                    .all(|r| aligned(r.start) && aligned(r.end))
                    .then_some((pages, PageReadMode::LookupOnly))
            }
        }
    }

    /// Keeps the read guard alive until I/O finishes, even if a worker outlives the stream.
    pub(crate) async fn cached_ranges(
        &self,
        ranges: &[Range<u64>],
        guard: Option<Arc<dyn Send + Sync>>,
    ) -> Result<Option<(Vec<bytes::Bytes>, common_cache::paged::PageFetchStats)>> {
        let Some((pages, mode)) = self.page_cache(ranges) else {
            return Ok(None);
        };
        let relative = ranges
            .iter()
            .map(|r| self.relative_range(r))
            .collect::<Vec<_>>();
        let area = PartArea {
            reader: ObjectReader {
                coalesce_local_ranges: matches!(mode, PageReadMode::LookupOnly),
                ..self.reader.clone()
            },
            ..self.clone()
        };
        let reader = NarthexPageReader {
            area,
            bounds: self.bounds.clone(),
            _guard: guard,
        };
        pages
            .fetch_narthex(mode, &self.part, &self.bounds, &relative, reader)
            .await
            .map(|(buffers, mut stats)| {
                // Samples already account for page lookups in their payload reporters.
                if self.part.samples_location.is_none()
                    && let Some(io) = &self.reader.io
                {
                    let mut io = io.lock().unwrap();
                    io.page_hits += stats.cache_hit as u64;
                    io.page_misses += stats.cache_miss as u64;
                }
                for range in &mut stats.loaded_ranges {
                    range.start += self.bounds.start;
                    range.end += self.bounds.start;
                }
                Some((buffers, stats))
            })
            .map_err(|error| {
                if let Some(source) = super::find_shared_page_source::<crate::error::Error>(&error)
                {
                    crate::error::ScanSeriesSnafu.into_error(source)
                } else {
                    crate::series_index::columnar::invalid(error.to_string())
                }
            })
    }
}

/// Keeps the read budget alive until a worker completes or drops this request.
struct NarthexPageReader {
    area: PartArea,
    bounds: std::ops::Range<u64>,
    _guard: Option<Arc<dyn Send + Sync>>,
}

impl NarthexPageReader {
    /// Shifts a page-relative range to the part the area addresses.
    fn absolute(&self, range: &std::ops::Range<u64>) -> std::ops::Range<u64> {
        self.bounds.start + range.start..self.bounds.start + range.end
    }
}

#[async_trait::async_trait]
impl common_base::range_read::RangeReader for NarthexPageReader {
    async fn metadata(&self) -> std::io::Result<common_base::range_read::Metadata> {
        Ok(common_base::range_read::Metadata {
            content_length: self.bounds.end - self.bounds.start,
        })
    }
    async fn read(&self, range: std::ops::Range<u64>) -> std::io::Result<bytes::Bytes> {
        self.area
            .read(self.absolute(&range))
            .await
            .map_err(narthex_page_io_error)
    }
    async fn read_vec(
        &self,
        ranges: &[std::ops::Range<u64>],
    ) -> std::io::Result<Vec<bytes::Bytes>> {
        let ranges = ranges.iter().map(|r| self.absolute(r)).collect::<Vec<_>>();
        self.area.fetch(ranges).await.map_err(narthex_page_io_error)
    }
}

fn aligned_page_fetch_bytes(
    bounds: &Range<u64>,
    size: u64,
    ranges: &[Range<u64>],
) -> Option<usize> {
    let area_size = bounds.end - bounds.start;
    debug_assert!(ranges.is_sorted_by_key(|range| range.start));
    let mut covered_end = 0;
    let mut aligned_bytes = 0;
    let mut requested_bytes = 0;
    for range in ranges.iter().filter(|range| !range.is_empty()) {
        let start = range.start - bounds.start;
        let end = range.end - bounds.start;
        let aligned_start = start / size * size;
        let aligned_end = (end.div_ceil(size) * size).min(area_size);
        aligned_bytes += aligned_end.saturating_sub(aligned_start.max(covered_end));
        covered_end = covered_end.max(aligned_end);
        requested_bytes += end - start;
    }
    usize::try_from(2 * aligned_bytes + requested_bytes).ok()
}

fn narthex_page_io_error(error: object_store::Error) -> std::io::Error {
    std::io::Error::other(Arc::new(crate::error::OpenDalSnafu.into_error(error)))
}

/// Object kind a Narthex part of this file type is cached as.
#[cfg(feature = "enterprise")]
fn object_kind(kind: FileType) -> ObjectKind {
    match kind {
        FileType::Samples(_) => ObjectKind::NarthexSamples,
        FileType::Series(_) => ObjectKind::NarthexSeriesIndex,
        FileType::Parquet => ObjectKind::Parquet,
        FileType::Puffin(_) => ObjectKind::Puffin,
    }
}

// Moka shares initializer errors with current waiters without caching them.
// Oversized values also take this path so current readers can still share them.
enum Uncached<T> {
    Value(Arc<T>),
    Error(Arc<crate::error::Error>),
}

/// Loads immutable metadata by generation and format. Page keys also include the parent
/// reference and traversal depth used to validate the decoded page.
/// Oversized entries bypass admission; disabled caches perform the same validation.
pub(crate) async fn load<T, F>(
    cache: Option<&NarthexCache>,
    identity: MetadataIdentity,
    weight: impl FnOnce(&T) -> usize + Send + 'static,
    loader: impl FnOnce() -> F + Clone + Send + 'static,
) -> Result<Arc<T>>
where
    T: MetadataValue + Send + Sync + 'static,
    F: Future<Output = Result<T>> + Send + 'static,
{
    let Some(manager) = cache.and_then(NarthexCache::metadata_manager) else {
        return Box::pin(loader()).await.map(Arc::new);
    };
    let (Some(decoded), Some(metrics)) = (
        &manager.sst_decoded_meta_cache,
        &manager.columnar_load_metrics,
    ) else {
        return Box::pin(loader()).await.map(Arc::new);
    };
    let key = SstDecodedMetaKey::Narthex(identity);
    if let Some(hit) = lookup(decoded, &key).await {
        return Ok(hit);
    }
    // Read-ahead queues move each load to the heap. Boxing the miss keeps a hit cheap to queue.
    Box::pin(async move {
        let job = {
            let decoded = decoded.clone();
            let metrics = metrics.clone();
            let worker_load = loader.clone();
            async move {
                load_cached(&decoded, &metrics, key, weight, async move {
                    worker_load().await
                })
                .await
            }
        };
        match manager.narthex_load_pool().run(job).await {
            Some(result) => result,
            None => metrics.loads.observe(loader()).await.map(Arc::new),
        }
    })
    .await
}

async fn lookup<T: MetadataValue>(
    cache: &SstDecodedMetaCache,
    key: &SstDecodedMetaKey,
) -> Option<Arc<T>> {
    if let Some(value) = cache.get(key).await
        && let DecodedMeta::Narthex(hit) = value.metadata
    {
        CACHE_HIT.with_label_values(&[COLUMNAR_META]).inc();
        Some(T::extract(hit.value))
    } else {
        CACHE_MISS.with_label_values(&[COLUMNAR_META]).inc();
        None
    }
}

fn decoded_metadata_weight(cache: &SstDecodedMetaCache, bytes: usize) -> Option<u32> {
    // The usage registration holds another copy of the key.
    let overhead = 2 * size_of::<SstDecodedMetaKey>()
        + size_of::<MetaValue>()
        + size_of::<UsageRegistration>()
        + 2 * size_of::<usize>();
    u32::try_from(bytes.saturating_add(overhead))
        .ok()
        .filter(|&weight| u64::from(weight) <= cache.capacity())
}

async fn load_cached<T>(
    cache: &SstDecodedMetaCache,
    metrics: &common_cache::metrics::CacheMetrics,
    key: SstDecodedMetaKey,
    weight: impl FnOnce(&T) -> usize + Send,
    loader: impl Future<Output = Result<T>> + Send,
) -> Result<Arc<T>>
where
    T: MetadataValue + Send + Sync + 'static,
{
    let result = cache
        .try_get_with_unobserved(key, async {
            let value = Arc::new(
                metrics
                    .loads
                    .observe(loader)
                    .await
                    .map_err(|e| Uncached::Error(Arc::new(e)))?,
            );
            if let Some(weight) = decoded_metadata_weight(cache, weight(&value)) {
                Ok(MetaValue::from(DecodedMeta::Narthex(DecodedValue {
                    value: T::wrap(value),
                    weight,
                })))
            } else {
                Err(Uncached::Value(value))
            }
        })
        .await;
    match result.map(|value| value.metadata) {
        Ok(DecodedMeta::Narthex(entry)) => Ok(T::extract(entry.value)),
        Ok(DecodedMeta::Parquet(_)) => unreachable!("Narthex key contains Parquet metadata"),
        Err(result) => match result.as_ref() {
            Uncached::Value(value) => Ok(value.clone()),
            Uncached::Error(error) => Err(crate::error::LoadSstMetaSnafu.into_error(error.clone())),
        },
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cache::CacheManager;
    #[cfg(feature = "enterprise")]
    use crate::cache::remote_cache::{ObjectKind, RemoteObjectInfo, RemoteReadContext};
    #[cfg(feature = "enterprise")]
    use crate::cache::test_util::{InMemoryRemoteCache, test_narthex_object};
    #[cfg(feature = "enterprise")]
    use crate::sst::file::{FileHandle, FileMeta};
    #[cfg(feature = "enterprise")]
    use crate::test_util::new_noop_file_purger;
    use crate::test_util::sst_util::record_reads;
    use common_cache::LoadPool;
    #[cfg(feature = "enterprise")]
    use common_time::Timestamp;
    #[cfg(feature = "enterprise")]
    use store_api::storage::RegionId;

    /// A file handle whose part reads route by its inclusive time upper bound.
    #[cfg(feature = "enterprise")]
    fn part_handle(region_id: RegionId, time_end: i64) -> FileHandle {
        FileHandle::new(
            FileMeta {
                region_id,
                time_range: (Timestamp::new_second(0), Timestamp::new_second(time_end)),
                ..Default::default()
            },
            new_noop_file_purger(),
        )
    }

    #[tokio::test]
    async fn concurrent_readers_keep_foreground_io_separate() {
        for kind in [FileType::Series(0), FileType::Samples(0)] {
            let store = memory_store();
            store.write("part", "0123456789").await.unwrap();
            let (store, reads) = record_reads(store);
            let reader = ObjectReader::open(None, None, kind, &store, "part", 10)
                .await
                .unwrap();
            let first = SourceIoRef::default();
            let second = SourceIoRef::default();
            let a = reader.clone().with_io(Some(first.clone()));
            let b = reader.clone().with_io(Some(second.clone()));
            let (single, vector) = tokio::try_join!(
                a.read(SliceKind::Metadata, 0..2),
                b.fetch(SliceKind::Data, vec![2..5, 5..5, 5..10]),
            )
            .unwrap();
            assert_eq!(single, "01");
            assert_eq!(vector, ["234", "", "56789"]);
            assert_eq!(reads.take().len(), 2);
            assert!(reader.io.is_none());
            let first = first.lock().unwrap();
            let second = second.lock().unwrap();
            assert_eq!((first.store.ranges, first.store.bytes), (1, 2));
            assert_eq!((second.store.ranges, second.store.bytes), (2, 8));
            for io in [&first, &second] {
                assert_eq!(io.write_cache_hit + io.write_cache_miss, 0);
                assert_eq!(io.shared_cache.bytes, 0);
            }
        }
    }

    fn memory_store() -> object_store::ObjectStore {
        object_store::ObjectStore::new(object_store::services::Memory::default()).unwrap()
    }

    #[cfg(feature = "enterprise")]
    #[tokio::test]
    async fn remote_only_reads_classify_slices_and_skip_the_object_store() {
        let region_id = RegionId::new(1024, 1);
        let handle = part_handle(region_id, 120);
        let path = "region/part-0.samples";
        let bytes = bytes::Bytes::from_static(b"0123456789abcdef");
        let remote = Arc::new(InMemoryRemoteCache::default());
        let object = RemoteObjectInfo {
            storage_name: Some("s3".to_string()),
            ..test_narthex_object(path, bytes.len() as u64, ObjectKind::NarthexSamples)
        };
        remote.insert(&object, bytes.clone());
        let cache = NarthexCache::with_remote(
            None,
            Some(remote.clone()),
            RemoteReadContext {
                storage_name: Some("S3".to_string()),
                time_window_size: Some(60),
                logical_region_id: Some(RegionId::new(1024, 2)),
            },
        )
        .unwrap();
        assert!(cache.write_cache().is_none());
        assert!(cache.data_manager().is_none());
        assert!(cache.metadata_manager().is_none());

        // The store holds nothing, so any read it served would fail.
        let reader = ObjectReader::open(
            Some(&cache),
            Some(&handle),
            FileType::Samples(0),
            &memory_store(),
            path,
            bytes.len() as u64,
        )
        .await
        .unwrap();
        assert_eq!(
            reader.read(SliceKind::Data, 4..8).await.unwrap(),
            bytes.slice(4..8)
        );
        assert!(reader.read(SliceKind::Data, 0..32).await.is_err());

        let queries = remote.queries();
        assert_eq!(queries.len(), 2);
        let object = &queries[0];
        assert_eq!(object.path, path);
        assert_eq!(object.file_size, bytes.len() as u64);
        assert_eq!(object.object_kind, ObjectKind::NarthexSamples);
        assert_eq!(object.storage_name.as_deref(), Some("s3"));
        assert_eq!(object.physical_region_id, region_id);
        // The window comes from the file's inclusive upper bound.
        assert_eq!(object.time_window_start, 120);
        assert_eq!(object.logical_region_id, Some(RegionId::new(1024, 2)));
    }

    #[cfg(feature = "enterprise")]
    #[tokio::test]
    async fn partial_hit_fetches_only_the_missing_ranges_in_request_order() {
        let store = memory_store();
        let path = "region/part-1.samples";
        store
            .write(path, bytes::Bytes::from_static(b"0123456789"))
            .await
            .unwrap();
        let remote = Arc::new(InMemoryRemoteCache::default());
        let object = test_narthex_object(path, 10, ObjectKind::NarthexSamples);
        remote.insert(&object, bytes::Bytes::from_static(b"0123XY6789"));
        remote.limit_reads_to(4..6);
        let cache = NarthexCache::with_remote(None, Some(remote), Default::default());
        let handle = part_handle(RegionId::new(1024, 1), 120);
        let reader = ObjectReader::open(
            cache.as_ref(),
            Some(&handle),
            FileType::Samples(1),
            &store,
            path,
            10,
        )
        .await
        .unwrap();
        let io = SourceIoRef::default();
        let reader = reader.with_io(Some(io.clone()));
        let ranges = vec![4..6, 8..10, 4..6, 0..0, 1..3];
        let bytes = reader.fetch(SliceKind::Data, ranges).await.unwrap();
        assert_eq!(
            bytes.iter().map(|b| b.as_ref()).collect::<Vec<_>>(),
            [b"XY".as_slice(), b"89", b"XY", b"", b"12"]
        );
        let io = io.lock().unwrap();
        assert_eq!((io.shared_cache.ranges, io.shared_cache.bytes), (2, 4));
        assert_eq!((io.store.ranges, io.store.bytes), (2, 4));
    }

    /// A genuine partial hit must not fetch the bytes it already holds: the remaining
    /// disjoint Series misses stay separate, while an all-miss batch keeps coalescing.
    #[cfg(feature = "enterprise")]
    #[tokio::test]
    async fn series_partial_hit_reads_only_the_disjoint_misses() {
        const CHUNK: u64 = 64 * 1024;

        let path = "region/part-0.series";
        let data = (0..3 * CHUNK).map(|i| (i % 251) as u8).collect::<Vec<_>>();
        let store = memory_store();
        store
            .write(path, bytes::Bytes::from(data.clone()))
            .await
            .unwrap();
        let (store, reads) = record_reads(store);
        let remote = Arc::new(InMemoryRemoteCache::default());
        let object = test_narthex_object(path, 3 * CHUNK, ObjectKind::NarthexSeriesIndex);
        remote.insert(&object, bytes::Bytes::from(data.clone()));
        // Only the middle chunk is cached, between two disjoint misses.
        remote.limit_reads_to(CHUNK..2 * CHUNK);
        let cache = NarthexCache::with_remote(None, Some(remote.clone()), Default::default());
        let handle = part_handle(RegionId::new(1024, 1), 120);
        let reader = ObjectReader::open(
            cache.as_ref(),
            Some(&handle),
            FileType::Series(0),
            &store,
            path,
            3 * CHUNK,
        )
        .await
        .unwrap();

        let io = SourceIoRef::default();
        let reader = reader.with_io(Some(io.clone()));
        let ranges = vec![0..CHUNK, CHUNK..2 * CHUNK, 2 * CHUNK..3 * CHUNK];
        let bytes = reader.fetch(SliceKind::Index, ranges).await.unwrap();
        let joined = bytes
            .iter()
            .flat_map(|buffer| buffer.iter().copied())
            .collect::<Vec<_>>();
        assert_eq!(joined, data);
        let mut origin = reads
            .take()
            .iter()
            .map(|(_, range)| (range.offset(), range.size().unwrap()))
            .collect::<Vec<_>>();
        origin.sort_unstable();
        assert_eq!(origin, vec![(0, CHUNK), (2 * CHUNK, CHUNK)]);

        {
            let io = io.lock().unwrap();
            assert_eq!((io.shared_cache.ranges, io.shared_cache.bytes), (1, CHUNK));
            assert_eq!((io.store.ranges, io.store.bytes), (2, 2 * CHUNK));
        }
        // The same span with an unavailable cache and an empty range: nothing is a hit,
        // so the small gap between the misses keeps merging as before.
        remote.stop_answering();
        let bytes = reader
            .fetch(
                SliceKind::Index,
                vec![0..CHUNK, CHUNK..CHUNK, 2 * CHUNK..3 * CHUNK],
            )
            .await
            .unwrap();
        assert_eq!(bytes.len(), 3);
        assert_eq!(&bytes[0][..], &data[..CHUNK as usize]);
        assert!(bytes[1].is_empty());
        assert_eq!(&bytes[2][..], &data[2 * CHUNK as usize..]);
        let origin = reads.take();
        assert_eq!(origin.len(), 1, "the misses must still coalesce");
        let io = io.lock().unwrap();
        assert_eq!((io.store.ranges, io.store.bytes), (4, 4 * CHUNK));
        assert_eq!(
            (origin[0].1.offset(), origin[0].1.size().unwrap()),
            (0, 3 * CHUNK)
        );
    }

    /// Waits until the file-cache worker drained everything queued before `sentinel`.
    ///
    /// The worker is FIFO, so a download that completes after ours ran after any refill
    /// this reader queued. The sentinel uses its own store and path, so it never shows up
    /// in the recorded reads.
    #[cfg(feature = "enterprise")]
    async fn drain_file_cache(file_cache: &crate::cache::file_cache::FileCacheRef) {
        let sentinel = IndexKey::new(
            RegionId::new(1024, 1),
            FileId::random(),
            FileType::Samples(0),
        );
        let store = memory_store();
        store
            .write("sentinel", bytes::Bytes::from_static(b"x"))
            .await
            .unwrap();
        file_cache.queue_download(sentinel, "sentinel".to_string(), store, 1, None);
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            while !file_cache.contains_key(&sentinel) {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("the file cache worker must drain");
    }

    /// A shared-cache hit suppresses the whole-part refill, while a pure miss still fills
    /// the local file.
    #[cfg(feature = "enterprise")]
    #[tokio::test]
    async fn shared_cache_answers_do_not_refill_the_whole_part() {
        const SIZE: u64 = 128;
        let path = "region/part-0.samples";
        let data = (0..SIZE).map(|i| (i % 251) as u8).collect::<Vec<_>>();
        let store = memory_store();
        store
            .write(path, bytes::Bytes::copy_from_slice(&data))
            .await
            .unwrap();
        let (store, reads) = record_reads(store);
        let remote = Arc::new(InMemoryRemoteCache::default());
        let object = test_narthex_object(path, SIZE, ObjectKind::NarthexSamples);
        remote.insert(&object, bytes::Bytes::copy_from_slice(&data));
        let env = crate::test_util::TestEnv::new().await;
        let write_cache = env
            .create_write_cache(
                memory_store(),
                common_base::readable_size::ReadableSize::mb(8),
            )
            .await;
        let strategy = CacheStrategy::EnableAll(Arc::new(
            CacheManager::builder()
                .write_cache(Some(write_cache.clone()))
                .build(),
        ));
        let cache = NarthexCache::with_remote(
            strategy.narthex_cache(),
            Some(remote.clone()),
            RemoteReadContext {
                storage_name: None,
                time_window_size: Some(60),
                logical_region_id: None,
            },
        );
        let handle = part_handle(RegionId::new(1024, 1), 120);
        let reader = ObjectReader::open(
            cache.as_ref(),
            Some(&handle),
            FileType::Samples(0),
            &store,
            path,
            SIZE,
        )
        .await
        .unwrap()
        .with_refill();
        let disk = write_cache.file_cache();
        let key = IndexKey::new(
            handle.region_id(),
            handle.file_id().file_id(),
            FileType::Samples(0),
        );
        let cache_path = disk.cache_file_path(key);
        let fetched = |buffers: Vec<bytes::Bytes>| {
            buffers
                .iter()
                .flat_map(|buffer| buffer.iter().copied())
                .collect::<Vec<_>>()
        };

        // A full hit answers everything and queues no download.
        let whole = vec![(SliceKind::Data, 0..SIZE)];
        assert_eq!(fetched(reader.fetch_pieces(&whole).await.unwrap()), data);
        drain_file_cache(&disk).await;
        assert!(reads.take().is_empty(), "a full hit reads nothing");
        assert!(!disk.contains_key(&key));
        assert!(!disk.local_store().exists(&cache_path).await.unwrap());

        // A partial hit reads exactly the miss and still queues no download.
        remote.limit_reads_to(0..SIZE / 2);
        let split = vec![
            (SliceKind::Data, 0..SIZE / 2),
            (SliceKind::Index, SIZE / 2..SIZE),
        ];
        assert_eq!(fetched(reader.fetch_pieces(&split).await.unwrap()), data);
        drain_file_cache(&disk).await;
        let origin = reads.take();
        assert_eq!(origin.len(), 1, "only the miss reaches the store");
        assert_eq!(
            (origin[0].1.offset(), origin[0].1.size().unwrap()),
            (SIZE / 2, SIZE / 2)
        );
        assert!(!disk.contains_key(&key));
        assert!(!disk.local_store().exists(&cache_path).await.unwrap());

        // A pure miss, empty placeholder included, fills the local file.
        remote.stop_answering();
        let all = vec![(SliceKind::Data, 0..SIZE), (SliceKind::Data, SIZE..SIZE)];
        assert_eq!(fetched(reader.fetch_pieces(&all).await.unwrap()), data);
        drain_file_cache(&disk).await;
        assert!(disk.contains_key(&key));
        assert!(disk.local_store().exists(&cache_path).await.unwrap());
    }

    /// A locally resident part is read directly without classifying slices, consulting
    /// the shared cache, or splitting the local read, and a local miss records one miss.
    #[cfg(feature = "enterprise")]
    #[tokio::test]
    async fn local_hit_skips_slice_classification_and_miss_checks_local_once() {
        const SIZE: u64 = 128;
        let path = "region/part-local-fast.samples";
        let data = (0..SIZE).map(|i| (i % 251) as u8).collect::<Vec<_>>();
        let remote_data = vec![0xffu8; SIZE as usize];
        let origin_store = memory_store();
        origin_store
            .write(path, bytes::Bytes::copy_from_slice(&data))
            .await
            .unwrap();
        let (origin_store, origin_reads) = record_reads(origin_store);
        let (local_store, local_reads) = record_reads(memory_store());
        let env = crate::test_util::TestEnv::new().await;
        let write_cache = env
            .create_write_cache(local_store, common_base::readable_size::ReadableSize::mb(8))
            .await;
        let remote = Arc::new(InMemoryRemoteCache::default());
        let object = test_narthex_object(path, SIZE, ObjectKind::NarthexSamples);
        remote.insert(&object, bytes::Bytes::from(remote_data.clone()));
        let strategy = CacheStrategy::EnableAll(Arc::new(
            CacheManager::builder()
                .write_cache(Some(write_cache.clone()))
                .build(),
        ));
        let cache = NarthexCache::with_remote(
            strategy.narthex_cache(),
            Some(remote.clone()),
            RemoteReadContext {
                storage_name: None,
                time_window_size: Some(60),
                logical_region_id: None,
            },
        );
        let handle = part_handle(RegionId::new(1024, 1), 120);
        let reader = ObjectReader::open(
            cache.as_ref(),
            Some(&handle),
            FileType::Samples(0),
            &origin_store,
            path,
            SIZE,
        )
        .await
        .unwrap();
        let io = SourceIoRef::default();
        let reader = reader.with_io(Some(io.clone()));
        // Empty groups still split `0..SIZE` at the header boundary (`0..16`, `16..128`).
        let spans = SliceSpans::Groups(Arc::new(Vec::new()));
        let mut pieces = Vec::new();
        spans.split_into(&(0..SIZE), &mut pieces).unwrap();
        assert_eq!(pieces.len(), 2);
        let area = PartArea::with_spans(
            reader,
            cache,
            NarthexPartKey {
                samples_location: None,
                generation: handle.file_id().file_id(),
                part_id: 0,
            },
            0..SIZE,
            spans,
        );

        let disk = write_cache.file_cache();
        let key = IndexKey::new(
            handle.region_id(),
            handle.file_id().file_id(),
            FileType::Samples(0),
        );
        disk.queue_download(
            key,
            path.to_string(),
            origin_store.clone(),
            SIZE,
            Some(handle.clone()),
        );
        drain_file_cache(&disk).await;
        assert!(disk.contains_key(&key));
        origin_reads.take();
        local_reads.take();

        // A resident part serves `read` with one unsplit local read and zero remote/origin I/O.
        let got = area.read(0..SIZE).await.unwrap();
        assert_eq!(&got[..], &data[..]);
        let reads = local_reads.take();
        assert_eq!(reads.len(), 1, "local hit must issue one unsplit read");
        assert_eq!((reads[0].1.offset(), reads[0].1.size().unwrap()), (0, SIZE));
        assert!(remote.queries().is_empty());
        assert!(origin_reads.take().is_empty());

        // `fetch` takes the same unsplit local fast path.
        let got = area
            .fetch(std::iter::once(0..SIZE).collect())
            .await
            .unwrap();
        assert_eq!(got.len(), 1);
        assert_eq!(&got[0][..], &data[..]);
        let reads = local_reads.take();
        assert_eq!(reads.len(), 1, "local hit must issue one unsplit fetch");
        assert_eq!((reads[0].1.offset(), reads[0].1.size().unwrap()), (0, SIZE));
        assert!(remote.queries().is_empty());
        assert!(origin_reads.take().is_empty());

        // Empty inputs touch neither the local file cache nor remote/origin stores.
        let misses = CACHE_MISS.with_label_values(&[crate::cache::FILE_TYPE]);
        let before = misses.get();
        assert!(area.read(0..0).await.unwrap().is_empty());
        assert!(area.fetch(Vec::new()).await.unwrap().is_empty());
        assert_eq!(
            area.fetch(std::iter::once(0..0).collect()).await.unwrap(),
            vec![bytes::Bytes::new()]
        );
        assert_eq!(misses.get(), before);
        assert!(local_reads.take().is_empty());
        assert!(remote.queries().is_empty());
        assert!(origin_reads.take().is_empty());

        {
            let io = io.lock().unwrap();
            assert_eq!((io.write_cache_hit, io.write_cache_miss), (2, 0));
            assert_eq!(io.write_cache.bytes, 2 * SIZE);
            assert_eq!(io.store.bytes + io.shared_cache.bytes, 0);
        }
        // After eviction, both `read` and `fetch` check the local cache at most once.
        disk.remove(key).await;
        assert!(!disk.contains_key(&key));

        let before = misses.get();
        let got = area.read(0..SIZE).await.unwrap();
        assert_eq!(&got[..], &remote_data[..]);
        assert_eq!(
            misses.get() - before,
            1,
            "local miss on read must increment CACHE_MISS once"
        );
        assert_eq!(remote.reads().len(), 1);
        assert_eq!(remote.reads()[0].slices.len(), 2);
        assert!(origin_reads.take().is_empty());

        let before = misses.get();
        let got = area
            .fetch(std::iter::once(0..SIZE).collect())
            .await
            .unwrap();
        assert_eq!(got.len(), 1);
        assert_eq!(&got[0][..], &remote_data[..]);
        assert_eq!(
            misses.get() - before,
            1,
            "local miss on fetch must increment CACHE_MISS once"
        );
        assert_eq!(remote.reads().len(), 2);
        assert_eq!(remote.reads()[1].slices.len(), 2);
        let io = io.lock().unwrap();
        assert_eq!((io.write_cache_hit, io.write_cache_miss), (2, 2));
        assert_eq!(io.shared_cache.bytes, 2 * SIZE);
        assert_eq!(io.store.bytes, 0);
        assert!(origin_reads.take().is_empty());
    }

    #[test]
    fn page_fetch_charge_counts_shared_pages_once() {
        let part = 100..125;
        assert_eq!(
            aligned_page_fetch_bytes(
                &part,
                8,
                &[101..103, 106..113, 113..115, 118..118, 124..125]
            ),
            Some(46)
        );
        assert_eq!(
            aligned_page_fetch_bytes(&part, 8, &[101..110, 103..114, 103..104]),
            Some(53)
        );
        assert_eq!(aligned_page_fetch_bytes(&part, 8, &[]), Some(0));
    }

    #[tokio::test]
    async fn decoded_series_can_use_the_only_page_load_worker() {
        let manager = CacheManager::builder()
            .index_result_cache_size(8192)
            .build();
        manager
            .narthex_load_pool
            .get_or_init(|| LoadPool::new(std::num::NonZeroUsize::MIN, tokio::spawn));
        let cache = manager.index_result_cache().unwrap();
        let key = SeriesIndexKey {
            generation: FileId::random(),
            part_id: 0,
            offset: 0,
        };
        let value = tokio::time::timeout(
            std::time::Duration::from_secs(2),
            cache.load_series_column(key, async {
                Ok(series::reader::Decoded::Null(
                    manager
                        .narthex_load_pool()
                        .run(async { 42_usize })
                        .await
                        .unwrap(),
                ))
            }),
        )
        .await
        .expect("decoded series load must leave a worker free for the page")
        .unwrap();
        assert!(matches!(*value, series::reader::Decoded::Null(42)));
    }

    #[tokio::test]
    async fn decoded_series_keys_distinguish_generation_and_representation() {
        use series::reader::{Decoded, DecodedProjection};

        let cache = IndexResultCache::new(8192);
        let key = SeriesIndexKey {
            generation: FileId::random(),
            part_id: 0,
            offset: 32,
        };
        let mut metrics = crate::read::scan_util::SeriesReadMetrics::default();
        for (key, rows) in [
            (key, 3),
            (
                SeriesIndexKey {
                    generation: FileId::random(),
                    ..key
                },
                4,
            ),
            (SeriesIndexKey { part_id: 1, ..key }, 5),
            (SeriesIndexKey { offset: 64, ..key }, 6),
            (key, 3),
        ] {
            let value = cache
                .load_series_column(key, async {
                    metrics.series_column_reads += 1;
                    Ok(Decoded::Null(rows))
                })
                .await
                .unwrap();
            assert!(matches!(*value, Decoded::Null(n) if n == rows));
        }
        assert_eq!(metrics.series_column_reads, 4);
        let block = cache
            .load_series_block(key, async {
                Ok(DecodedProjection::from([(
                    "tag".into(),
                    Arc::new(Decoded::Null(7)),
                )]))
            })
            .await
            .unwrap();
        assert!(matches!(block["tag"].as_ref(), Decoded::Null(7)));
    }

    #[tokio::test]
    async fn compressed_key_frames_are_reused_only_for_their_generation_and_range() {
        let strategy = CacheStrategy::EnableAll(Arc::new(
            CacheManager::builder().sst_meta_cache_size(8192).build(),
        ));
        let cache = strategy.narthex_cache().unwrap();
        let store =
            object_store::ObjectStore::new(object_store::services::Memory::default()).unwrap();
        let reader = ObjectReader::open(None, None, FileType::Samples(0), &store, "samples", 128)
            .await
            .unwrap();
        let mut part = PartArea::new(
            reader,
            Some(cache),
            NarthexPartKey {
                samples_location: None,
                generation: FileId::random(),
                part_id: 0,
            },
            0..128,
            SliceKind::Index,
        );
        let first = bytes::Bytes::from_static(b"labels-a");
        assert_eq!(
            part.load_sample_key_frame(0..4, first.len(), async { Ok(first.clone()) })
                .await
                .unwrap(),
            first,
        );
        assert_eq!(
            part.load_sample_key_frame(0..4, first.len(), async {
                panic!("a warmed frame should bypass the loader")
            })
            .await
            .unwrap(),
            first,
        );
        let second = bytes::Bytes::from_static(b"labels-b");
        assert_eq!(
            part.load_sample_key_frame(4..8, second.len(), async { Ok(second.clone()) })
                .await
                .unwrap(),
            second,
        );
        part.part.generation = FileId::random();
        assert_eq!(
            part.load_sample_key_frame(0..4, second.len(), async { Ok(second.clone()) })
                .await
                .unwrap(),
            second,
        );
    }

    #[tokio::test]
    async fn oversized_metadata_is_returned_without_retention() {
        let strategy = CacheStrategy::EnableAll(Arc::new(
            CacheManager::builder().sst_meta_cache_size(8192).build(),
        ));
        let cache = strategy.narthex_cache().unwrap();
        let generation = FileId::random();
        for expected in [1, 2] {
            let value = load(
                Some(&cache),
                MetadataIdentity::SamplesDirectory(NarthexPartKey {
                    samples_location: None,
                    generation,
                    part_id: 0,
                }),
                |_| usize::MAX,
                move || async move { Ok(Vec::<samples::Group>::with_capacity(expected)) },
            )
            .await
            .unwrap();
            assert_eq!(value.capacity(), expected);
        }
    }

    #[tokio::test]
    async fn lost_worker_reply_retries_metadata_without_caching() {
        let manager = CacheManager::builder().sst_meta_cache_size(8192).build();
        // The second load needs the only slot back from the panicking job.
        manager
            .narthex_load_pool
            .get_or_init(|| LoadPool::new(std::num::NonZeroUsize::MIN, tokio::spawn));
        let strategy = CacheStrategy::EnableAll(Arc::new(manager));
        let cache = strategy.narthex_cache().unwrap();
        let generation = FileId::random();
        let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let loader = {
            let calls = calls.clone();
            move || async move {
                let attempt = calls.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                assert_ne!(attempt, 0, "worker lost during metadata read");
                Ok(Vec::<samples::Group>::with_capacity(attempt))
            }
        };
        let read = || {
            load(
                Some(&cache),
                MetadataIdentity::SamplesDirectory(NarthexPartKey {
                    samples_location: None,
                    generation,
                    part_id: 0,
                }),
                |_| 1,
                loader.clone(),
            )
        };
        assert_eq!(read().await.unwrap().capacity(), 1);
        assert_eq!(read().await.unwrap().capacity(), 2);
        assert_eq!(read().await.unwrap().capacity(), 2);
    }

    #[tokio::test]
    async fn paused_reader_shares_the_workers_load() {
        let strategy = CacheStrategy::EnableAll(Arc::new(
            CacheManager::builder().sst_meta_cache_size(8192).build(),
        ));
        let cache = strategy.narthex_cache().unwrap();
        let generation = FileId::random();
        let started = Arc::new(tokio::sync::Notify::new());
        let release = Arc::new(tokio::sync::Notify::new());
        let loader = {
            let started = started.clone();
            let release = release.clone();
            move || async move {
                started.notify_one();
                release.notified().await;
                Ok(Vec::<samples::Group>::new())
            }
        };
        let mut first = Box::pin(load(
            Some(&cache),
            MetadataIdentity::SamplesDirectory(NarthexPartKey {
                samples_location: None,
                generation,
                part_id: 0,
            }),
            |_| 1,
            loader,
        ));
        assert!(futures::poll!(&mut first).is_pending());
        started.notified().await;
        let mut second = Box::pin(load(
            Some(&cache),
            MetadataIdentity::SamplesDirectory(NarthexPartKey {
                samples_location: None,
                generation,
                part_id: 0,
            }),
            |_| 1,
            || async {
                Err::<Vec<samples::Group>, _>(crate::series_index::columnar::invalid(
                    "duplicate storage load",
                ))
            },
        ));
        assert!(futures::poll!(&mut second).is_pending());
        release.notify_one();
        let other = tokio::time::timeout(std::time::Duration::from_secs(5), second)
            .await
            .unwrap()
            .unwrap();
        assert!(Arc::ptr_eq(&first.await.unwrap(), &other));
    }

    #[tokio::test]
    async fn bulk_once_reuses_warmed_columnar_metadata_without_data_caches_or_downloads() {
        let manager = Arc::new(
            CacheManager::builder()
                .sst_meta_cache_size(8192)
                .page_cache_size(1024 * 1024)
                .index_result_cache_size(4096)
                .prefilter_result_cache_size(4096)
                .build(),
        );
        let enable_all = CacheStrategy::EnableAll(manager.clone());
        let bulk = CacheStrategy::BulkOnce(manager);
        let warm_cache = enable_all.narthex_cache().unwrap();
        let bulk_cache = bulk.narthex_cache().unwrap();
        assert!(!bulk_cache.download_on_miss);
        assert!(bulk_cache.data_manager().is_none());

        let store =
            object_store::ObjectStore::new(object_store::services::Memory::default()).unwrap();
        let reader = ObjectReader::open(
            Some(&bulk_cache),
            None,
            FileType::Samples(0),
            &store,
            "samples",
            128,
        )
        .await
        .unwrap();
        assert!(reader.refill.is_none());

        let part_meta = NarthexPartKey {
            samples_location: None,
            generation: FileId::random(),
            part_id: 0,
        };
        let warmed_dir = load(
            Some(&warm_cache),
            MetadataIdentity::SamplesDirectory(part_meta.clone()),
            |_| 1,
            || async { Ok(Vec::<samples::Group>::with_capacity(3)) },
        )
        .await
        .unwrap();
        let reused_dir = load(
            Some(&bulk_cache),
            MetadataIdentity::SamplesDirectory(part_meta.clone()),
            |_| 1,
            || async {
                Err::<Vec<samples::Group>, _>(crate::series_index::columnar::invalid(
                    "bulk-once scan should reuse warmed columnar metadata",
                ))
            },
        )
        .await
        .unwrap();
        assert!(Arc::ptr_eq(&warmed_dir, &reused_dir));

        let warm_part = PartArea::new(
            reader.clone(),
            Some(warm_cache),
            part_meta.clone(),
            0..128,
            SliceKind::Index,
        );
        let bulk_part = PartArea::new(
            reader,
            Some(bulk_cache),
            part_meta,
            0..128,
            SliceKind::Index,
        );
        let frame = bytes::Bytes::from_static(b"warmed-key-frame");
        assert_eq!(
            warm_part
                .load_sample_key_frame(0..8, frame.len(), async { Ok(frame.clone()) })
                .await
                .unwrap(),
            frame,
        );
        assert_eq!(
            bulk_part
                .load_sample_key_frame(0..8, frame.len(), async {
                    panic!("bulk-once scan should reuse warmed sample key frame")
                })
                .await
                .unwrap(),
            frame,
        );

        let exprs: Arc<[datafusion::logical_expr::Expr]> = Arc::from([]);
        let ranges = [0..8, 8..16];
        assert!(warm_part.prefilter(0, &exprs).is_some());
        assert!(bulk_part.prefilter(0, &exprs).is_none());
        assert!(warm_part.series_index(0).is_some());
        assert!(bulk_part.series_index(0).is_none());
        assert!(warm_part.sorted_page_fetch_bytes(&ranges).is_some());
        assert!(bulk_part.sorted_page_fetch_bytes(&ranges).is_none());
        assert!(
            bulk_part
                .cached_ranges(&ranges, None)
                .await
                .unwrap()
                .is_none()
        );
    }
}
