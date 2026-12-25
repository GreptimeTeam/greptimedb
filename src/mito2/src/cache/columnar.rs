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

use common_cache::page::PageLayout;
use datatypes::arrow::datatypes::SchemaRef;
use snafu::IntoError;
use store_api::storage::FileId;

use crate::cache::file_cache::{FileCacheRef, FileType, IndexKey};
use crate::cache::index::result_cache::{IndexResultCache, SeriesIndexKey};
use crate::cache::sst_page::{PageReadMode, SstPageCache};
use crate::cache::write_cache::WriteCacheRef;
use crate::cache::{
    CacheManagerRef, CacheStrategy, DecodedMeta, MetaValue, NarthexPrefilterBlock, PrefilterKey,
    SstDecodedMetaCache, SstDecodedMetaKey, UsageRegistration,
};
use crate::error::Result;
use crate::metrics::{CACHE_HIT, CACHE_MISS};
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

/// Selects the caches a Narthex reader may access for a given operation.
#[derive(Clone)]
pub(crate) struct NarthexCache {
    memory: MemoryCache,
    disk: Option<WriteCacheRef>,
    download_on_miss: bool,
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
            Self::EnableAll(manager) => Some(NarthexCache {
                memory: MemoryCache::All(manager.clone()),
                disk: manager.write_cache().cloned(),
                download_on_miss: true,
            }),
            Self::BulkOnce(manager) => Some(NarthexCache {
                memory: MemoryCache::MetadataOnly(manager.clone()),
                disk: manager.write_cache().cloned(),
                download_on_miss: false,
            }),
            Self::Compaction(manager) => NarthexCache::maintenance(manager.write_cache()),
            Self::Disabled => None,
        }
    }
}

impl NarthexCache {
    /// Allows maintenance reads to use files already present on disk.
    pub(crate) fn maintenance(disk: Option<&WriteCacheRef>) -> Option<Self> {
        Some(Self {
            memory: MemoryCache::Disabled,
            disk: Some(disk?.clone()),
            download_on_miss: false,
        })
    }

    /// Keeps file-cache fallback and leaves decoded metadata and downloads disabled.
    pub(crate) fn series_merge(manager: &CacheManagerRef) -> Option<Self> {
        let Some(pages) = &manager.page_cache else {
            return Self::maintenance(manager.write_cache());
        };
        Some(Self {
            memory: MemoryCache::LookupOnly(pages.clone()),
            disk: manager.write_cache().cloned(),
            download_on_miss: false,
        })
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
        Some(Self {
            memory: MemoryCache::All(manager.clone()),
            disk: manager.write_cache().cloned(),
            download_on_miss: false,
        })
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

/// Reads each immutable object locally when resident. The remote reader retains
/// its coalescing options and serves the same ranges on eviction.
#[derive(Clone)]
pub(crate) struct ObjectReader {
    remote: object_store::Reader,
    refill_on_read: bool,
    coalesce_local_ranges: bool,
    refill: Option<Arc<NarthexRefill>>,
    local: Option<(FileCacheRef, IndexKey)>,
}

struct NarthexRefill {
    store: object_store::ObjectStore,
    path: String,
    size: u64,
    pin: crate::sst::file::FileHandle,
    queued: std::sync::atomic::AtomicBool,
}

impl ObjectReader {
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
        const READ_CHUNK: usize = 256 * 1024;
        let gap = match (kind, cache.map(|c| &c.memory)) {
            // OpenDAL splits each merged range into chunks. Skipping a cached
            // gap of at least one chunk can never add a request. Smaller gaps
            // stay coalesced to avoid fragmenting a sequential merge.
            (FileType::Series(_), Some(MemoryCache::LookupOnly(_))) => READ_CHUNK - 1,
            (FileType::Series(_), _) => byte_range::MERGE_GAP,
            _ => 0,
        };
        let remote = store
            .reader_with(path)
            .concurrent(byte_range::FETCH_PARALLELISM)
            .chunk(READ_CHUNK)
            .gap(gap)
            .await
            .context(crate::error::OpenDalSnafu)?;
        Ok(Self {
            remote,
            refill_on_read: false,
            coalesce_local_ranges: false,
            local,
            refill,
        })
    }

    /// Enables refill on a miss for payload reads.
    pub(crate) fn with_refill(mut self) -> Self {
        self.refill_on_read = true;
        self
    }

    fn queue_refill(&self) {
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

    pub(crate) async fn fetch(
        &self,
        ranges: Vec<std::ops::Range<u64>>,
    ) -> object_store::Result<Vec<bytes::Bytes>> {
        if let Some((cache, key)) = &self.local {
            let bytes = if self.coalesce_local_ranges {
                // Local reads aren't chunked. Keep a merge window to one read,
                // even if the first and last missing pages are far apart.
                cache.read_ranges_with_gap(*key, &ranges, usize::MAX).await
            } else {
                cache.read_ranges(*key, &ranges).await
            };
            if let Some(bytes) = bytes {
                return Ok(bytes);
            }
        }
        if self.refill_on_read {
            self.queue_refill();
        }
        byte_range::fetch_from_reader(&self.remote, ranges).await
    }

    /// Reads a single range, falling back to the remote object on a file cache miss.
    pub(crate) async fn read(&self, range: Range<u64>) -> object_store::Result<bytes::Bytes> {
        if let Some(bytes) = self.read_local(&range).await {
            return Ok(bytes);
        }
        if self.refill_on_read {
            self.queue_refill();
        }
        self.remote.read(range).await.map(|b| b.to_bytes())
    }

    fn has_local_file(&self) -> bool {
        self.local
            .as_ref()
            .is_some_and(|(cache, key)| cache.contains_key(key))
    }

    async fn read_local(&self, range: &Range<u64>) -> Option<bytes::Bytes> {
        let (cache, key) = self.local.as_ref()?;
        cache
            .read_ranges(*key, std::slice::from_ref(range))
            .await?
            .pop()
    }
}

/// Byte ranges are relative to one validated payload or key area of an immutable part.
#[derive(Clone)]
pub(crate) struct PartArea {
    pub(crate) reader: ObjectReader,
    cache: Option<NarthexCache>,
    part: NarthexPartKey,
    bounds: std::ops::Range<u64>,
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
    ) -> Self {
        Self {
            reader: reader.with_refill(),
            cache,
            part,
            bounds,
        }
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
        let bytes = self
            .reader
            .read(range)
            .await
            .context(crate::error::OpenDalSnafu)?;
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
        let reader = NarthexPageReader {
            reader: ObjectReader {
                coalesce_local_ranges: matches!(mode, PageReadMode::LookupOnly),
                ..self.reader.clone()
            },
            bounds: self.bounds.clone(),
            _guard: guard,
        };
        pages
            .fetch_narthex(mode, &self.part, &self.bounds, &relative, reader)
            .await
            .map(|(buffers, mut stats)| {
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
    reader: ObjectReader,
    bounds: std::ops::Range<u64>,
    _guard: Option<Arc<dyn Send + Sync>>,
}

#[async_trait::async_trait]
impl common_base::range_read::RangeReader for NarthexPageReader {
    async fn metadata(&self) -> std::io::Result<common_base::range_read::Metadata> {
        Ok(common_base::range_read::Metadata {
            content_length: self.bounds.end - self.bounds.start,
        })
    }
    async fn read(&self, range: std::ops::Range<u64>) -> std::io::Result<bytes::Bytes> {
        self.reader
            .read(self.bounds.start + range.start..self.bounds.start + range.end)
            .await
            .map_err(narthex_page_io_error)
    }
    async fn read_vec(
        &self,
        ranges: &[std::ops::Range<u64>],
    ) -> std::io::Result<Vec<bytes::Bytes>> {
        let ranges = ranges
            .iter()
            .map(|r| self.bounds.start + r.start..self.bounds.start + r.end)
            .collect::<Vec<_>>();
        self.reader
            .fetch(ranges)
            .await
            .map_err(narthex_page_io_error)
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
    use common_cache::LoadPool;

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

        let warm_part = PartArea::new(reader.clone(), Some(warm_cache), part_meta.clone(), 0..128);
        let bulk_part = PartArea::new(reader, Some(bulk_cache), part_meta, 0..128);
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
