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

//! Immutable byte pages backed by native cache loading and direct range reads.

#[cfg(test)]
mod tests;

use std::collections::{BTreeMap, BTreeSet};
use std::hash::Hash;
use std::io;
use std::num::NonZeroU64;
use std::ops::Range;
use std::sync::Arc;
use std::time::Duration;

use bytes::{Bytes, BytesMut};
use common_base::range_read::RangeReader;

use crate::metrics::{CacheMetrics, CacheSizeMetric, CacheSizeRegistration};
use crate::page::PageLayout;
use crate::{Cache, LoadPool, RemovalCause, batch};

/// Business-level events; callers retain their existing hit/miss metric units.
pub enum PageEvent {
    /// Unique logical page lookups in one request, before any missing loads execute.
    Lookup { hits: usize, misses: usize },
    /// One successful native page loader, excluding waiters and hits.
    Loaded { bytes: u64 },
    /// Backend eviction, excluding unadmitted values released by their owners.
    Evicted { cause: RemovalCause },
}

/// Caller-bound metrics without storage-engine dependencies or global registrations.
#[derive(Clone)]
pub struct PageCacheObserver {
    pub bytes: CacheSizeMetric,
    pub capacity: CacheSizeMetric,
    pub loads: Option<Arc<CacheMetrics>>,
    pub events: Arc<dyn Fn(PageEvent) + Send + Sync>,
}

/// Byte accounting for one successful fetch. Hits are initial lookups, not waiters.
#[derive(Debug, Default)]
pub struct PageFetchStats {
    /// Bytes physically read by this request for missing pages.
    pub loaded_bytes: u64,
    pub cache_hit: usize,
    pub cache_miss: usize,
    /// Requested intersections already cached; overlapping requests count repeatedly.
    pub cached_bytes: u64,
    pub cached_fragments: usize,
    /// Original request lengths, including duplicates and overlaps.
    pub requested_bytes: u64,
    /// Sum of unique logical page lengths, clipped at EOF, including cache hits.
    pub aligned_bytes: u64,
    /// Union of original request byte ranges, excluding overlaps.
    pub unique_requested_bytes: u64,
}

/// Caches fixed-size byte pages of immutable content identified by `K`.
/// File identity must include any version needed to distinguish different contents.
/// Missing pages elected by this fetch are submitted through [`RangeReader::read_vec`].
pub struct PagedCache<K> {
    cache: Cache<(K, u64), Arc<CachedPage>>,
    page_size: u64,
    observer: PageCacheObserver,
    _capacity_registration: CacheSizeRegistration,
}

impl<K: Hash + Eq + Clone + Send + Sync + 'static> PagedCache<K> {
    /// Creates an independent cache budget. Zero page size is rejected by fetch.
    pub fn new(
        name: &str,
        capacity: u64,
        page_size: u64,
        weigher: impl Fn(&(K, u64), &Bytes) -> u32 + Send + Sync + 'static,
        observer: PageCacheObserver,
    ) -> Self {
        Self::new_with_ttl(name, capacity, page_size, weigher, observer, None)
    }

    /// Creates a page cache with optional expiration measured from insertion.
    pub fn new_with_ttl(
        name: &str,
        capacity: u64,
        page_size: u64,
        weigher: impl Fn(&(K, u64), &Bytes) -> u32 + Send + Sync + 'static,
        observer: PageCacheObserver,
        ttl: Option<Duration>,
    ) -> Self {
        let events = observer.events.clone();
        let mut cache = Cache::new_with_ttl(
            name,
            capacity,
            move |key, value: &Arc<CachedPage>| weigher(key, &value.bytes),
            move |_, _, cause| {
                events(PageEvent::Evicted { cause });
            },
            ttl,
        )
        .with_size_metric(observer.bytes.clone());
        if let Some(metrics) = &observer.loads {
            cache = cache.with_metrics(metrics.clone());
        }
        let capacity_registration = observer.capacity.register(move || capacity);
        Self {
            _capacity_registration: capacity_registration,
            cache,
            page_size,
            observer,
        }
    }

    /// Invalidates completed pages. Concurrent loads are not fenced.
    pub fn invalidate_if(
        &self,
        predicate: impl Fn(&K) -> bool + Send + Sync + 'static,
    ) -> io::Result<()> {
        self.cache
            .invalidate_if(move |(file, _), _| predicate(file))
    }

    /// Looks up a completed page without updating business lookup counters.
    pub async fn contains(&self, file: &K, page_id: u64) -> bool {
        self.cache.get(&(file.clone(), page_id)).await.is_some()
    }

    /// Recovers immutable file size from a requested page already in memory.
    pub async fn known_file_size(&self, file: &K, ranges: &[Range<u64>]) -> Option<u64> {
        let layout = PageLayout::new(NonZeroU64::new(self.page_size)?, u64::MAX);
        for range in ranges {
            for id in layout.page_ids(range.clone()).ok()? {
                if let Some(page) = self.cache.get(&(file.clone(), id)).await {
                    return Some(page.file_size);
                }
            }
        }
        None
    }

    /// Applies pending cache admission and eviction work.
    pub async fn run_pending_tasks(&self) {
        self.cache.run_pending_tasks().await;
    }

    /// Fetches bytes in input order. The reader must address the same immutable
    /// content as `file`. Each successful loader reads one complete missing page.
    pub async fn fetch<R: RangeReader + ?Sized>(
        &self,
        file: K,
        file_size: u64,
        ranges: &[Range<u64>],
        reader: &R,
    ) -> Result<(Vec<Bytes>, PageFetchStats), Arc<io::Error>> {
        let areas = [PageArea::whole(file, file_size)];
        let ranges = single_area_ranges(ranges);
        self.fetch_areas(&areas, &ranges, reader).await
    }

    /// Fetches `(area index, area-relative range)` requests in input order.
    ///
    /// Each area pages from its own first byte, so its pages never cover bytes
    /// outside it. Missing pages of all areas are read through one
    /// [`RangeReader::read_vec`] call, addressed at `area.offset + page offset`.
    pub async fn fetch_areas<R: RangeReader + ?Sized>(
        &self,
        areas: &[PageArea<K>],
        ranges: &[(usize, Range<u64>)],
        reader: &R,
    ) -> Result<(Vec<Bytes>, PageFetchStats), Arc<io::Error>> {
        self.fetch_inner(areas, ranges, |missing| self.load_missing(missing, reader))
            .await
    }

    /// Looks up resident pages inline and drives all missing pages as one
    /// worker job, preserving vector reads and sharing concurrent page loads.
    pub async fn fetch_in_pool<R: RangeReader + 'static>(
        self: &Arc<Self>,
        pool: &LoadPool,
        file: K,
        file_size: u64,
        ranges: &[Range<u64>],
        reader: Arc<R>,
    ) -> Result<(Vec<Bytes>, PageFetchStats), Arc<io::Error>> {
        let areas = [PageArea::whole(file, file_size)];
        let ranges = single_area_ranges(ranges);
        self.fetch_inner(&areas, &ranges, move |missing| async move {
            let cache = self.clone();
            let worker_reader = reader.clone();
            let pages = missing.clone();
            if let Some(result) = pool
                .run(async move { cache.load_missing(pages, &*worker_reader).await })
                .await
            {
                return result;
            }
            // No worker can deliver this result. Read directly, without taking
            // a Moka initializer on the query stream.
            let spans = missing
                .iter()
                .map(|page| page.read.clone())
                .collect::<Vec<_>>();
            let buffers = reader.read_vec(&spans).await?;
            if buffers.len() != spans.len()
                || buffers
                    .iter()
                    .zip(&spans)
                    .any(|(buf, r)| buf.len() as u64 != r.end - r.start)
            {
                return Err(invalid_request());
            }
            let bytes = buffers.iter().map(|buf| buf.len() as u64).sum();
            Ok((
                missing
                    .into_iter()
                    .map(|page| page.slot)
                    .zip(buffers)
                    .collect(),
                bytes,
            ))
        })
        .await
    }

    async fn fetch_inner<F: Future<Output = Result<LoadedPages, Arc<io::Error>>>>(
        &self,
        areas: &[PageArea<K>],
        ranges: &[(usize, Range<u64>)],
        load: impl FnOnce(Vec<MissingPage<K>>) -> F,
    ) -> Result<(Vec<Bytes>, PageFetchStats), Arc<io::Error>> {
        if areas
            .iter()
            .any(|area| area.offset.checked_add(area.size).is_none())
            || ranges.iter().any(|(area, r)| {
                areas
                    .get(*area)
                    .is_none_or(|area| r.start > r.end || r.end > area.size)
            })
        {
            return Err(invalid_request());
        }
        let page_size = NonZeroU64::new(self.page_size).ok_or_else(invalid_request)?;
        let layouts = areas
            .iter()
            .map(|area| PageLayout::new(page_size, area.size))
            .collect::<Vec<_>>();
        let mut stats = PageFetchStats::default();
        let mut slots = BTreeSet::new();
        let mut absolute = Vec::with_capacity(ranges.len());
        for (area, range) in ranges {
            stats.requested_bytes = stats
                .requested_bytes
                .checked_add(range.end - range.start)
                .ok_or_else(invalid_request)?;
            let ids = layouts[*area].page_ids(range.clone()).map_err(Arc::new)?;
            slots.extend(ids.map(|id| (*area, id)));
            let offset = areas[*area].offset;
            absolute.push(offset + range.start..offset + range.end);
        }
        stats.unique_requested_bytes = unique_requested_bytes(&absolute);
        let mut pages = BTreeMap::new();
        let mut missing = Vec::new();
        for (index, id) in slots {
            let area = &areas[index];
            let range = layouts[index].page_range(id).ok_or_else(invalid_request)?;
            stats.aligned_bytes += range.end - range.start;
            let key = (area.key.clone(), id);
            if let Some(page) = self.cache.get(&key).await {
                check_file_size(&page, area.size)?;
                pages.insert((index, id), page.bytes.clone());
            } else {
                missing.push(MissingPage {
                    slot: (index, id),
                    key,
                    read: area.offset + range.start..area.offset + range.end,
                    size: area.size,
                });
            }
        }
        missing.sort_unstable_by_key(|page| page.read.start);
        for (area, range) in ranges {
            let layout = &layouts[*area];
            for id in layout.page_ids(range.clone()).map_err(Arc::new)? {
                if pages.contains_key(&(*area, id)) {
                    let slice = layout
                        .request_slice(id, range.clone())
                        .map_err(Arc::new)?
                        .ok_or_else(invalid_request)?;
                    stats.cached_bytes += slice.len() as u64;
                    stats.cached_fragments += 1;
                }
            }
        }
        stats.cache_hit = pages.len();
        stats.cache_miss = missing.len();
        (self.observer.events)(PageEvent::Lookup {
            hits: stats.cache_hit,
            misses: stats.cache_miss,
        });
        if !missing.is_empty() {
            let (loaded, bytes) = load(missing).await?;
            pages.extend(loaded);
            stats.loaded_bytes = bytes;
        }
        let mut output = Vec::with_capacity(ranges.len());
        for (area, range) in ranges {
            if range.is_empty() {
                output.push(Bytes::new());
                continue;
            }
            let layout = &layouts[*area];
            let ids = layout.page_ids(range.clone()).map_err(Arc::new)?;
            if ids.end - ids.start == 1 {
                let slice = layout
                    .request_slice(ids.start, range.clone())
                    .map_err(Arc::new)?
                    .ok_or_else(invalid_request)?;
                let page = pages.get(&(*area, ids.start)).ok_or_else(invalid_request)?;
                if slice.end > page.len() {
                    return Err(invalid_request());
                }
                output.push(page.slice(slice));
                continue;
            }
            let len = usize::try_from(range.end - range.start).map_err(|_| invalid_request())?;
            let mut assembled = BytesMut::with_capacity(len);
            for id in ids {
                let slice = layout
                    .request_slice(id, range.clone())
                    .map_err(Arc::new)?
                    .ok_or_else(invalid_request)?;
                let page = pages.get(&(*area, id)).ok_or_else(invalid_request)?;
                if slice.end > page.len() {
                    return Err(invalid_request());
                }
                assembled.extend_from_slice(&page[slice]);
            }
            if assembled.len() != len {
                return Err(invalid_request());
            }
            output.push(assembled.freeze());
        }
        Ok((output, stats))
    }

    async fn load_missing<R: RangeReader + ?Sized>(
        &self,
        missing: Vec<MissingPage<K>>,
        reader: &R,
    ) -> Result<LoadedPages, Arc<io::Error>> {
        let mut pages = Vec::with_capacity(missing.len());
        let mut loaded_bytes = 0;
        let loads = |requests: batch::BatchSender<_, _>| {
            missing
                .into_iter()
                .map(move |page| self.load_page(page, requests.clone()))
        };
        batch::load(
            loads,
            |ranges, replies| {
                loaded_bytes += ranges.iter().map(|r| r.end - r.start).sum::<u64>();
                async move {
                    let result = reader.read_vec(&ranges).await.and_then(|bytes| {
                        if bytes.len() == ranges.len() {
                            Ok(bytes)
                        } else {
                            Err(io::Error::new(
                                io::ErrorKind::InvalidData,
                                "Invalid page response count",
                            ))
                        }
                    });
                    match result {
                        Ok(bytes) => {
                            for (reply, bytes) in replies.into_iter().zip(bytes) {
                                let _ = reply.send(Ok(bytes));
                            }
                        }
                        Err(error) => {
                            let error = Arc::new(error);
                            for reply in replies {
                                let _ = reply.send(Err(error.clone()));
                            }
                        }
                    }
                }
            },
            |page| pages.push(page),
        )
        .await?;
        Ok((pages, loaded_bytes))
    }

    async fn load_page(
        &self,
        page: MissingPage<K>,
        requests: batch::BatchSender<Range<u64>, Result<Bytes, Arc<io::Error>>>,
    ) -> Result<((usize, u64), Bytes), Arc<io::Error>> {
        let MissingPage {
            slot,
            key,
            read,
            size,
        } = page;
        let cached = self
            .cache
            .try_get_with(&key, async {
                let bytes = requests
                    .request(read.clone())
                    .await
                    .ok_or_else(|| io::Error::other("Page read batch cancelled"))?
                    .map_err(|error: Arc<io::Error>| io::Error::new(error.kind(), error))?;
                if bytes.len() as u64 != read.end - read.start {
                    return Err(io::Error::new(
                        io::ErrorKind::UnexpectedEof,
                        "Invalid page response length",
                    ));
                }
                // Detach readers' shared backing buffers from cache accounting.
                Ok(self.create_cached_page(size, Bytes::copy_from_slice(&bytes)))
            })
            .await?;
        check_file_size(&cached, size)?;
        Ok((slot, cached.bytes.clone()))
    }

    fn create_cached_page(&self, file_size: u64, bytes: Bytes) -> Arc<CachedPage> {
        (self.observer.events)(PageEvent::Loaded {
            bytes: bytes.len() as u64,
        });
        Arc::new(CachedPage { file_size, bytes })
    }
}

/// An immutable byte span paged independently from its own first byte.
pub struct PageArea<K> {
    /// Identity of the span's content; pages are cached as `(key, page id)`.
    pub key: K,
    /// Reader position of the span's first byte.
    pub offset: u64,
    /// Span length. The last page is clipped here, and cached pages of `key`
    /// must have been loaded with the same length.
    pub size: u64,
}

impl<K> PageArea<K> {
    fn whole(key: K, size: u64) -> Self {
        Self {
            key,
            offset: 0,
            size,
        }
    }
}

/// A page this fetch must load: its output slot, cache key, reader range and area size.
#[derive(Clone)]
struct MissingPage<K> {
    slot: (usize, u64),
    key: (K, u64),
    read: Range<u64>,
    size: u64,
}

/// Loaded pages by `(area index, page id)` and the bytes read for them.
type LoadedPages = (Vec<((usize, u64), Bytes)>, u64);

fn single_area_ranges(ranges: &[Range<u64>]) -> Vec<(usize, Range<u64>)> {
    ranges.iter().map(|range| (0, range.clone())).collect()
}

struct CachedPage {
    file_size: u64,
    bytes: Bytes,
}

fn invalid_request() -> Arc<io::Error> {
    Arc::new(io::Error::new(
        io::ErrorKind::InvalidInput,
        "Invalid cached page range",
    ))
}

fn check_file_size(page: &CachedPage, expected: u64) -> Result<(), Arc<io::Error>> {
    if page.file_size != expected {
        return Err(Arc::new(io::Error::new(
            io::ErrorKind::InvalidInput,
            "Cached content identity used with inconsistent file sizes",
        )));
    }
    Ok(())
}

/// Counts the union of request ranges already validated by fetch.
pub fn unique_requested_bytes(ranges: &[Range<u64>]) -> u64 {
    let mut ranges = ranges.to_vec();
    ranges.sort_unstable_by_key(|range| range.start);
    let mut end = 0;
    let mut bytes = 0;
    for range in ranges {
        bytes += range.end.saturating_sub(range.start.max(end));
        end = end.max(range.end);
    }
    bytes
}
