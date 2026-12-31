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
    /// Ranges loaded by this request, excluding pages loaded by other tasks.
    /// A reader may also fetch gaps when coalescing these ranges.
    pub loaded_ranges: Vec<Range<u64>>,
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

impl PageFetchStats {
    /// Bytes physically read by this request for missing pages.
    pub fn loaded_bytes(&self) -> u64 {
        self.loaded_ranges.iter().map(|r| r.end - r.start).sum()
    }
}

/// Caches fixed-size byte pages of immutable content identified by `K`.
/// File identity must include any version needed to distinguish different contents.
/// Cache fills submit missing pages through [`RangeReader::read_vec`].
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

    /// Invalidates all resident entries. Existing readers may retain their values.
    pub async fn invalidate_all(&self) {
        self.cache.invalidate_all().await;
    }

    /// Samples cache occupancy without touching the admission policy.
    pub fn stats(&self) -> crate::CacheStats {
        self.cache.stats()
    }

    /// Returns the logical page size in bytes.
    pub fn page_size(&self) -> u64 {
        self.page_size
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

    /// Fetches ranges in input order, driving cache fills on the calling task.
    /// Concurrent requests for the same page share a load. The reader must
    /// address the immutable content identified by `file`.
    pub async fn fetch<R: RangeReader + ?Sized>(
        &self,
        file: K,
        file_size: u64,
        ranges: &[Range<u64>],
        reader: &R,
    ) -> Result<(Vec<Bytes>, PageFetchStats), Arc<io::Error>> {
        self.fetch_inner(&file, file_size, ranges, |layout, missing, _| {
            self.load_missing(&file, layout, file_size, missing, reader)
        })
        .await
    }

    /// Returns ranges in input order using completed pages and direct reads on misses.
    /// Skips in-flight loads and leaves missing pages out of the cache. A single
    /// range with no hits is read as requested, without rounding to page boundaries.
    pub async fn fetch_lookup_only<R: RangeReader + ?Sized>(
        &self,
        file: K,
        file_size: u64,
        ranges: &[Range<u64>],
        reader: &R,
    ) -> Result<(Vec<Bytes>, PageFetchStats), Arc<io::Error>> {
        // TODO(weny): Share in-flight reads with queries without admitting scan-only pages (#11541).
        self.fetch_inner(
            &file,
            file_size,
            ranges,
            |layout, missing, cold| async move {
                // A cold sequential read needs neither page alignment nor a second
                // buffer to assemble the original range.
                if cold && let [range] = ranges {
                    let bytes = reader.read(range.clone()).await?;
                    check_response_length(range, &bytes)?;
                    return Ok(PageRead::Range(range.clone(), bytes));
                }
                read_missing(layout, missing, reader).await
            },
        )
        .await
    }

    /// Looks up resident pages on the calling task and submits misses as one
    /// job to the supplied [`LoadPool`]. Cache fills are shared with [`Self::fetch`].
    /// A lost worker reply falls back to a direct read without filling the cache.
    pub async fn fetch_in_pool<R: RangeReader + 'static>(
        self: &Arc<Self>,
        pool: &LoadPool,
        file: K,
        file_size: u64,
        ranges: &[Range<u64>],
        reader: Arc<R>,
    ) -> Result<(Vec<Bytes>, PageFetchStats), Arc<io::Error>> {
        let file_key = &file;
        self.fetch_inner(
            file_key,
            file_size,
            ranges,
            move |layout, missing, _| async move {
                let cache = self.clone();
                let key = file_key.clone();
                let worker_reader = reader.clone();
                let ids = missing.clone();
                if let Some(result) = pool
                    .run(async move {
                        cache
                            .load_missing(&key, layout, file_size, ids, &*worker_reader)
                            .await
                    })
                    .await
                {
                    return result;
                }
                // No worker can deliver this result. Read directly, without taking
                // a Moka initializer on the query stream.
                read_missing(layout, missing, &*reader).await
            },
        )
        .await
    }

    async fn fetch_inner<F: Future<Output = Result<PageRead, Arc<io::Error>>>>(
        &self,
        file: &K,
        file_size: u64,
        ranges: &[Range<u64>],
        load: impl FnOnce(PageLayout, Vec<u64>, bool) -> F,
    ) -> Result<(Vec<Bytes>, PageFetchStats), Arc<io::Error>> {
        if ranges.iter().any(|r| r.start > r.end || r.end > file_size) {
            return Err(invalid_request());
        }
        let page_size = NonZeroU64::new(self.page_size).ok_or_else(invalid_request)?;
        let layout = PageLayout::new(page_size, file_size);
        let mut stats = PageFetchStats::default();
        let mut contiguous = 0..0;
        let mut ids = BTreeSet::new();
        let mut fragments = 0;
        for range in ranges {
            stats.requested_bytes = stats
                .requested_bytes
                .checked_add(range.end - range.start)
                .ok_or_else(invalid_request)?;
            let page_ids = layout.page_ids(range.clone()).map_err(Arc::new)?;
            // Overlapping ranges can request the same page more than once.
            fragments += (page_ids.end - page_ids.start) as usize;
            if ranges.len() == 1 {
                // A single range already names distinct pages in order.
                contiguous = page_ids;
            } else {
                ids.extend(page_ids);
            }
        }
        stats.unique_requested_bytes = unique_requested_bytes(ranges);
        let mut pages = BTreeMap::new();
        let mut missing = Vec::new();
        for id in contiguous.chain(ids) {
            let range = layout.page_range(id).ok_or_else(invalid_request)?;
            stats.aligned_bytes += range.end - range.start;
            if let Some(page) = self.cache.get(&(file.clone(), id)).await {
                check_file_size(&page, file_size)?;
                pages.insert(id, page.bytes.clone());
            } else {
                missing.push(id);
            }
        }
        if missing.is_empty() {
            stats.cached_bytes = stats.requested_bytes;
            stats.cached_fragments = fragments;
        } else if !pages.is_empty() {
            for range in ranges {
                for id in layout.page_ids(range.clone()).map_err(Arc::new)? {
                    if pages.contains_key(&id) {
                        let slice = layout
                            .request_slice(id, range.clone())
                            .map_err(Arc::new)?
                            .ok_or_else(invalid_request)?;
                        stats.cached_bytes += slice.len() as u64;
                        stats.cached_fragments += 1;
                    }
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
            match load(layout, missing, pages.is_empty()).await? {
                PageRead::Range(range, bytes) => {
                    stats.loaded_ranges.push(range);
                    return Ok((vec![bytes], stats));
                }
                PageRead::Pages(loaded, ranges) => {
                    pages.extend(loaded);
                    stats.loaded_ranges = ranges;
                }
            }
        }
        let mut output = Vec::with_capacity(ranges.len());
        for range in ranges {
            if range.is_empty() {
                output.push(Bytes::new());
                continue;
            }
            let ids = layout.page_ids(range.clone()).map_err(Arc::new)?;
            if ids.end - ids.start == 1 {
                let slice = layout
                    .request_slice(ids.start, range.clone())
                    .map_err(Arc::new)?
                    .ok_or_else(invalid_request)?;
                let page = pages.get(&ids.start).ok_or_else(invalid_request)?;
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
                let page = pages.get(&id).ok_or_else(invalid_request)?;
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
        file: &K,
        layout: PageLayout,
        file_size: u64,
        missing: Vec<u64>,
        reader: &R,
    ) -> Result<PageRead, Arc<io::Error>> {
        let mut pages = Vec::with_capacity(missing.len());
        let mut loaded = Vec::new();
        let loads = |requests: batch::BatchSender<_, _>| {
            missing.into_iter().map(move |id| {
                self.load_page((file.clone(), id), layout, file_size, requests.clone())
            })
        };
        batch::load(
            loads,
            |ranges, replies| {
                loaded.extend_from_slice(&ranges);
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
        Ok(PageRead::Pages(pages, loaded))
    }

    async fn load_page(
        &self,
        key: (K, u64),
        layout: PageLayout,
        file_size: u64,
        requests: batch::BatchSender<Range<u64>, Result<Bytes, Arc<io::Error>>>,
    ) -> Result<(u64, Bytes), Arc<io::Error>> {
        let range = layout.page_range(key.1).ok_or_else(invalid_request)?;
        let page = self
            .cache
            .try_get_with(&key, async {
                let bytes = requests
                    .request(range.clone())
                    .await
                    .ok_or_else(|| io::Error::other("Page read batch cancelled"))?
                    .map_err(|error: Arc<io::Error>| io::Error::new(error.kind(), error))?;
                check_response_length(&range, &bytes)?;
                // Detach readers' shared backing buffers from cache accounting.
                Ok(self.create_cached_page(file_size, Bytes::copy_from_slice(&bytes)))
            })
            .await?;
        check_file_size(&page, file_size)?;
        Ok((key.1, page.bytes.clone()))
    }

    fn create_cached_page(&self, file_size: u64, bytes: Bytes) -> Arc<CachedPage> {
        (self.observer.events)(PageEvent::Loaded {
            bytes: bytes.len() as u64,
        });
        Arc::new(CachedPage { file_size, bytes })
    }
}

enum PageRead {
    /// The complete result of a single uncached range read.
    Range(Range<u64>, Bytes),
    /// Pages to combine with cache hits and ranges loaded by this request.
    Pages(Vec<(u64, Bytes)>, Vec<Range<u64>>),
}

/// Reads a batch without registering cache initializers or retaining the results.
async fn read_missing<R: RangeReader + ?Sized>(
    layout: PageLayout,
    missing: Vec<u64>,
    reader: &R,
) -> Result<PageRead, Arc<io::Error>> {
    let spans = missing
        .iter()
        .map(|id| layout.page_range(*id).ok_or_else(invalid_request))
        .collect::<Result<Vec<_>, _>>()?;
    let buffers = reader.read_vec(&spans).await?;
    if buffers.len() != spans.len() {
        return Err(invalid_request());
    }
    for (span, buffer) in spans.iter().zip(&buffers) {
        check_response_length(span, buffer)?;
    }
    Ok(PageRead::Pages(
        missing.into_iter().zip(buffers).collect(),
        spans,
    ))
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

fn check_response_length(range: &Range<u64>, bytes: &Bytes) -> io::Result<()> {
    if bytes.len() as u64 != range.end - range.start {
        return Err(io::Error::new(
            io::ErrorKind::UnexpectedEof,
            "Invalid page response length",
        ));
    }
    Ok(())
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
    if let [range] = ranges {
        return range.end.saturating_sub(range.start);
    }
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
