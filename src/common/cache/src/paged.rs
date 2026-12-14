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

use std::borrow::Cow;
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
        self.fetch_inner(&file, file_size, ranges, |layout, missing| {
            self.load_missing(&file, layout, file_size, missing, reader)
        })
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
        let file_key = &file;
        self.fetch_inner(
            file_key,
            file_size,
            ranges,
            move |layout, missing| async move {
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
                let spans = missing
                    .iter()
                    .map(|id| layout.page_range(*id).ok_or_else(invalid_request))
                    .collect::<Result<Vec<_>, _>>()?;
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
                Ok((missing.into_iter().zip(buffers).collect(), bytes))
            },
        )
        .await
    }

    async fn fetch_inner<F: Future<Output = Result<(Vec<(u64, Bytes)>, u64), Arc<io::Error>>>>(
        &self,
        file: &K,
        file_size: u64,
        ranges: &[Range<u64>],
        load: impl FnOnce(PageLayout, Vec<u64>) -> F,
    ) -> Result<(Vec<Bytes>, PageFetchStats), Arc<io::Error>> {
        if ranges.iter().any(|r| r.start > r.end || r.end > file_size) {
            return Err(invalid_request());
        }
        let page_size = NonZeroU64::new(self.page_size).ok_or_else(invalid_request)?;
        let layout = PageLayout::new(page_size, file_size);
        let mut stats = PageFetchStats::default();
        let mut pages = Vec::new();
        let mut covered_end = 0;
        let mut page_end = 0;
        let mut requested_fragments = 0;
        for range in ranges_by_start(ranges).iter() {
            stats.requested_bytes = stats
                .requested_bytes
                .checked_add(range.end - range.start)
                .ok_or_else(invalid_request)?;
            stats.unique_requested_bytes += range.end.saturating_sub(range.start.max(covered_end));
            covered_end = covered_end.max(range.end);
            let ids = layout.page_ids(range.clone()).map_err(Arc::new)?;
            // Each intersection contains at least one byte of the checked request length.
            requested_fragments += ids.end - ids.start;
            if !ids.is_empty() {
                pages.extend((ids.start.max(page_end)..ids.end).map(|id| (id, None)));
                page_end = page_end.max(ids.end);
            }
        }
        let mut missing = Vec::new();
        for (id, entry) in &mut pages {
            let range = layout.page_range(*id).ok_or_else(invalid_request)?;
            stats.aligned_bytes += range.end - range.start;
            if let Some(page) = self.cache.get(&(file.clone(), *id)).await {
                check_file_size(&page, file_size)?;
                *entry = Some(page.bytes.clone());
            } else {
                missing.push(*id);
            }
        }
        stats.cache_hit = pages.len() - missing.len();
        stats.cache_miss = missing.len();
        if missing.is_empty() {
            // Every requested byte and page intersection was resident, including overlaps.
            stats.cached_bytes = stats.requested_bytes;
            stats.cached_fragments =
                usize::try_from(requested_fragments).map_err(|_| invalid_request())?;
        } else if stats.cache_hit != 0 {
            for range in ranges {
                let ids = layout.page_ids(range.clone()).map_err(Arc::new)?;
                for (id, entry) in pages_in_range(&pages, ids)? {
                    if entry.is_some() {
                        let slice = layout
                            .request_slice(*id, range.clone())
                            .map_err(Arc::new)?
                            .ok_or_else(invalid_request)?;
                        stats.cached_bytes += slice.len() as u64;
                        stats.cached_fragments += 1;
                    }
                }
            }
        }
        (self.observer.events)(PageEvent::Lookup {
            hits: stats.cache_hit,
            misses: stats.cache_miss,
        });
        if !missing.is_empty() {
            let (loaded, bytes) = load(layout, missing).await?;
            for (id, loaded) in loaded {
                let index = pages
                    .binary_search_by_key(&id, |&(id, _)| id)
                    .map_err(|_| invalid_request())?;
                pages[index].1 = Some(loaded);
            }
            stats.loaded_bytes = bytes;
        }
        let mut output = Vec::with_capacity(ranges.len());
        for range in ranges {
            if range.is_empty() {
                output.push(Bytes::new());
                continue;
            }
            let ids = layout.page_ids(range.clone()).map_err(Arc::new)?;
            let intersecting = pages_in_range(&pages, ids)?;
            if let [(id, Some(page))] = intersecting {
                let slice = layout
                    .request_slice(*id, range.clone())
                    .map_err(Arc::new)?
                    .ok_or_else(invalid_request)?;
                if slice.end > page.len() {
                    return Err(invalid_request());
                }
                output.push(page.slice(slice));
                continue;
            }
            let len = usize::try_from(range.end - range.start).map_err(|_| invalid_request())?;
            let mut assembled = BytesMut::with_capacity(len);
            for (id, entry) in intersecting {
                let slice = layout
                    .request_slice(*id, range.clone())
                    .map_err(Arc::new)?
                    .ok_or_else(invalid_request)?;
                let page = entry.as_ref().ok_or_else(invalid_request)?;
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
    ) -> Result<(Vec<(u64, Bytes)>, u64), Arc<io::Error>> {
        let mut pages = Vec::with_capacity(missing.len());
        let mut loaded_bytes = 0;
        let loads = |requests: batch::BatchSender<_, _>| {
            missing.into_iter().map(move |id| {
                self.load_page((file.clone(), id), layout, file_size, requests.clone())
            })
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
                if bytes.len() as u64 != range.end - range.start {
                    return Err(io::Error::new(
                        io::ErrorKind::UnexpectedEof,
                        "Invalid page response length",
                    ));
                }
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

/// Every page in an original request is present contiguously in the sorted table,
/// even when holes separate disjoint requests.
fn pages_in_range(
    pages: &[(u64, Option<Bytes>)],
    ids: Range<u64>,
) -> Result<&[(u64, Option<Bytes>)], Arc<io::Error>> {
    if ids.is_empty() {
        return Ok(&[]);
    }
    let start = pages
        .binary_search_by_key(&ids.start, |&(id, _)| id)
        .map_err(|_| invalid_request())?;
    let count = usize::try_from(ids.end - ids.start).map_err(|_| invalid_request())?;
    let end = start.checked_add(count).ok_or_else(invalid_request)?;
    pages.get(start..end).ok_or_else(invalid_request)
}

fn ranges_by_start(ranges: &[Range<u64>]) -> Cow<'_, [Range<u64>]> {
    if ranges.is_sorted_by_key(|range| range.start) {
        Cow::Borrowed(ranges)
    } else {
        let mut sorted = ranges.to_vec();
        sorted.sort_unstable_by_key(|range| range.start);
        Cow::Owned(sorted)
    }
}

/// Counts the union of request ranges already validated by fetch.
pub fn unique_requested_bytes(ranges: &[Range<u64>]) -> u64 {
    let mut end = 0;
    let mut bytes = 0;
    for range in ranges_by_start(ranges).iter() {
        bytes += range.end.saturating_sub(range.start.max(end));
        end = end.max(range.end);
    }
    bytes
}
