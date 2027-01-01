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

//! Push decoder stream implementation for SST parquet files.

use std::io;
use std::ops::Range;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Instant;

use async_trait::async_trait;
use common_base::range_read::{Metadata, RangeReader};
use tokio::sync::OnceCell;

use bytes::Bytes;
use common_recordbatch::{QueryMemoryReservation, QueryMemoryTracker};
use datatypes::arrow::record_batch::RecordBatch;
use futures::future::{BoxFuture, Shared};
use futures::stream::BoxStream;
use futures::{FutureExt, StreamExt};
use object_store::ObjectStore;
use parquet::DecodeResult;
use parquet::arrow::ProjectionMask;
use parquet::arrow::arrow_reader::{ArrowReaderMetadata, RowSelection};
use parquet::arrow::push_decoder::ParquetPushDecoderBuilder;
use parquet::file::metadata::ColumnChunkMetaData;
use snafu::{IntoError, OptionExt, ResultExt, ensure};

use crate::cache::CacheStrategy;
use crate::cache::file_cache::{FileType, IndexKey};
#[cfg(feature = "enterprise")]
use crate::cache::remote_cache::{RemoteReadTarget, read_data_ranges};
use crate::error::{
    Error, LoadParquetPageSnafu, OpenDalSnafu, ReadParquetSnafu, Result, UnexpectedSnafu,
};
use crate::metrics::{READ_AHEAD_BYTES, READ_STAGE_ELAPSED, READ_STAGE_FETCH_PAGES};
use crate::sst::byte_range;
#[cfg(feature = "enterprise")]
use crate::sst::file::FileHandle;
use crate::sst::file::RegionFileId;
use crate::sst::parquet::dictionary_count;
#[cfg(feature = "enterprise")]
use crate::sst::parquet::row_group::compute_total_range_size_with_gap;
use crate::sst::parquet::row_group::{ParquetFetchMetrics, compute_total_range_size};

/// Shares one best-effort refill across all row groups and read-ahead fetches of a file scan.
#[cfg(feature = "enterprise")]
pub(crate) struct ParquetRefill {
    pin: FileHandle,
    queued: std::sync::atomic::AtomicBool,
}

#[cfg(feature = "enterprise")]
impl ParquetRefill {
    pub(crate) fn new(pin: FileHandle) -> Self {
        Self {
            pin,
            queued: false.into(),
        }
    }

    fn queue_once(&self, fetcher: &SstParquetRangeFetcher, key: IndexKey) {
        let Some(cache) = fetcher.cache_strategy.write_cache() else {
            return;
        };
        if self.queued.swap(true, Ordering::Relaxed) {
            return;
        }
        cache.file_cache().queue_download(
            key,
            fetcher.file_path.clone(),
            fetcher.object_store.clone(),
            self.pin.meta_ref().file_size,
            Some(self.pin.clone()),
        );
    }
}

/// Fetches parquet byte ranges through Greptime's cache hierarchy.
///
/// The push decoder decides which ranges are required for decoding, while this
/// fetcher keeps cache lookup, local write-cache reads, and remote I/O explicit
/// in Greptime code.
pub struct SstParquetRangeFetcher {
    /// Region file ID for cache key.
    region_file_id: RegionFileId,
    /// Path to the parquet file in object storage.
    file_path: String,
    /// Object store for reading data.
    object_store: ObjectStore,
    /// Cache strategy for reading pages.
    cache_strategy: CacheStrategy,
    /// Immutable SST size, resolved once when no manifest hint is available.
    file_size: OnceCell<u64>,
    file_size_hint: u64,
    /// Optional metrics for tracking fetch operations.
    fetch_metrics: Option<ParquetFetchMetrics>,
    /// Shared quota for decoding this fetcher's row group.
    memory_tracker: Option<QueryMemoryTracker>,
    /// Bytes of the decoder's first fetch, read ahead of it.
    prefetched: Option<FirstFetch>,
    /// Object this file occupies in the shared cache, when reads may use it.
    #[cfg(feature = "enterprise")]
    remote: Option<RemoteReadTarget>,
    #[cfg(feature = "enterprise")]
    local_refill: Option<Arc<ParquetRefill>>,
}

impl SstParquetRangeFetcher {
    /// Creates a new [SstParquetRangeFetcher].
    pub fn new(
        region_file_id: RegionFileId,
        file_path: String,
        object_store: ObjectStore,
        cache_strategy: CacheStrategy,
        fetch_metrics: Option<ParquetFetchMetrics>,
    ) -> Self {
        Self {
            region_file_id,
            file_path,
            object_store,
            cache_strategy,
            file_size: OnceCell::new(),
            file_size_hint: 0,
            fetch_metrics,
            memory_tracker: None,
            prefetched: None,
            #[cfg(feature = "enterprise")]
            remote: None,
            #[cfg(feature = "enterprise")]
            local_refill: None,
        }
    }

    /// Reads data ranges from the shared cache before the object store.
    #[cfg(feature = "enterprise")]
    pub(crate) fn with_remote_read(
        mut self,
        remote: Option<RemoteReadTarget>,
        local_refill: Option<Arc<ParquetRefill>>,
    ) -> Self {
        self.remote = remote;
        self.local_refill = local_refill;
        self
    }

    /// Serves the decoder's first fetch from `prefetched` when it covers the same ranges.
    pub(crate) fn with_prefetched(mut self, prefetched: Option<FirstFetch>) -> Self {
        self.prefetched = prefetched;
        self
    }

    /// Sets the shared quota for this decoder's projected row group.
    pub(crate) fn with_memory_tracker(mut self, tracker: Option<QueryMemoryTracker>) -> Self {
        self.memory_tracker = tracker;
        self
    }

    /// Supplies the immutable SST size from its manifest entry.
    pub(crate) fn with_file_size(mut self, size: u64) -> Self {
        self.file_size_hint = size;
        self
    }

    async fn resolve_file_size(&self, ranges: &[Range<u64>]) -> Result<u64> {
        self.file_size
            .get_or_try_init(|| async {
                if self.file_size_hint != 0 {
                    return Ok(self.file_size_hint);
                }
                if let Some(cache) = self.cache_strategy.sst_page_cache()
                    && let Some(size) = cache
                        .known_parquet_file_size(self.region_file_id, ranges)
                        .await
                {
                    return Ok(size);
                }
                if let Some(cache) = self.cache_strategy.write_cache() {
                    let key = IndexKey::new(
                        self.region_file_id.region_id(),
                        self.region_file_id.file_id(),
                        FileType::Parquet,
                    );
                    if let Some(value) = cache.file_cache().get(key).await {
                        return Ok(value.file_size);
                    }
                }
                Ok(self
                    .object_store
                    .stat(&self.file_path)
                    .await
                    .context(OpenDalSnafu)?
                    .content_length())
            })
            .await
            .copied()
    }

    /// Leave the original read-ahead or the already fetched chunk for Arrow on a miss.
    pub(crate) async fn dictionary_counts(
        mut self,
        column: &ColumnChunkMetaData,
        rows: i64,
        first: &mut Option<FirstFetch>,
    ) -> Result<Option<store_api::region_engine::DictionaryCounts>> {
        let Some(range) = dictionary_count::chunk_range(column, rows) else {
            return Ok(None);
        };
        let size = usize::try_from(column.uncompressed_size())
            .ok()
            .context(UnexpectedSnafu {
                reason: "Invalid dictionary column size",
            })?;
        let reservation = self
            .memory_tracker
            .as_ref()
            .map(|tracker| tracker.reserve(size))
            .transpose()
            .context(crate::error::RecordBatchSnafu)?;
        self.prefetched = first.take();
        let bytes = self
            .fetch_ranges(std::slice::from_ref(&range))
            .await?
            .pop()
            .context(UnexpectedSnafu {
                reason: "Missing dictionary column bytes",
            })?;
        let counts = dictionary_count::count(column, bytes.clone(), rows as usize).context(
            ReadParquetSnafu {
                path: &self.file_path,
            },
        )?;
        if counts.is_none() {
            *first = Some(FirstFetch::Chunk {
                range,
                bytes,
                reservation,
            });
        }
        Ok(counts)
    }

    fn reserve_chunk(&self, range: &Range<u64>) -> Option<Arc<QueryMemoryReservation>> {
        #[cfg(feature = "enterprise")]
        if self.remote.is_some() {
            return None;
        }
        let page_size = self
            .cache_strategy
            .sst_page_cache()
            .map(|cache| cache.page_size());
        let charge = PrefetchedRanges::charge_of(std::slice::from_ref(range), page_size);
        let tracker = self.memory_tracker.as_ref()?;
        tracker
            .try_reserve_optional(usize::try_from(charge).ok()?)
            .map(Arc::new)
    }

    /// Consume the first prefetched read only if it covers exactly these ranges.
    async fn fetch_ranges(&mut self, ranges: &[Range<u64>]) -> Result<Vec<Bytes>> {
        match self.prefetched.take() {
            Some(FirstFetch::Capture(slot, ahead)) => {
                let mut reservation = None;
                let bytes = match ahead {
                    Some(read) => {
                        let held = read.held.reservation.clone();
                        let bytes = read.bytes_of(ranges, self.fetch_metrics.as_ref()).await;
                        if bytes.is_some() {
                            reservation = held;
                        }
                        bytes
                    }
                    None => None,
                };
                let bytes = match bytes {
                    Some(bytes) => bytes,
                    None => self.fetch_bytes_with_cache(ranges).await?,
                };
                // Only retain a single contiguous column chunk. Page selections
                // and multiple prefilter columns can still use the normal path.
                if let ([range], [chunk]) = (ranges, bytes.as_slice())
                    && !range.is_empty()
                    && range.end - range.start == chunk.len() as u64
                    && let Some(reservation) = reservation.or_else(|| self.reserve_chunk(range))
                {
                    let _ = slot.set(PrefilterChunk {
                        range: range.clone(),
                        bytes: chunk.clone(),
                        reservation: Some(reservation),
                    });
                }
                return Ok(bytes);
            }
            Some(FirstFetch::Reuse(chunk)) => {
                let mut missing = Vec::new();
                let mut output = Vec::with_capacity(ranges.len());
                for range in ranges {
                    if chunk.range.start <= range.start
                        && range.start <= range.end
                        && range.end <= chunk.range.end
                    {
                        let start = (range.start - chunk.range.start) as usize;
                        let end = (range.end - chunk.range.start) as usize;
                        output.push(Some(chunk.bytes.slice(start..end)));
                    } else {
                        missing.push(range.clone());
                        output.push(None);
                    }
                }
                if !missing.is_empty() {
                    let mut fetched = self.fetch_bytes_with_cache(&missing).await?.into_iter();
                    for item in &mut output {
                        if item.is_none() {
                            *item = fetched.next();
                        }
                    }
                }
                return output
                    .into_iter()
                    .collect::<Option<Vec<_>>>()
                    .context(UnexpectedSnafu {
                        reason: "Missing projected column bytes",
                    });
            }
            Some(FirstFetch::Ahead(read)) => {
                if let Some(bytes) = read.bytes_of(ranges, self.fetch_metrics.as_ref()).await {
                    return Ok(bytes);
                }
            }
            Some(FirstFetch::Chunk { range, bytes, .. })
                if ranges == std::slice::from_ref(&range) =>
            {
                return Ok(vec![bytes]);
            }
            _ => {}
        }
        self.fetch_bytes_with_cache(ranges).await
    }

    /// Fetches decoder ranges through fixed-size pages and the existing local/remote hierarchy.
    async fn fetch_bytes_with_cache(&self, ranges: &[Range<u64>]) -> Result<Vec<Bytes>> {
        let start = self.fetch_metrics.as_ref().map(|_| Instant::now());
        let _timer = READ_STAGE_FETCH_PAGES.start_timer();
        ensure!(
            ranges.iter().all(|r| r.start <= r.end),
            UnexpectedSnafu {
                reason: "Reversed Parquet byte range"
            }
        );
        if ranges.iter().all(Range::is_empty) {
            return Ok(vec![Bytes::new(); ranges.len()]);
        }
        let reader = ParquetRangeReader {
            fetcher: self,
            local: self.fetch_metrics.as_ref().map(|_| Mutex::default()),
            remote: self.fetch_metrics.as_ref().map(|_| Mutex::default()),
        };
        let output = if let Some(cache) = self.cache_strategy.sst_page_cache() {
            let size = self.resolve_file_size(ranges).await?;
            let (output, stats) = cache
                .fetch_parquet(self.region_file_id, size, ranges, &reader)
                .await
                .map_err(|error| {
                    if let Some(source) = crate::cache::find_shared_page_source::<Error>(&error) {
                        LoadParquetPageSnafu.into_error(source)
                    } else {
                        ReadParquetSnafu {
                            path: &self.file_path,
                        }
                        .into_error(parquet::errors::ParquetError::External(Box::new(error)))
                    }
                })?;
            if let Some(metrics) = &self.fetch_metrics {
                let mut data = metrics.data.lock().unwrap();
                data.page_cache_hit += usize::from(stats.cached_bytes > 0);
                data.pages_to_fetch_mem += stats.cached_fragments;
                data.page_size_to_fetch_mem += stats.cached_bytes;
            }
            output
        } else {
            reader.read_ranges(ranges).await?
        };
        if let (Some(metrics), Some(local), Some(remote), Some(start)) =
            (&self.fetch_metrics, &reader.local, &reader.remote, start)
        {
            let mut data = metrics.data.lock().unwrap();
            let local = local.lock().unwrap();
            let remote = remote.lock().unwrap();
            data.write_cache_hit += usize::from(local.ranges != 0);
            data.cache_miss += usize::from(remote.ranges != 0);
            data.pages_to_fetch_write_cache += local.ranges;
            data.page_size_to_fetch_write_cache += local.bytes;
            data.write_cache_fetch_elapsed += local.elapsed();
            data.pages_to_fetch_store += remote.ranges;
            data.page_size_to_fetch_store += remote.bytes;
            data.store_fetch_elapsed += remote.elapsed();
            data.page_size_needed += output.iter().map(|b| b.len() as u64).sum::<u64>();
            data.total_fetch_elapsed += start.elapsed();
        }
        Ok(output)
    }
}

/// Immutable bytes of the same SST and row group, independent of mask generation.
pub(crate) struct PrefilterChunk {
    range: Range<u64>,
    bytes: Bytes,
    reservation: Option<Arc<QueryMemoryReservation>>,
}

/// Bytes available to the decoder before its first storage request.
pub(crate) enum FirstFetch {
    /// The consumer accounts for the read when it takes the bytes.
    Ahead(PrefetchedRanges),
    Capture(Arc<OnceLock<PrefilterChunk>>, Option<PrefetchedRanges>),
    Reuse(PrefilterChunk),
    /// A dictionary probe already accounted for this chunk, including any read-ahead.
    Chunk {
        range: Range<u64>,
        bytes: Bytes,
        // The probe and the fallback decoder have the same single-column projection.
        reservation: Option<QueryMemoryReservation>,
    },
}

/// Bytes of a row group's first fetch, read ahead of its decoder. The read runs once;
/// clones share it, and it is cancelled when every clone is dropped.
#[derive(Clone)]
pub(crate) struct PrefetchedRanges {
    ranges: Arc<[Range<u64>]>,
    bytes: Shared<BoxFuture<'static, Option<Arc<Vec<Bytes>>>>>,
    /// Metrics of the read, added to the metrics of the reader that uses the bytes.
    fetch_metrics: ParquetFetchMetrics,
    /// A decoder retaining the bytes shares the memory charge but not the window slot.
    held: Arc<Held>,
}

struct Held {
    /// Memory the bytes can keep alive, charged to the reservation and the window.
    charge: u64,
    reservation: Option<Arc<QueryMemoryReservation>>,
    /// Bytes held by the read-ahead window the read belongs to.
    window: OnceLock<Arc<AtomicU64>>,
}

impl Drop for Held {
    fn drop(&mut self) {
        if let Some(window) = self.window.get() {
            window.fetch_sub(self.charge, Ordering::Relaxed);
        }
    }
}

impl PrefetchedRanges {
    /// Prepares a read of `ranges` through `fetcher`. Nothing is read until a clone is polled.
    pub(crate) fn new(
        mut fetcher: SstParquetRangeFetcher,
        ranges: Vec<Range<u64>>,
        charge: u64,
        reservation: Option<QueryMemoryReservation>,
    ) -> Self {
        let fetch_metrics = ParquetFetchMetrics::default();
        fetcher.fetch_metrics = Some(fetch_metrics.clone());
        let ranges: Arc<[Range<u64>]> = ranges.into();
        let to_fetch = ranges.clone();
        let bytes = async move {
            // The decoder fetches the ranges itself if this read fails, and reports the error.
            match fetcher.fetch_bytes_with_cache(&to_fetch).await {
                Ok(bytes) => {
                    READ_AHEAD_BYTES
                        .with_label_values(&["read"])
                        .inc_by(Self::len_of(&to_fetch));
                    Some(Arc::new(bytes))
                }
                Err(e) => {
                    common_telemetry::debug!("Failed to read a row group ahead: {e:?}");
                    None
                }
            }
        }
        .boxed()
        .shared();
        let held = Arc::new(Held {
            charge,
            reservation: reservation.map(Arc::new),
            window: OnceLock::new(),
        });
        Self {
            ranges,
            bytes,
            fetch_metrics,
            held,
        }
    }

    /// Total length of `ranges`.
    pub(crate) fn len_of(ranges: &[Range<u64>]) -> u64 {
        ranges.iter().map(|range| range.end - range.start).sum()
    }

    /// Memory the fetched bytes of `ranges` can keep alive. A page cache with
    /// `page_size` returns a range within one page as a slice of the page and copies
    /// a range across pages into its own buffer. Without one, the bytes are slices of
    /// the buffers a storage read fills.
    pub(crate) fn charge_of(ranges: &[Range<u64>], page_size: Option<u64>) -> u64 {
        let Some(page_size) = page_size else {
            return compute_total_range_size(ranges).0;
        };
        let mut copied = 0;
        let mut pages = Vec::new();
        for range in ranges.iter().filter(|range| !range.is_empty()) {
            let page = range.start / page_size;
            if (range.end - 1) / page_size == page {
                pages.push(page);
            } else {
                copied += range.end - range.start;
            }
        }
        pages.sort_unstable();
        pages.dedup();
        copied + pages.len() as u64 * page_size
    }

    /// Total length of the ranges.
    pub(crate) fn len(&self) -> u64 {
        Self::len_of(&self.ranges)
    }

    /// Charges the bytes to a read-ahead window until every clone is dropped.
    pub(crate) fn charge_to(&self, window: &Arc<AtomicU64>) {
        if self.held.window.set(window.clone()).is_ok() {
            window.fetch_add(self.held.charge, Ordering::Relaxed);
        }
    }

    /// Returns true if the read has finished.
    pub(crate) fn is_ready(&self) -> bool {
        self.bytes.peek().is_some()
    }

    /// Drives the read to completion.
    pub(crate) async fn load(self) {
        self.bytes.await;
    }

    /// Returns the bytes of `ranges`, waiting for the read, or `None` if the read
    /// failed or covers other ranges. Adds the metrics of the read to `fetch_metrics`
    /// when it returns the bytes.
    async fn bytes_of(
        self,
        ranges: &[Range<u64>],
        fetch_metrics: Option<&ParquetFetchMetrics>,
    ) -> Option<Vec<Bytes>> {
        if *self.ranges != *ranges {
            return None;
        }
        let len = self.len();
        let bytes = self.bytes.await?.as_ref().clone();
        READ_AHEAD_BYTES.with_label_values(&["used"]).inc_by(len);
        if let Some(fetch_metrics) = fetch_metrics {
            fetch_metrics.merge_from(&self.fetch_metrics);
        }
        Some(bytes)
    }
}

/// Returns the byte ranges a decoder of `row_group_idx` requests first: the
/// projected column chunks, or only their selected pages under a row selection
/// when the file has an offset index. `None` if the decoder needs no data.
pub(crate) fn first_fetch_ranges(
    arrow_metadata: ArrowReaderMetadata,
    row_group_idx: usize,
    row_selection: Option<RowSelection>,
    projection: ProjectionMask,
) -> Option<Vec<Range<u64>>> {
    let mut builder = ParquetPushDecoderBuilder::new_with_metadata(arrow_metadata)
        .with_row_groups(vec![row_group_idx])
        .with_projection(projection);
    if let Some(selection) = row_selection {
        builder = builder.with_row_selection(selection);
    }
    match builder.build().ok()?.try_decode().ok()? {
        DecodeResult::NeedsData(ranges) => Some(ranges),
        DecodeResult::Data(_) | DecodeResult::Finished => None,
    }
}

/// Aggregates one fetch's physical reads without turning request hit counters
/// into per-I/O counters. Elapsed time spans concurrent reads rather than summing them.
#[derive(Default)]
struct StorageReadMetrics {
    ranges: usize,
    bytes: u64,
    interval: Option<(Instant, Instant)>,
}

impl StorageReadMetrics {
    fn record(&mut self, ranges: usize, bytes: u64, start: Instant) {
        self.ranges += ranges;
        self.bytes += bytes;
        let end = Instant::now();
        self.interval = Some(match self.interval {
            Some((first, last)) => (first.min(start), last.max(end)),
            None => (start, end),
        });
    }

    fn elapsed(&self) -> std::time::Duration {
        self.interval
            .map(|(start, end)| end - start)
            .unwrap_or_default()
    }
}

/// Reads one immutable SST through the local write cache or object store.
/// Both cached and uncached reads use the existing range merging.
struct ParquetRangeReader<'a> {
    fetcher: &'a SstParquetRangeFetcher,
    local: Option<Mutex<StorageReadMetrics>>,
    remote: Option<Mutex<StorageReadMetrics>>,
}

impl ParquetRangeReader<'_> {
    async fn read_ranges(&self, ranges: &[Range<u64>]) -> Result<Vec<Bytes>> {
        let fetcher = self.fetcher;
        let key = IndexKey::new(
            fetcher.region_file_id.region_id(),
            fetcher.region_file_id.file_id(),
            FileType::Parquet,
        );
        let bytes = if fetcher.fetch_metrics.is_none() {
            0
        } else {
            compute_total_range_size(ranges).1
        };
        let start = self.local.as_ref().map(|_| Instant::now());
        if let Some(cache) = fetcher.cache_strategy.write_cache()
            && let Some(data) = cache.file_cache().read_ranges(key, ranges).await
        {
            if let (Some(metrics), Some(start)) = (&self.local, start) {
                metrics.lock().unwrap().record(ranges.len(), bytes, start);
            }
            return Ok(data);
        }

        #[cfg(feature = "enterprise")]
        if let Some(target) = fetcher.remote.as_ref() {
            let mut shared = read_data_ranges(&target.cache, &target.object, ranges).await;
            let missing = ranges
                .iter()
                .enumerate()
                .filter(|(index, _)| shared[*index].is_none())
                .map(|(_, range)| range.clone())
                .collect::<Vec<_>>();
            if !missing.is_empty() {
                // Empty placeholders are not hits. On a partial hit, don't merge
                // misses across bytes the shared cache already served.
                let gap = if shared.iter().flatten().any(|bytes| !bytes.is_empty()) {
                    0
                } else {
                    if let Some(refill) = &fetcher.local_refill {
                        refill.queue_once(fetcher, key);
                    }
                    byte_range::MERGE_GAP
                };
                let _timer = READ_STAGE_ELAPSED
                    .with_label_values(&["cache_miss_read"])
                    .start_timer();
                let start = self.remote.as_ref().map(|_| Instant::now());
                let data =
                    byte_range::fetch(&fetcher.object_store, &fetcher.file_path, &missing, gap)
                        .await
                        .context(OpenDalSnafu)?;
                if let (Some(metrics), Some(start)) = (&self.remote, start) {
                    let merged = compute_total_range_size_with_gap(&missing, gap).1;
                    metrics.lock().unwrap().record(missing.len(), merged, start);
                }
                let mut fetched = data.into_iter();
                for slot in shared.iter_mut() {
                    if slot.is_none() {
                        *slot = fetched.next();
                    }
                }
            }
            return Ok(shared.into_iter().map(Option::unwrap_or_default).collect());
        }

        // No shared cache: keep the direct read, including its byte accounting
        // for the read ranges.
        let _timer = READ_STAGE_ELAPSED
            .with_label_values(&["cache_miss_read"])
            .start_timer();
        let start = self.remote.as_ref().map(|_| Instant::now());
        let data = byte_range::fetch(
            &fetcher.object_store,
            &fetcher.file_path,
            ranges,
            byte_range::MERGE_GAP,
        )
        .await
        .context(OpenDalSnafu)?;
        if let (Some(metrics), Some(start)) = (&self.remote, start) {
            metrics.lock().unwrap().record(ranges.len(), bytes, start);
        }
        Ok(data)
    }
}

#[async_trait]
impl RangeReader for ParquetRangeReader<'_> {
    async fn metadata(&self) -> io::Result<Metadata> {
        self.fetcher
            .resolve_file_size(&[])
            .await
            .map(|content_length| Metadata { content_length })
            .map_err(|error| io::Error::other(Arc::new(error)))
    }

    async fn read_vec(&self, ranges: &[Range<u64>]) -> io::Result<Vec<Bytes>> {
        self.read_ranges(ranges)
            .await
            .map_err(|error| io::Error::other(Arc::new(error)))
    }

    async fn read(&self, range: Range<u64>) -> io::Result<Bytes> {
        let mut data = self
            .read_ranges(std::slice::from_ref(&range))
            .await
            .map_err(|error| io::Error::other(Arc::new(error)))?;
        if data.len() != 1 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "Invalid Parquet read response count",
            ));
        }
        data.pop().ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "Missing Parquet read response",
            )
        })
    }
}

/// Builds a parquet record batch stream driven directly by [ParquetPushDecoderBuilder].
pub fn build_sst_parquet_record_batch_stream(
    arrow_metadata: ArrowReaderMetadata,
    row_group_idx: usize,
    row_selection: Option<RowSelection>,
    projection: ProjectionMask,
    mut fetcher: SstParquetRangeFetcher,
    file_path: String,
    batch_size: usize,
) -> Result<BoxStream<'static, Result<RecordBatch>>> {
    let uncompressed_bytes = if fetcher.memory_tracker.is_some() {
        let row_group = arrow_metadata.metadata().row_group(row_group_idx);
        row_group
            .columns()
            .iter()
            .enumerate()
            .filter(|(index, _)| projection.leaf_included(*index))
            .try_fold(0usize, |total, (_, column)| {
                usize::try_from(column.uncompressed_size())
                    .ok()
                    .and_then(|size| total.checked_add(size))
            })
            .context(UnexpectedSnafu {
                reason: "Invalid projected row-group uncompressed size",
            })?
    } else {
        0
    };
    let mut builder = ParquetPushDecoderBuilder::new_with_metadata(arrow_metadata)
        .with_row_groups(vec![row_group_idx])
        .with_projection(projection)
        .with_batch_size(batch_size);

    if let Some(selection) = row_selection {
        builder = builder.with_row_selection(selection);
    }

    let mut decoder = builder
        .build()
        .context(ReadParquetSnafu { path: &file_path })?;

    Ok(async_stream::try_stream! {
        // The decoder can keep slices until its stream is dropped. This optional
        // charge never replaces the full projection's required decode reservation.
        let _retained = match &mut fetcher.prefetched {
            Some(FirstFetch::Reuse(chunk)) => chunk.reservation.take(),
            _ => None,
        };
        let _reservation = match &mut fetcher.prefetched {
            Some(FirstFetch::Chunk { reservation, .. }) => reservation.take(),
            _ => fetcher.memory_tracker.as_ref()
                .map(|tracker| tracker.reserve(uncompressed_bytes))
                .transpose()
                .context(crate::error::RecordBatchSnafu)?,
        };
        loop {
            match decoder.try_decode().context(ReadParquetSnafu { path: &file_path })? {
                DecodeResult::NeedsData(ranges) => {
                    let data = fetcher.fetch_ranges(&ranges).await?;
                    decoder.push_ranges(ranges, data)
                        .context(ReadParquetSnafu { path: &file_path })?;
                }
                DecodeResult::Data(batch) => yield batch,
                DecodeResult::Finished => break,
            }
        }
    }
    .boxed())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_charge_of_covers_the_pages_the_bytes_pin() {
        // Ranges within page 0 share it; the range across pages 0 and 1 is a copy.
        assert_eq!(
            PrefetchedRanges::charge_of(&[0..1, 1..128, 10..20, 200..201, 5..5], Some(64)),
            64 + 127 + 64
        );
        // Without a page cache, a merged storage read pins its pooled buffers.
        assert_eq!(
            PrefetchedRanges::charge_of(&[0..10, 100..200], None),
            compute_total_range_size(&[0..10, 100..200]).0
        );
    }

    #[tokio::test]
    async fn dictionary_fallback_reuses_chunk_and_accounts_for_one_read() {
        use datatypes::arrow::array::StringArray;
        use object_store::services::Memory;
        use parquet::arrow::ArrowWriter;
        use parquet::arrow::arrow_reader::ArrowReaderOptions;

        let values = StringArray::from_iter_values((0..257).map(|i| i.to_string()));
        let batch = RecordBatch::try_from_iter_with_nullable([(
            "key",
            Arc::new(values) as datatypes::arrow::array::ArrayRef,
            true,
        )])
        .unwrap();
        let mut data = Vec::new();
        let mut writer = ArrowWriter::try_new(&mut data, batch.schema(), None).unwrap();
        writer.write(&batch).unwrap();
        let metadata = ArrowReaderMetadata::try_new(
            Arc::new(writer.close().unwrap()),
            ArrowReaderOptions::new(),
        )
        .unwrap();
        let column = metadata.metadata().row_group(0).column(0);
        let range = dictionary_count::chunk_range(column, 257).unwrap();
        let id = RegionFileId::new(
            store_api::storage::RegionId::new(1, 1),
            store_api::storage::FileId::random(),
        );
        let budget = (column.uncompressed_size() as usize).div_ceil(1024) * 1024;
        let tracker = QueryMemoryTracker::builder(budget).build();
        for ahead in [false, true] {
            let store = ObjectStore::new(Memory::default()).unwrap();
            let path = "dictionary.parquet";
            store.write(path, data.clone()).await.unwrap();
            let metrics = ParquetFetchMetrics::default();
            let fetcher = || {
                SstParquetRangeFetcher::new(
                    id,
                    path.into(),
                    store.clone(),
                    CacheStrategy::Disabled,
                    Some(metrics.clone()),
                )
                .with_memory_tracker(Some(tracker.clone()))
            };
            let mut first = ahead.then(|| {
                FirstFetch::Ahead(PrefetchedRanges::new(
                    fetcher(),
                    vec![range.clone()],
                    range.end - range.start,
                    None,
                ))
            });
            assert!(
                fetcher()
                    .dictionary_counts(column, 257, &mut first)
                    .await
                    .unwrap()
                    .is_none()
            );
            assert_eq!(tracker.current(), budget);
            // Any second storage request now fails, even without read-ahead.
            store.delete(path).await.unwrap();
            let mut stream = build_sst_parquet_record_batch_stream(
                metadata.clone(),
                0,
                None,
                ProjectionMask::all(),
                fetcher().with_prefetched(first),
                path.into(),
                1024,
            )
            .unwrap();
            assert_eq!(batch, stream.next().await.unwrap().unwrap());
            assert_eq!(tracker.current(), budget);
            assert!(stream.next().await.is_none());
            assert_eq!(tracker.current(), 0);
            let measured = metrics.data.lock().unwrap();
            assert_eq!(measured.pages_to_fetch_store, 1);
            assert_eq!(measured.page_size_needed, range.end - range.start);
        }
    }

    #[tokio::test]
    async fn test_decoder_memory_projection_lifetime_and_error() {
        use std::sync::Arc;

        use datatypes::arrow::array::{Int64Array, StringArray};
        use datatypes::arrow::datatypes::{DataType, Field, Schema};
        use object_store::services::Memory;
        use parquet::arrow::ArrowWriter;
        use parquet::arrow::arrow_reader::ArrowReaderOptions;
        use parquet::file::properties::WriterProperties;

        use crate::sst::parquet::metadata::MetadataLoader;
        use crate::sst::parquet::reader::MetadataCacheMetrics;

        let schema = Arc::new(Schema::new(vec![
            Field::new("value", DataType::Int64, false),
            Field::new("payload", DataType::Utf8, false),
        ]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int64Array::from_iter_values(0..8)),
                Arc::new(StringArray::from_iter_values(
                    (0..8).map(|i| format!("{i}:{}", "x".repeat(512))),
                )),
            ],
        )
        .unwrap();
        let mut bytes = Vec::new();
        let props = WriterProperties::builder()
            .set_max_row_group_row_count(Some(4))
            .build();
        let mut writer = ArrowWriter::try_new(&mut bytes, schema, Some(props)).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
        let store = ObjectStore::new(Memory::default()).unwrap();
        let file_size = bytes.len() as u64;
        store.write("memory.parquet", bytes).await.unwrap();
        let metadata = MetadataLoader::new(store.clone(), "memory.parquet", file_size)
            .load(&mut MetadataCacheMetrics::default())
            .await
            .unwrap();
        let sizes: Vec<_> = metadata
            .row_groups()
            .iter()
            .map(|rg| rg.column(0).uncompressed_size() as usize)
            .collect();
        let aligned = |bytes: usize| bytes.div_ceil(1024) * 1024;
        let limit = aligned(*sizes.iter().max().unwrap());
        assert!(metadata.row_group(0).total_byte_size() as usize > limit);
        let projection = ProjectionMask::leaves(metadata.file_metadata().schema_descr(), [0]);
        let metadata =
            ArrowReaderMetadata::try_new(Arc::new(metadata), ArrowReaderOptions::new()).unwrap();
        let tracker = QueryMemoryTracker::builder(limit).build();
        let cache = CacheStrategy::EnableAll(Arc::new(
            crate::cache::CacheManager::builder()
                .page_cache_size(1024 * 1024)
                .build(),
        ));
        let region_file_id = RegionFileId::new(
            store_api::storage::RegionId::new(1, 1),
            store_api::storage::FileId::random(),
        );
        let build = |row_group_idx, path: &str, selection| {
            let fetcher = SstParquetRangeFetcher::new(
                region_file_id,
                path.into(),
                store.clone(),
                if path == "memory.parquet" {
                    cache.clone()
                } else {
                    CacheStrategy::Disabled
                },
                None,
            )
            .with_memory_tracker(Some(tracker.clone()));
            build_sst_parquet_record_batch_stream(
                metadata.clone(),
                row_group_idx,
                selection,
                projection.clone(),
                fetcher,
                path.into(),
                1,
            )
            .unwrap()
        };
        // Construction (including an unpolled stream's drop) must not reserve memory.
        drop(build(0, "memory.parquet", None));
        assert_eq!(0, tracker.current());
        for (row_group_idx, size) in sizes.iter().enumerate() {
            let mut first = build(row_group_idx, "memory.parquet", None);
            assert_eq!(1, first.next().await.unwrap().unwrap().num_rows());
            assert_eq!(aligned(*size), tracker.current());
            let mut competing = build(row_group_idx, "memory.parquet", None);
            assert!(competing.next().await.unwrap().is_err());
            assert_eq!(aligned(*size), tracker.current());
            // Reserve before decoding, even when the selection would require no page reads.
            let mut skipped = build(
                row_group_idx,
                "memory.parquet",
                Some(RowSelection::from(vec![
                    parquet::arrow::arrow_reader::RowSelector::skip(4),
                ])),
            );
            assert!(skipped.next().await.unwrap().is_err());
            assert_eq!(aligned(*size), tracker.current());
            while first.next().await.transpose().unwrap().is_some() {}
            // Completed streams may remain alive without holding their quota.
            assert_eq!(0, tracker.current());
        }
        // The second read must acquire quota even when all pages are cached.
        store.delete("memory.parquet").await.unwrap();
        let mut cancelled = build(0, "memory.parquet", None);
        cancelled.next().await.unwrap().unwrap();
        drop(cancelled);
        assert_eq!(0, tracker.current());
        let mut failed = build(0, "missing.parquet", None);
        assert!(failed.next().await.unwrap().is_err());
        drop(failed);
        assert_eq!(0, tracker.current());
        let mut skipped = build(
            0,
            "memory.parquet",
            Some(RowSelection::from(vec![
                parquet::arrow::arrow_reader::RowSelector::skip(4),
            ])),
        );
        assert!(skipped.next().await.is_none());
        assert_eq!(0, tracker.current());
    }
    #[tokio::test]
    async fn large_local_file_size_is_lossless_and_missing_file_falls_back() {
        use crate::cache::{CacheManager, file_cache::IndexValue};
        use crate::test_util::TestEnv;
        use common_base::readable_size::ReadableSize;
        use common_test_util::temp_dir::create_temp_dir;
        use object_store::services::{Fs, Memory};
        use std::io::{Seek, SeekFrom, Write};
        use store_api::storage::{FileId, RegionId};

        let env = TestEnv::new().await;
        let dir = create_temp_dir("large-page-cache");
        let local = ObjectStore::new(Fs::default().root(dir.path().to_str().unwrap())).unwrap();
        let write_cache = env.create_write_cache(local, ReadableSize::gb(8)).await;
        let files = write_cache.file_cache();
        let id = RegionFileId::new(RegionId::new(1, 1), FileId::random());
        let key = IndexKey::new(id.region_id(), id.file_id(), FileType::Parquet);
        let path = dir.path().join(files.cache_file_path(key));
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        let mut file = std::fs::File::create(&path).unwrap();
        let size = 5_u64 * 1024 * 1024 * 1024;
        let offset = 4_u64 * 1024 * 1024 * 1024 + 17;
        // A sparse file reproduces the u32 overflow without writing 5 GiB.
        file.set_len(size).unwrap();
        file.seek(SeekFrom::Start(offset)).unwrap();
        file.write_all(b"page").unwrap();
        drop(file);
        files.put(key, IndexValue::new(size)).await;
        let remote = ObjectStore::new(Memory::default()).unwrap();
        let strategy = CacheStrategy::EnableAll(Arc::new(
            CacheManager::builder()
                .page_cache_size(1024 * 1024)
                .write_cache(Some(write_cache))
                .build(),
        ));
        let fetcher = SstParquetRangeFetcher::new(
            id,
            "remote.parquet".into(),
            remote.clone(),
            strategy.clone(),
            None,
        );
        let range = offset..offset + 4;
        let ranges = std::slice::from_ref(&range);
        assert_eq!(fetcher.resolve_file_size(ranges).await.unwrap(), size);
        assert_eq!(
            fetcher.fetch_bytes_with_cache(ranges).await.unwrap(),
            vec![Bytes::from_static(b"page")]
        );

        // Once the entry is evicted, a fresh fetcher gets the size from remote.
        files.remove(key).await;
        remote
            .write("remote.parquet", b"remote".as_slice())
            .await
            .unwrap();
        let fetcher =
            SstParquetRangeFetcher::new(id, "remote.parquet".into(), remote, strategy, None);
        assert_eq!(fetcher.resolve_file_size(&[]).await.unwrap(), 6);
        assert_eq!(
            fetcher.fetch_bytes_with_cache(&[0..3, 3..6]).await.unwrap(),
            vec![Bytes::from_static(b"rem"), Bytes::from_static(b"ote")]
        );
    }

    #[cfg(feature = "enterprise")]
    #[rstest::rstest]
    #[case::cached_prefix(0..8, vec![(8, Some(4))])]
    #[case::cached_middle(4..8, vec![(0, Some(4)), (8, Some(4))])]
    #[tokio::test]
    async fn test_shared_cache_partial_hit_reads_only_missing_ranges(
        #[case] cached: Range<u64>,
        #[case] expected: Vec<(u64, Option<u64>)>,
    ) {
        use object_store::layers::mock;
        use object_store::services::Memory;
        use store_api::storage::{FileId, RegionId};

        use crate::cache::remote_cache::{ObjectKind, RemoteObjectInfo};
        use crate::cache::test_util::InMemoryRemoteCache;

        /// Offset and size of one storage request.
        type RequestedRange = (u64, Option<u64>);

        /// Records the byte ranges the reader asks the store for.
        struct RangeRecorder {
            inner: mock::oio::Reader,
            ranges: Arc<Mutex<Vec<RequestedRange>>>,
        }

        impl mock::oio::Read for RangeRecorder {
            async fn open(
                &self,
                range: mock::BytesRange,
            ) -> object_store::Result<(mock::RpRead, Box<dyn mock::oio::ReadStreamDyn>)>
            {
                self.ranges
                    .lock()
                    .unwrap()
                    .push((range.offset(), range.size()));
                self.inner.open(range).await
            }

            async fn read(
                &self,
                range: mock::BytesRange,
            ) -> object_store::Result<(mock::RpRead, object_store::Buffer)> {
                self.ranges
                    .lock()
                    .unwrap()
                    .push((range.offset(), range.size()));
                self.inner.read(range).await
            }
        }

        let recorded = Arc::new(Mutex::new(Vec::new()));
        let layer = mock::MockLayerBuilder::default()
            .reader_factory(Arc::new({
                let recorded = recorded.clone();
                move |_, _, inner| {
                    Box::new(RangeRecorder {
                        inner,
                        ranges: recorded.clone(),
                    })
                }
            }))
            .build()
            .unwrap();
        let store = ObjectStore::new(Memory::default()).unwrap().layer(layer);
        let contents = b"abcdefghijkl";
        store
            .write("remote.parquet", contents.as_slice())
            .await
            .unwrap();
        let region_id = RegionId::new(1, 1);
        let id = RegionFileId::new(region_id, FileId::random());

        let cache = Arc::new(InMemoryRemoteCache::default());
        cache.limit_reads_to(cached);
        let object = RemoteObjectInfo {
            storage_name: None,
            path: "remote.parquet".to_string(),
            file_size: contents.len() as u64,
            physical_region_id: region_id,
            time_window_start: 0,
            logical_region_id: Some(region_id),
            object_kind: ObjectKind::Parquet,
        };
        // Distinguish the hit from the same bytes reread as part of a merged request.
        cache.insert(&object, Bytes::from_static(b"abcdEFGHijkl"));
        let metrics = ParquetFetchMetrics::default();
        let fetcher = SstParquetRangeFetcher::new(
            id,
            "remote.parquet".into(),
            store.clone(),
            CacheStrategy::Disabled,
            Some(metrics.clone()),
        )
        .with_remote_read(Some(RemoteReadTarget { cache, object }), None);

        assert_eq!(
            fetcher
                .fetch_bytes_with_cache(&[0..4, 4..8, 8..12])
                .await
                .unwrap(),
            vec![
                Bytes::from_static(b"abcd"),
                Bytes::from_static(b"EFGH"),
                Bytes::from_static(b"ijkl"),
            ]
        );
        let mut reads = recorded.lock().unwrap().clone();
        reads.sort_unstable();
        assert_eq!(reads, expected);
        {
            let data = metrics.data.lock().unwrap();
            assert_eq!(data.pages_to_fetch_store, expected.len());
            assert_eq!(data.page_size_to_fetch_store, expected.len() as u64 * 4);
        }

        // With the object gone, a request the cache can answer still succeeds.
        store.delete("remote.parquet").await.unwrap();
        assert_eq!(
            fetcher
                .fetch_bytes_with_cache(std::slice::from_ref(&(4..8)))
                .await
                .unwrap(),
            vec![Bytes::from_static(b"EFGH")]
        );
    }

    #[cfg(feature = "enterprise")]
    #[tokio::test]
    async fn test_partial_hit_leaves_local_refill_for_a_later_full_miss() {
        use common_base::readable_size::ReadableSize;
        use object_store::services::Memory;
        use store_api::storage::FileId;

        use crate::cache::CacheManager;
        use crate::cache::test_util::{InMemoryRemoteCache, test_remote_object};
        use crate::sst::file::FileMeta;
        use crate::test_util::{TestEnv, new_noop_file_purger};

        let env = TestEnv::new().await;
        let local = ObjectStore::new(Memory::default()).unwrap();
        let write_cache = env.create_write_cache(local, ReadableSize::mb(64)).await;
        let disk = write_cache.file_cache();
        let store = ObjectStore::new(Memory::default()).unwrap();
        let object = test_remote_object("remote.parquet", 8);
        let bytes = Bytes::from_static(b"abcdefgh");
        store.write(&object.path, bytes.clone()).await.unwrap();
        let cache = Arc::new(InMemoryRemoteCache::default());
        cache.insert(&object, bytes);
        cache.limit_reads_to(0..4);
        let pin = FileHandle::new(
            FileMeta {
                region_id: object.physical_region_id,
                file_id: FileId::random(),
                file_size: object.file_size,
                ..Default::default()
            },
            new_noop_file_purger(),
        );
        let id = pin.file_id();
        let key = IndexKey::new(id.region_id(), id.file_id(), FileType::Parquet);
        let refill = Arc::new(ParquetRefill::new(pin));
        let manager = CacheManager::builder()
            .write_cache(Some(write_cache))
            .remote_cache(Some(cache.clone()))
            .build();
        let fetcher = SstParquetRangeFetcher::new(
            id,
            object.path.clone(),
            store,
            CacheStrategy::EnableAll(Arc::new(manager)),
            None,
        )
        .with_remote_read(
            Some(RemoteReadTarget {
                cache: cache.clone(),
                object,
            }),
            Some(refill.clone()),
        );
        let ranges = [0..4, 4..8, 8..8];
        let expected = fetcher.fetch_bytes_with_cache(&ranges).await.unwrap();
        assert!(!refill.queued.load(Ordering::Relaxed));

        // The empty placeholder must not suppress a full miss in the next batch.
        cache.stop_answering();
        assert_eq!(
            fetcher.fetch_bytes_with_cache(&ranges).await.unwrap(),
            expected
        );
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            while !disk.contains_key(&key) {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn test_bulk_once_fetch_bypasses_page_cache_and_reads_write_cache() {
        use crate::cache::{CacheManager, file_cache::IndexValue};
        use crate::test_util::TestEnv;
        use common_base::readable_size::ReadableSize;
        use common_test_util::temp_dir::create_temp_dir;
        use object_store::services::{Fs, Memory};
        use std::time::Duration;
        use store_api::storage::{FileId, RegionId, ScanReadPolicy};

        let env = TestEnv::new().await;
        let dir = create_temp_dir("bulk-once-fetch");
        let local = ObjectStore::new(Fs::default().root(dir.path().to_str().unwrap())).unwrap();
        let write_cache = env.create_write_cache(local, ReadableSize::mb(64)).await;
        let files = write_cache.file_cache();
        let remote = ObjectStore::new(Memory::default()).unwrap();
        remote
            .write("remote.parquet", b"remote".as_slice())
            .await
            .unwrap();
        let enable_all = CacheStrategy::EnableAll(Arc::new(
            CacheManager::builder()
                .page_cache_size(1024 * 1024)
                .write_cache(Some(write_cache))
                .build(),
        ));
        let bulk = enable_all
            .clone()
            .with_read_policy(ScanReadPolicy::BulkOnce);
        let pages = enable_all.sst_page_cache().unwrap();
        let fetch = |id, path: &str, strategy: &CacheStrategy| {
            SstParquetRangeFetcher::new(id, path.into(), remote.clone(), strategy.clone(), None)
        };
        let ranges = [0..3, 3..6];
        let new_id = || RegionFileId::new(RegionId::new(1, 1), FileId::random());

        let hot = new_id();
        let remote_bytes = vec![Bytes::from_static(b"rem"), Bytes::from_static(b"ote")];
        assert_eq!(
            fetch(hot, "remote.parquet", &enable_all)
                .fetch_bytes_with_cache(&ranges)
                .await
                .unwrap(),
            remote_bytes
        );
        assert!(pages.known_parquet_file_size(hot, &ranges).await.is_some());

        // Replace the remote object with different same-length bytes so a
        // bulk-once read cannot accidentally succeed by reading the warmed hot pages.
        remote
            .write("remote.parquet", b"012345".as_slice())
            .await
            .unwrap();
        let updated_bytes = vec![Bytes::from_static(b"012"), Bytes::from_static(b"345")];

        // A bulk-once read bypasses the warmed hot pages, fills no cold pages,
        // and leaves the warmed hot pages intact for default reads.
        let cold = new_id();
        for id in [hot, cold] {
            assert_eq!(
                fetch(id, "remote.parquet", &bulk)
                    .fetch_bytes_with_cache(&ranges)
                    .await
                    .unwrap(),
                updated_bytes
            );
        }
        assert!(pages.known_parquet_file_size(cold, &ranges).await.is_none());
        assert!(pages.known_parquet_file_size(hot, &ranges).await.is_some());
        assert_eq!(
            fetch(hot, "remote.parquet", &enable_all)
                .fetch_bytes_with_cache(&ranges)
                .await
                .unwrap(),
            remote_bytes
        );

        // It reads a file the write cache holds, without the remote copy.
        let warm = new_id();
        let key = IndexKey::new(warm.region_id(), warm.file_id(), FileType::Parquet);
        let path = dir.path().join(files.cache_file_path(key));
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(&path, b"local!").unwrap();
        files.put(key, IndexValue::new(6)).await;
        assert_eq!(
            fetch(warm, "missing.parquet", &bulk)
                .fetch_bytes_with_cache(&ranges)
                .await
                .unwrap(),
            vec![Bytes::from_static(b"loc"), Bytes::from_static(b"al!")]
        );
        assert!(pages.known_parquet_file_size(warm, &ranges).await.is_none());

        // It queues no download. The worker downloads in queue order, so once a
        // later download lands, an earlier one would have landed too.
        let skipped = IndexKey::new(cold.region_id(), cold.file_id(), FileType::Parquet);
        bulk.maybe_download_background(skipped, "remote.parquet".into(), remote.clone(), 6);
        let barrier = IndexKey::new(hot.region_id(), hot.file_id(), FileType::Parquet);
        enable_all.maybe_download_background(barrier, "remote.parquet".into(), remote.clone(), 6);
        tokio::time::timeout(Duration::from_secs(5), async {
            while !files.contains_key(&barrier) {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        assert!(!files.contains_key(&skipped));
    }

    #[tokio::test]
    async fn test_page_fetch_partial_hits_preserve_request_metrics() {
        use crate::cache::CacheManager;
        use crate::cache::sst_page::PAGE_SIZE;
        use object_store::services::Memory;
        use std::sync::Arc;
        use store_api::storage::{FileId, RegionId};

        let store = ObjectStore::new(Memory::default()).unwrap();
        let size = PAGE_SIZE * 2 + 10;
        store
            .write(
                "bytes.parquet",
                (0..size).map(|n| n as u8).collect::<Vec<_>>(),
            )
            .await
            .unwrap();
        let manager = Arc::new(CacheManager::builder().page_cache_size(1024 * 1024).build());
        let id = RegionFileId::new(RegionId::new(1, 1), FileId::random());
        let metrics = ParquetFetchMetrics::default();
        let fetcher = SstParquetRangeFetcher::new(
            id,
            "bytes.parquet".into(),
            store.clone(),
            CacheStrategy::EnableAll(manager),
            Some(metrics.clone()),
        )
        .with_file_size(size);
        assert_eq!(
            fetcher.fetch_bytes_with_cache(&[1..5, 1..1]).await.unwrap()[0],
            Bytes::from_static(&[1, 2, 3, 4])
        );
        assert_eq!(
            fetcher.fetch_bytes_with_cache(&[3..7, 1..1]).await.unwrap()[0],
            Bytes::from_static(&[3, 4, 5, 6])
        );
        assert_eq!(
            fetcher
                .fetch_bytes_with_cache(&[PAGE_SIZE - 2..PAGE_SIZE + 2, 1..1])
                .await
                .unwrap()[0],
            Bytes::from_static(&[254, 255, 0, 1])
        );
        {
            let data = metrics.data.lock().unwrap();
            assert_eq!(data.page_cache_hit, 2);
            assert_eq!(data.cache_miss, 2);
            assert_eq!(data.write_cache_hit, 0);
            assert_eq!(data.page_size_needed, 12);
            assert_eq!(data.page_size_to_fetch_mem, 6);
            assert_eq!(data.page_size_to_fetch_store, PAGE_SIZE * 2);
        }
        // Completed pages serve another fetch without contacting the deleted backing object.
        store.delete("bytes.parquet").await.unwrap();
        let result = fetcher
            .fetch_bytes_with_cache(&[PAGE_SIZE + 1..PAGE_SIZE + 3, size..size])
            .await
            .unwrap();
        assert_eq!(&result[0][..], &[1, 2]);
        assert!(result[1].is_empty());
        let disabled = SstParquetRangeFetcher::new(
            id,
            "bytes.parquet".into(),
            store,
            CacheStrategy::Disabled,
            None,
        );
        assert!(
            disabled
                .fetch_bytes_with_cache(&[1..5, 1..1])
                .await
                .is_err()
        );
    }

    #[tokio::test]
    async fn test_page_cache_coalesces_storage_reads() {
        use std::sync::atomic::{AtomicUsize, Ordering};

        use object_store::layers::mock;
        use object_store::services::Memory;
        use store_api::storage::{FileId, RegionId};

        use crate::cache::CacheManager;
        use crate::cache::sst_page::PAGE_SIZE;

        struct CountingReader {
            inner: mock::oio::Reader,
            reads: Arc<AtomicUsize>,
        }

        impl mock::oio::Read for CountingReader {
            async fn open(
                &self,
                range: mock::BytesRange,
            ) -> object_store::Result<(mock::RpRead, Box<dyn mock::oio::ReadStreamDyn>)>
            {
                self.reads.fetch_add(1, Ordering::Relaxed);
                self.inner.open(range).await
            }

            async fn read(
                &self,
                range: mock::BytesRange,
            ) -> object_store::Result<(mock::RpRead, object_store::Buffer)> {
                self.reads.fetch_add(1, Ordering::Relaxed);
                self.inner.read(range).await
            }
        }

        let reads = Arc::new(AtomicUsize::new(0));
        let layer = mock::MockLayerBuilder::default()
            .reader_factory(Arc::new({
                let reads = reads.clone();
                move |_, _, inner| {
                    Box::new(CountingReader {
                        inner,
                        reads: reads.clone(),
                    })
                }
            }))
            .build()
            .unwrap();
        let store = ObjectStore::new(Memory::default()).unwrap().layer(layer);
        let bytes = Bytes::from(
            (0..PAGE_SIZE * 128 + 13)
                .map(|n| (n * 31 + n / PAGE_SIZE) as u8)
                .collect::<Vec<_>>(),
        );
        store.write("bytes.parquet", bytes.clone()).await.unwrap();
        let manager = Arc::new(
            CacheManager::builder()
                .page_cache_size(16 * 1024 * 1024)
                .build(),
        );
        let fetcher = SstParquetRangeFetcher::new(
            RegionFileId::new(RegionId::new(1, 1), FileId::random()),
            "bytes.parquet".into(),
            store,
            CacheStrategy::EnableAll(manager),
            None,
        )
        .with_file_size(bytes.len() as u64);

        // A cold request spanning 65 adjacent cache pages opens one storage read.
        let contiguous = 3..PAGE_SIZE * 65 - 3;
        for _ in 0..2 {
            assert_eq!(
                fetcher
                    .fetch_bytes_with_cache(std::slice::from_ref(&contiguous))
                    .await
                    .unwrap(),
                vec![bytes.slice(contiguous.start as usize..contiguous.end as usize)]
            );
            assert_eq!(reads.load(Ordering::Relaxed), 1);
        }

        // Two distant cold pages stay separate; cached and duplicate ranges keep
        // their requested order without adding storage reads.
        let scattered = [
            PAGE_SIZE * 120 + 3..PAGE_SIZE * 120 + 17,
            PAGE_SIZE * 80 + 7..PAGE_SIZE * 80 + 11,
            1..5,
            PAGE_SIZE * 120 + 4..PAGE_SIZE * 120 + 8,
        ];
        let expected: Vec<_> = scattered
            .iter()
            .map(|range| bytes.slice(range.start as usize..range.end as usize))
            .collect();
        for _ in 0..2 {
            assert_eq!(
                fetcher.fetch_bytes_with_cache(&scattered).await.unwrap(),
                expected
            );
            assert_eq!(reads.load(Ordering::Relaxed), 3);
        }
    }

    #[tokio::test]
    async fn test_page_cache_preserves_storage_error_semantics() {
        use std::sync::atomic::{AtomicBool, Ordering};

        use common_error::ext::ErrorExt;
        use object_store::layers::mock;
        use object_store::services::Memory;
        use store_api::storage::{FileId, RegionId};

        use crate::cache::CacheManager;

        struct FailingReader {
            inner: mock::oio::Reader,
            fail: Arc<AtomicBool>,
            kind: object_store::ErrorKind,
            temporary: bool,
        }

        impl FailingReader {
            fn error(&self) -> object_store::Error {
                let error = object_store::Error::new(self.kind, "page read failed");
                if self.temporary {
                    error.set_temporary()
                } else {
                    error
                }
            }
        }

        impl mock::oio::Read for FailingReader {
            async fn open(
                &self,
                range: mock::BytesRange,
            ) -> object_store::Result<(mock::RpRead, Box<dyn mock::oio::ReadStreamDyn>)>
            {
                if self.fail.load(Ordering::Relaxed) {
                    return Err(self.error());
                }
                self.inner.open(range).await
            }

            async fn read(
                &self,
                range: mock::BytesRange,
            ) -> object_store::Result<(mock::RpRead, object_store::Buffer)> {
                if self.fail.load(Ordering::Relaxed) {
                    return Err(self.error());
                }
                self.inner.read(range).await
            }
        }

        for (kind, temporary) in [
            (object_store::ErrorKind::PermissionDenied, false),
            (object_store::ErrorKind::NotFound, false),
            (object_store::ErrorKind::Unexpected, true),
        ] {
            let mut baseline = None;
            for cache_enabled in [false, true] {
                let fail = Arc::new(AtomicBool::new(true));
                let layer = mock::MockLayerBuilder::default()
                    .reader_factory(Arc::new({
                        let fail = fail.clone();
                        move |_, _, inner| {
                            Box::new(FailingReader {
                                inner,
                                fail: fail.clone(),
                                kind,
                                temporary,
                            })
                        }
                    }))
                    .build()
                    .unwrap();
                let store = ObjectStore::new(Memory::default()).unwrap().layer(layer);
                store.write("bytes.parquet", vec![7; 100]).await.unwrap();
                let strategy = if cache_enabled {
                    CacheStrategy::EnableAll(Arc::new(
                        CacheManager::builder().page_cache_size(1024 * 1024).build(),
                    ))
                } else {
                    CacheStrategy::Disabled
                };
                let fetcher = SstParquetRangeFetcher::new(
                    RegionFileId::new(RegionId::new(1, 1), FileId::random()),
                    "bytes.parquet".into(),
                    store,
                    strategy,
                    None,
                )
                .with_file_size(100);
                let range = 0..4;
                let ranges = std::slice::from_ref(&range);
                let error = fetcher.fetch_bytes_with_cache(ranges).await.unwrap_err();
                let semantics = (
                    error.status_code(),
                    error.retry_hint(),
                    error.is_object_not_found(),
                );
                if cache_enabled {
                    assert!(matches!(error, Error::LoadParquetPage { .. }));
                    assert_eq!(Some(semantics), baseline);
                } else {
                    assert!(matches!(error, Error::OpenDal { .. }));
                    baseline = Some(semantics);
                }
                #[cfg(feature = "enterprise")]
                {
                    use common_error::ext::RetryHint;
                    use common_error::status_code::StatusCode;

                    let mapped = error.into_extension_scan_error(RegionId::new(1, 1));
                    let expected = if kind == object_store::ErrorKind::NotFound {
                        (StatusCode::RegionNotReady, RetryHint::Retryable)
                    } else {
                        (semantics.0, semantics.1)
                    };
                    assert_eq!((mapped.status_code(), mapped.retry_hint()), expected);
                }
                // Failed shared loads must not poison the cache.
                fail.store(false, Ordering::Relaxed);
                assert_eq!(
                    fetcher.fetch_bytes_with_cache(ranges).await.unwrap(),
                    vec![Bytes::from_static(&[7; 4])]
                );
            }
        }
    }

    #[tokio::test]
    async fn test_cached_and_disabled_fetch_return_identical_ranges() {
        use crate::cache::CacheManager;
        use crate::cache::sst_page::PAGE_SIZE;
        use object_store::services::Memory;
        use std::sync::Arc;
        use store_api::storage::{FileId, RegionId};

        let store = ObjectStore::new(Memory::default()).unwrap();
        let size = PAGE_SIZE + 10;
        store
            .write(
                "bytes.parquet",
                (0..size).map(|n| n as u8).collect::<Vec<_>>(),
            )
            .await
            .unwrap();
        let id = RegionFileId::new(RegionId::new(1, 1), FileId::random());
        let manager = Arc::new(CacheManager::builder().page_cache_size(1024 * 1024).build());
        let cached = SstParquetRangeFetcher::new(
            id,
            "bytes.parquet".into(),
            store.clone(),
            CacheStrategy::EnableAll(manager.clone()),
            None,
        );
        let disabled = SstParquetRangeFetcher::new(
            id,
            "bytes.parquet".into(),
            store.clone(),
            CacheStrategy::Disabled,
            None,
        );
        let compact = SstParquetRangeFetcher::new(
            id,
            "bytes.parquet".into(),
            store,
            CacheStrategy::Compaction(manager),
            None,
        );
        let ranges = vec![size - 3..size, 1..6, PAGE_SIZE - 2..PAGE_SIZE + 3, 4..8];
        let expected = disabled.fetch_bytes_with_cache(&ranges).await.unwrap();
        assert_eq!(
            cached.fetch_bytes_with_cache(&ranges).await.unwrap(),
            expected
        );
        assert_eq!(
            cached.fetch_bytes_with_cache(&ranges).await.unwrap(),
            expected
        );
        assert_eq!(
            compact.fetch_bytes_with_cache(&ranges).await.unwrap(),
            expected
        );
    }
}
