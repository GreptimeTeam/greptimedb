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
use snafu::{IntoError, OptionExt, ResultExt, ensure};

use crate::cache::CacheStrategy;
use crate::cache::file_cache::{FileType, IndexKey, RANGE_WRITE_BUDGET};
use crate::error::{
    Error, LoadParquetPageSnafu, OpenDalSnafu, ReadParquetSnafu, Result, UnexpectedSnafu,
};
use crate::metrics::{READ_AHEAD_BYTES, READ_STAGE_ELAPSED, READ_STAGE_FETCH_PAGES};
use crate::sst::file::{FileHandle, RegionFileId};
use crate::sst::parquet::helper::fetch_byte_ranges;
use crate::sst::parquet::row_group::{ParquetFetchMetrics, compute_total_range_size};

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
    refill_pin: Option<FileHandle>,
    /// Optional metrics for tracking fetch operations.
    fetch_metrics: Option<ParquetFetchMetrics>,
    /// Shared quota for decoding this fetcher's row group.
    memory_tracker: Option<QueryMemoryTracker>,
    /// Bytes of the decoder's first fetch, read ahead of it.
    prefetched: Option<PrefetchedRanges>,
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
            refill_pin: None,
            fetch_metrics,
            memory_tracker: None,
            prefetched: None,
        }
    }

    /// Serves the decoder's first fetch from `prefetched` when it covers the same ranges.
    pub(crate) fn with_prefetched(mut self, prefetched: Option<PrefetchedRanges>) -> Self {
        self.prefetched = prefetched;
        self
    }

    /// Sets the shared quota for this decoder's projected row group.
    pub(crate) fn with_memory_tracker(mut self, tracker: Option<QueryMemoryTracker>) -> Self {
        self.memory_tracker = tracker;
        self
    }

    pub(crate) fn with_file_handle(mut self, file: &FileHandle) -> Self {
        if matches!(self.cache_strategy, CacheStrategy::EnableAll(_)) {
            self.refill_pin = Some(file.clone());
        }
        self.with_file_size(file.meta_ref().file_size)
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
                if let Some(cache) = self.cache_strategy.parquet_page_cache()
                    && let Some(size) = cache.known_file_size(self.region_file_id, ranges).await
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
        let output = if let Some(cache) = self.cache_strategy.parquet_page_cache() {
            let size = self.resolve_file_size(ranges).await?;
            let (output, stats) = cache
                .fetch(self.region_file_id, size, ranges, &reader)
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

/// Bytes of a row group's first fetch, read ahead of its decoder. The read runs once;
/// clones share it, and it is cancelled when every clone is dropped.
#[derive(Clone)]
pub(crate) struct PrefetchedRanges {
    ranges: Arc<[Range<u64>]>,
    bytes: Shared<BoxFuture<'static, Option<Arc<Vec<Bytes>>>>>,
    /// Metrics of the read, added to the metrics of the reader that uses the bytes.
    fetch_metrics: ParquetFetchMetrics,
    /// Memory and window charge released when every clone is dropped, which is when a
    /// reader takes the bytes or the read is discarded.
    held: Arc<Held>,
}

struct Held {
    /// Memory the bytes can keep alive, charged to the reservation and the window.
    charge: u64,
    _reservation: Option<QueryMemoryReservation>,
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
            _reservation: reservation,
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
        let cache = fetcher.cache_strategy.write_cache().map(|c| c.file_cache());
        let mut hits = Vec::new();
        if let Some(cache) = &cache {
            let start = self.local.as_ref().map(|_| Instant::now());
            if cache.contains_key(&key)
                && let Some(data) = cache.read_ranges(key, ranges).await
            {
                if let (Some(metrics), Some(start)) = (&self.local, start) {
                    metrics.lock().unwrap().record(
                        ranges.len(),
                        compute_total_range_size(ranges).1,
                        start,
                    );
                }
                return Ok(data);
            }
            hits = cache.read_parquet_ranges(key, ranges).await;
            if !hits.is_empty()
                && let (Some(metrics), Some(start)) = (&self.local, start)
            {
                let bytes = hits.iter().map(|(_, b)| b.len() as u64).sum();
                metrics.lock().unwrap().record(hits.len(), bytes, start);
            }
            if hits.len() == ranges.len() {
                return Ok(hits.into_iter().map(|(_, data)| data).collect());
            }
        }
        let missing;
        let misses = if hits.is_empty() {
            ranges
        } else {
            let mut positions = hits.iter().map(|(i, _)| *i).peekable();
            missing = ranges
                .iter()
                .enumerate()
                .filter(|(i, _)| positions.next_if_eq(i).is_none())
                .map(|(_, range)| range.clone())
                .collect::<Vec<_>>();
            &missing
        };
        let _timer = READ_STAGE_ELAPSED
            .with_label_values(&["cache_miss_read"])
            .start_timer();
        let start = self.remote.as_ref().map(|_| Instant::now());
        let data = fetch_byte_ranges(&fetcher.file_path, fetcher.object_store.clone(), misses)
            .await
            .context(OpenDalSnafu)?;
        if let (Some(metrics), Some(start)) = (&self.remote, start) {
            metrics
                .lock()
                .unwrap()
                .record(misses.len(), compute_total_range_size(misses).1, start);
        }
        if let (Some(file), Some(cache)) = (&fetcher.refill_pin, cache) {
            let size = file.meta_ref().file_size;
            // Bound whole-file refill to twice the size of a single large miss.
            if size > 0
                && data
                    .iter()
                    .any(|b| b.len() > RANGE_WRITE_BUDGET && b.len() as u64 >= size.div_ceil(2))
            {
                cache.queue_download(
                    key,
                    fetcher.file_path.clone(),
                    fetcher.object_store.clone(),
                    size,
                    Some(file.clone()),
                );
            } else {
                cache.refill_ranges(file, misses, &data);
            }
        }
        if hits.is_empty() {
            return Ok(data);
        }
        let mut output = Vec::with_capacity(ranges.len());
        let mut remote = data.into_iter();
        for (position, bytes) in hits {
            output.extend(remote.by_ref().take(position - output.len()));
            output.push(bytes);
        }
        output.extend(remote);
        Ok(output)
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
        let _reservation = if let Some(tracker) = &fetcher.memory_tracker {
            Some(tracker.reserve(uncompressed_bytes)
                .context(crate::error::RecordBatchSnafu)?)
        } else {
            None
        };
        loop {
            match decoder.try_decode().context(ReadParquetSnafu { path: &file_path })? {
                DecodeResult::NeedsData(ranges) => {
                    let prefetched = match fetcher.prefetched.take() {
                        Some(prefetched) => {
                            prefetched
                                .bytes_of(&ranges, fetcher.fetch_metrics.as_ref())
                                .await
                        }
                        None => None,
                    };
                    let data = match prefetched {
                        Some(data) => data,
                        None => fetcher.fetch_bytes_with_cache(&ranges).await?,
                    };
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
        files.put(key, IndexValue { file_size: size }).await;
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

    #[tokio::test]
    async fn mixed_disk_ranges_fetch_only_misses_in_request_order() {
        use crate::cache::CacheManager;
        use crate::sst::file::FileMeta;
        use crate::test_util::{TestEnv, new_noop_file_purger};
        use common_base::readable_size::ReadableSize;
        use common_test_util::temp_dir::create_temp_dir;
        use object_store::services::{Fs, Memory};
        use store_api::storage::{FileId, RegionId};

        let env = TestEnv::new().await;
        let dir = create_temp_dir("mixed-disk-ranges");
        let local = ObjectStore::new(Fs::default().root(dir.path().to_str().unwrap())).unwrap();
        let cache = env.create_write_cache(local, ReadableSize::mb(20)).await;
        let files = cache.file_cache();
        let id = RegionFileId::new(RegionId::new(1, 1), FileId::random());
        let file = FileHandle::new(
            FileMeta {
                region_id: id.region_id(),
                file_id: id.file_id(),
                file_size: 8 << 20,
                ..Default::default()
            },
            new_noop_file_purger(),
        );
        let store = ObjectStore::new(Memory::default()).unwrap();
        let mut bytes = vec![0; 8 << 20];
        bytes[1 << 20..2 << 20].fill(1);
        bytes[3 << 20..5 << 20].fill(2);
        store.write("mixed.parquet", bytes).await.unwrap();
        let key = IndexKey::new(id.region_id(), id.file_id(), FileType::Parquet);
        assert!(files.can_preload(key, file.meta_ref().file_size));
        files.maybe_download_background(
            key,
            "mixed.parquet".into(),
            store.clone(),
            file.meta_ref().file_size,
        );
        let metrics = ParquetFetchMetrics::default();
        let fetcher = SstParquetRangeFetcher::new(
            id,
            "mixed.parquet".into(),
            store.clone(),
            CacheStrategy::EnableAll(Arc::new(
                CacheManager::builder().write_cache(Some(cache)).build(),
            )),
            Some(metrics.clone()),
        )
        .with_file_handle(&file);
        let ranges = [3 << 20..5 << 20, 0..8192, 1 << 20..2 << 20];
        let mut first = fetcher
            .fetch_bytes_with_cache(&[ranges[0].clone(), ranges[2].clone()])
            .await
            .unwrap();
        first.insert(1, Bytes::from(vec![0; 8192]));
        let wait_for_range = |range: Range<u64>| {
            let key = IndexKey::new(
                id.region_id(),
                id.file_id(),
                FileType::ParquetRange(range.start, range.end),
            );
            let files = files.clone();
            tokio::time::timeout(std::time::Duration::from_secs(5), async move {
                while !files.contains_key(&key) {
                    tokio::time::sleep(std::time::Duration::from_millis(5)).await;
                }
            })
        };
        wait_for_range(ranges[0].clone()).await.unwrap();
        wait_for_range(ranges[2].clone()).await.unwrap();
        // Leave only the new range on the remote. Refetching either hit must fail.
        store.write("mixed.parquet", vec![0; 8192]).await.unwrap();
        assert_eq!(
            fetcher.fetch_bytes_with_cache(&ranges).await.unwrap(),
            first
        );
        wait_for_range(ranges[1].clone()).await.unwrap();
        assert!(!files.contains_key(&key));
        store.delete("mixed.parquet").await.unwrap();
        assert_eq!(
            fetcher.fetch_bytes_with_cache(&ranges).await.unwrap(),
            first
        );
        let data = metrics.data.lock().unwrap();
        assert_eq!(data.page_size_to_fetch_write_cache, (6 << 20) + 8192);
        assert_eq!(data.page_size_to_fetch_store, (3 << 20) + 8192);
        assert_eq!(data.pages_to_fetch_store, 3);
    }

    #[tokio::test]
    async fn test_page_fetch_partial_hits_preserve_request_metrics() {
        use crate::cache::CacheManager;
        use crate::cache::parquet_page::PAGE_SIZE;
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
        use crate::cache::parquet_page::PAGE_SIZE;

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
        use crate::cache::parquet_page::PAGE_SIZE;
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
