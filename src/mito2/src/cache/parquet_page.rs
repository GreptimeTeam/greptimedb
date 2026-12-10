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

//! Fixed-size byte blocks of immutable Parquet files, aligned to column chunks when known.

use std::io;
use std::mem;
use std::ops::Range;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use common_base::range_read::RangeReader;
use common_cache::paged::{PageArea, PageFetchStats, PagedCache};

use crate::cache::columnar::MetadataPart;
use crate::metrics;
use crate::sst::file::RegionFileId;

/// Default byte blocks, independent of the Parquet format's encoded data-page boundaries.
pub(crate) const PAGE_SIZE: u64 = 64 * 1024;

/// Internal tuning knob, in bytes; read only when constructing a cache.
const PAGE_SIZE_ENV: &str = "GREPTIME_PARQUET_PAGE_SIZE";
/// Expire pages one hour after insertion; physical reclamation uses cache maintenance.
const PAGE_TTL: Duration = Duration::from_secs(3600);

fn parse_page_size(value: Option<&str>) -> u64 {
    match value {
        None => PAGE_SIZE,
        Some(value) => match value.parse::<u64>() {
            Ok(size) if (1..=MAX_PAGE_SIZE).contains(&size) => size,
            _ => {
                common_telemetry::warn!(
                    "Invalid {PAGE_SIZE_ENV}: expected bytes in 1..={MAX_PAGE_SIZE}; using {PAGE_SIZE}"
                );
                PAGE_SIZE
            }
        },
    }
}

/// Largest block whose bytes and entry overhead fit the cache's u32 weight.
pub(crate) const MAX_PAGE_SIZE: u64 = u32::MAX as u64
    - (mem::size_of::<(PageFile, u64)>() + mem::size_of::<Bytes>() + mem::size_of::<u64>()) as u64;

/// Identifies the immutable bytes a block belongs to.
#[derive(Clone, Hash, PartialEq, Eq)]
enum PageFile {
    /// Blocks aligned to the file start.
    Parquet(RegionFileId),
    /// Blocks aligned to the start of the column chunk `start..end`.
    ParquetChunk {
        file: RegionFileId,
        start: u64,
        end: u64,
    },
    Narthex {
        part: MetadataPart,
        start: u64,
        end: u64,
    },
}

pub(crate) struct ParquetPageCache {
    page_size: u64,
    cache: Arc<PagedCache<PageFile>>,
}

impl ParquetPageCache {
    /// Constructs the production cache, resolving the internal block-size override once.
    pub(crate) fn from_env(capacity: u64) -> Arc<Self> {
        let value = std::env::var(PAGE_SIZE_ENV).ok();
        Self::new(capacity, parse_page_size(value.as_deref()))
    }

    /// Creates a cache with a total byte capacity and a byte-block size.
    pub(crate) fn new(capacity: u64, page_size: u64) -> Arc<Self> {
        Self::with_ttl(capacity, page_size, PAGE_TTL)
    }

    fn with_ttl(capacity: u64, page_size: u64, ttl: Duration) -> Arc<Self> {
        Arc::new(Self {
            page_size,
            cache: Arc::new(PagedCache::new_with_ttl(
                "parquet_pages",
                capacity,
                page_size,
                |_: &(PageFile, u64), bytes: &Bytes| {
                    (mem::size_of::<(PageFile, u64)>()
                        + mem::size_of::<Bytes>()
                        + mem::size_of::<u64>()
                        + bytes.len())
                    .try_into()
                    .unwrap_or(u32::MAX)
                },
                metrics::cache_page_observer("page", "page", |hits, misses| {
                    (usize::from(hits > 0), usize::from(misses > 0))
                }),
                Some(ttl),
            )),
        })
    }

    /// Recovers the immutable file size from a requested block already in memory.
    pub(crate) async fn known_file_size(
        &self,
        file: RegionFileId,
        ranges: &[Range<u64>],
    ) -> Option<u64> {
        self.cache
            .known_file_size(&PageFile::Parquet(file), ranges)
            .await
    }

    /// Fetches ranges in input order, sharing missing blocks and returning [`PageFetchStats`].
    /// The reader must address the immutable file identified by `file`.
    ///
    /// `chunks` are the file's column chunk byte ranges, sorted and disjoint. A range
    /// inside a chunk uses blocks aligned to that chunk, so its first and last blocks
    /// never read a neighbouring column; other ranges use blocks aligned to the file.
    pub(crate) async fn fetch<R: RangeReader + ?Sized>(
        &self,
        file: RegionFileId,
        file_size: u64,
        chunks: &[Range<u64>],
        ranges: &[Range<u64>],
        reader: &R,
    ) -> Result<(Vec<Bytes>, PageFetchStats), Arc<io::Error>> {
        // Also protect internal callers that supply an explicit block size.
        if self.page_size == 0 || self.page_size > MAX_PAGE_SIZE {
            return Err(Arc::new(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!(
                    "Parquet cache page size {} is outside 1..={MAX_PAGE_SIZE} bytes",
                    self.page_size
                ),
            )));
        }
        if chunks
            .iter()
            .any(|chunk| chunk.start > chunk.end || chunk.end > file_size)
            || chunks.windows(2).any(|pair| pair[0].end > pair[1].start)
        {
            return Err(Arc::new(io::Error::new(
                io::ErrorKind::InvalidInput,
                "Parquet column chunks must be sorted, disjoint and within the file",
            )));
        }
        let mut areas = vec![PageArea {
            key: PageFile::Parquet(file),
            offset: 0,
            size: file_size,
        }];
        let mut chunk_areas = vec![None; chunks.len()];
        let mut requests = Vec::with_capacity(ranges.len());
        for range in ranges {
            let index = chunks.partition_point(|chunk| chunk.start <= range.start);
            let area = match index.checked_sub(1) {
                Some(chunk_index) if !range.is_empty() && range.end <= chunks[chunk_index].end => {
                    *chunk_areas[chunk_index].get_or_insert_with(|| {
                        let chunk = &chunks[chunk_index];
                        areas.push(PageArea {
                            key: PageFile::ParquetChunk {
                                file,
                                start: chunk.start,
                                end: chunk.end,
                            },
                            offset: chunk.start,
                            size: chunk.end - chunk.start,
                        });
                        areas.len() - 1
                    })
                }
                _ => 0,
            };
            let offset = areas[area].offset;
            requests.push((area, range.start - offset..range.end - offset));
        }
        let result = self.cache.fetch_areas(&areas, &requests, reader).await?;
        metrics::cache_page_fetch_metrics("page", &result.1);
        Ok(result)
    }

    pub(crate) fn page_size(&self) -> u64 {
        self.page_size
    }

    pub(crate) async fn fetch_narthex<R: RangeReader + 'static>(
        &self,
        pool: &common_cache::LoadPool,
        part: MetadataPart,
        area: Range<u64>,
        ranges: &[Range<u64>],
        reader: Arc<R>,
    ) -> Result<(Vec<Bytes>, PageFetchStats), Arc<io::Error>> {
        let size = area.end - area.start;
        let key = PageFile::Narthex {
            part,
            start: area.start,
            end: area.end,
        };
        let result = self
            .cache
            .fetch_in_pool(pool, key, size, ranges, reader)
            .await?;
        metrics::cache_page_fetch_metrics("page", &result.1);
        Ok(result)
    }

    /// Checks whether a completed block is available without recording a lookup event.
    #[cfg(test)]
    pub(crate) async fn contains(&self, file: RegionFileId, page_id: u64) -> bool {
        self.cache.contains(&PageFile::Parquet(file), page_id).await
    }

    /// Checks whether block `page_id` of column chunk `chunk` is resident.
    #[cfg(test)]
    pub(crate) async fn contains_chunk_page(
        &self,
        file: RegionFileId,
        chunk: Range<u64>,
        page_id: u64,
    ) -> bool {
        let key = PageFile::ParquetChunk {
            file,
            start: chunk.start,
            end: chunk.end,
        };
        self.cache.contains(&key, page_id).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use async_trait::async_trait;
    use common_base::range_read::Metadata;
    use std::sync::Mutex;
    use store_api::storage::{FileId, RegionId};

    #[derive(Default)]
    struct Reader(Mutex<Vec<Range<u64>>>);

    #[async_trait]
    impl RangeReader for Reader {
        async fn metadata(&self) -> io::Result<Metadata> {
            Ok(Metadata {
                content_length: PAGE_SIZE * 2 + 10,
            })
        }
        async fn read(&self, range: Range<u64>) -> io::Result<Bytes> {
            self.0.lock().unwrap().push(range.clone());
            tokio::task::yield_now().await;
            Ok(Bytes::from(range.map(|n| n as u8).collect::<Vec<_>>()))
        }
    }

    /// Records each `read_vec` call as one batch of reader ranges.
    #[derive(Default)]
    struct BatchReader(Mutex<Vec<Vec<Range<u64>>>>);

    impl BatchReader {
        fn reads(&self) -> Vec<Range<u64>> {
            self.0.lock().unwrap().concat()
        }
    }

    #[async_trait]
    impl RangeReader for BatchReader {
        async fn metadata(&self) -> io::Result<Metadata> {
            unreachable!("fetch already has the immutable file size")
        }
        async fn read(&self, range: Range<u64>) -> io::Result<Bytes> {
            Ok(Bytes::from(range.map(|n| n as u8).collect::<Vec<_>>()))
        }
        async fn read_vec(&self, ranges: &[Range<u64>]) -> io::Result<Vec<Bytes>> {
            self.0.lock().unwrap().push(ranges.to_vec());
            let mut output = Vec::with_capacity(ranges.len());
            for range in ranges {
                output.push(self.read(range.clone()).await?);
            }
            Ok(output)
        }
    }

    fn expected(ranges: &[Range<u64>]) -> Vec<Bytes> {
        ranges
            .iter()
            .map(|r| Bytes::from(r.clone().map(|n| n as u8).collect::<Vec<_>>()))
            .collect()
    }

    #[tokio::test]
    async fn chunk_blocks_do_not_read_neighbouring_chunks() {
        let cache = ParquetPageCache::new(1024 * 1024, PAGE_SIZE);
        let file = RegionFileId::new(RegionId::new(1, 1), FileId::random());
        let size = PAGE_SIZE * 4;
        // Adjacent chunks whose boundary is not block aligned.
        let first = 10..PAGE_SIZE + 30;
        let second = PAGE_SIZE + 30..PAGE_SIZE * 3 + 7;
        let chunks = [first.clone(), second.clone()];
        let reader = BatchReader::default();

        let ranges = [first.start..first.start + 4, first.end - 4..first.end];
        let (output, stats) = cache
            .fetch(file, size, &chunks, &ranges, &reader)
            .await
            .unwrap();
        assert_eq!(output, expected(&ranges));
        assert_eq!(
            reader.reads(),
            [
                first.start..first.start + PAGE_SIZE,
                first.start + PAGE_SIZE..first.end
            ]
        );
        assert_eq!(stats.aligned_bytes, first.end - first.start);

        // The second chunk's first block starts at its own first byte and is not
        // served by the first chunk's tail block.
        let ranges = [second.start..second.start + 4, second.end - 1..second.end];
        let (output, stats) = cache
            .fetch(file, size, &chunks, &ranges, &reader)
            .await
            .unwrap();
        assert_eq!(output, expected(&ranges));
        assert_eq!(stats.cache_hit, 0);
        assert_eq!(
            reader.reads()[2..],
            [
                second.start..second.start + PAGE_SIZE,
                second.start + PAGE_SIZE..second.end
            ]
        );
    }

    #[tokio::test]
    async fn misses_of_several_chunks_share_one_vector_read() {
        let cache = ParquetPageCache::new(1024 * 1024, PAGE_SIZE);
        let file = RegionFileId::new(RegionId::new(1, 1), FileId::random());
        let size = PAGE_SIZE * 4;
        let chunks = [
            100..200,
            200..PAGE_SIZE + 300,
            PAGE_SIZE + 300..PAGE_SIZE + 400,
        ];
        let reader = BatchReader::default();
        // Out of input order, plus a range outside every chunk.
        let ranges = [
            PAGE_SIZE + 350..PAGE_SIZE + 360,
            150..160,
            PAGE_SIZE * 3 + 1..PAGE_SIZE * 3 + 2,
            250..PAGE_SIZE + 260,
        ];
        let (output, stats) = cache
            .fetch(file, size, &chunks, &ranges, &reader)
            .await
            .unwrap();
        assert_eq!(output, expected(&ranges));
        assert_eq!(
            *reader.0.lock().unwrap(),
            [vec![
                100..200,
                200..PAGE_SIZE + 200,
                PAGE_SIZE + 200..PAGE_SIZE + 300,
                PAGE_SIZE + 300..PAGE_SIZE + 400,
                PAGE_SIZE * 3..PAGE_SIZE * 4,
            ]]
        );
        assert_eq!(stats.cache_miss, 5);
        let (output, stats) = cache
            .fetch(file, size, &chunks, &ranges, &reader)
            .await
            .unwrap();
        assert_eq!(output, expected(&ranges));
        assert_eq!((stats.cache_hit, stats.cache_miss), (5, 0));
        assert_eq!(reader.0.lock().unwrap().len(), 1);
    }

    #[tokio::test]
    async fn test_aligns_and_reuses_partial_overlaps_without_merging_reads() {
        let cache = ParquetPageCache::new(1024 * 1024, PAGE_SIZE);
        let file = RegionFileId::new(RegionId::new(1, 1), FileId::random());
        let size = PAGE_SIZE * 2 + 10;
        let reader = Reader::default();
        let (result, stats) = cache
            .fetch(
                file,
                size,
                &[],
                &[1..4, PAGE_SIZE - 2..PAGE_SIZE + 2, size - 3..size],
                &reader,
            )
            .await
            .unwrap();
        assert_eq!(&result[0][..], &[1, 2, 3]);
        assert_eq!(&result[1][..], &[254, 255, 0, 1]);
        assert_eq!(&result[2][..], &[7, 8, 9]);
        assert_eq!(
            (
                stats.requested_bytes,
                stats.unique_requested_bytes,
                stats.aligned_bytes
            ),
            (10, 10, size)
        );
        assert_eq!(
            reader.0.lock().unwrap().as_slice(),
            &[0..PAGE_SIZE, PAGE_SIZE..PAGE_SIZE * 2, PAGE_SIZE * 2..size]
        );
        let (_, stats) = cache
            .fetch(file, size, &[], &[2..6, 4..8], &reader)
            .await
            .unwrap();
        assert_eq!(
            (stats.cache_hit, stats.cache_miss, stats.cached_bytes),
            (1, 0, 8)
        );
        assert_eq!(reader.0.lock().unwrap().len(), 3);
    }

    #[tokio::test]
    async fn file_identity_includes_region_and_concurrent_reads_share() {
        let cache = ParquetPageCache::new(1024 * 1024, PAGE_SIZE);
        let file_id = FileId::random();
        let first = RegionFileId::new(RegionId::new(1, 1), file_id);
        let second = RegionFileId::new(RegionId::new(2, 1), file_id);
        let reader = Reader::default();
        let ranges = [0..4, 2..6];
        let (a, b) = tokio::join!(
            cache.fetch(first, 100, &[], &ranges, &reader),
            cache.fetch(first, 100, &[], &ranges, &reader)
        );
        assert_eq!(a.unwrap().0, b.unwrap().0);
        assert_eq!(reader.0.lock().unwrap().len(), 1);
        cache
            .fetch(second, 100, &[], &ranges, &reader)
            .await
            .unwrap();
        assert_eq!(reader.0.lock().unwrap().len(), 2);
        assert!(cache.contains(first, 0).await);
        assert!(cache.contains(second, 0).await);
    }

    #[tokio::test]
    async fn narthex_pages_are_shared_only_within_the_same_generation_part_and_area() {
        let cache = ParquetPageCache::new(1024 * 1024, PAGE_SIZE);
        let pool = common_cache::LoadPool::new(std::num::NonZeroUsize::MIN, tokio::spawn);
        let reader = Arc::new(Reader::default());
        let generation = FileId::random();
        for (id, part, area, misses) in [
            (generation, 0, 4..12, 1),
            (generation, 0, 4..12, 0),
            (FileId::random(), 0, 4..12, 1),
            (generation, 1, 4..12, 1),
            (generation, 0, 12..20, 1),
            (generation, 0, 4..16, 1),
        ] {
            let (_, stats) = cache
                .fetch_narthex(
                    &pool,
                    MetadataPart {
                        generation: id,
                        part_id: part,
                        samples_location: None,
                    },
                    area,
                    std::slice::from_ref(&(0..2)),
                    reader.clone(),
                )
                .await
                .unwrap();
            assert_eq!(stats.cache_miss, misses);
        }
    }

    #[tokio::test]
    async fn configurable_blocks_preserve_cross_block_and_tail_reads() {
        let file = RegionFileId::new(RegionId::new(1, 1), FileId::random());
        let size = PAGE_SIZE * 2 + 10;
        // Include a non-power-of-two size: the layout only requires a nonzero divisor.
        for page_size in [1, 37, 4096, PAGE_SIZE, PAGE_SIZE * 4] {
            let cache = ParquetPageCache::new(16 * 1024 * 1024, page_size);
            let reader = Reader::default();
            let boundary = page_size.min(size - 1);
            let ranges = [
                0..3,
                boundary - 1..boundary + 1,
                PAGE_SIZE - 2..PAGE_SIZE + 2,
                size - 3..size,
                size..size,
            ];
            let expected: Vec<_> = ranges
                .iter()
                .map(|r| Bytes::from(r.clone().map(|n| n as u8).collect::<Vec<_>>()))
                .collect();
            let (actual, _) = cache
                .fetch(file, size, &[], &ranges, &reader)
                .await
                .unwrap();
            assert_eq!(actual, expected);
            let reads = reader.0.lock().unwrap().len();
            assert!(reader.0.lock().unwrap().iter().all(|r| r.end <= size));
            let (cached, stats) = cache
                .fetch(file, size, &[], &ranges, &reader)
                .await
                .unwrap();
            assert_eq!(cached, expected);
            assert_eq!(stats.cache_miss, 0);
            assert_eq!(reader.0.lock().unwrap().len(), reads);
        }
    }

    #[tokio::test]
    async fn builder_uses_fixed_block_size() {
        use crate::cache::{CacheManager, CacheStrategy};

        let strategy = CacheStrategy::EnableAll(Arc::new(
            CacheManager::builder().page_cache_size(1024 * 1024).build(),
        ));
        let cache = strategy.parquet_page_cache().unwrap();
        let reader = Reader::default();
        let file = RegionFileId::new(RegionId::new(1, 1), FileId::random());
        cache
            .fetch(
                file,
                PAGE_SIZE * 2,
                &[],
                std::slice::from_ref(&(0..1)),
                &reader,
            )
            .await
            .unwrap();
        assert_eq!(
            reader.0.lock().unwrap().as_slice(),
            std::slice::from_ref(&(0..PAGE_SIZE))
        );
        let disabled = CacheStrategy::EnableAll(Arc::new(CacheManager::builder().build()));
        assert!(disabled.parquet_page_cache().is_none());
    }

    #[test]
    fn block_size_override_uses_valid_bytes_or_default() {
        for (value, expected) in [
            (None, PAGE_SIZE),
            (Some(""), PAGE_SIZE),
            (Some("64KiB"), PAGE_SIZE),
            (Some("0"), PAGE_SIZE),
            (Some("-1"), PAGE_SIZE),
            (Some("37"), 37),
            (Some("131072"), 131072),
        ] {
            assert_eq!(parse_page_size(value), expected);
        }
        assert_eq!(
            parse_page_size(Some(&MAX_PAGE_SIZE.to_string())),
            MAX_PAGE_SIZE
        );
        assert_eq!(
            parse_page_size(Some(&(MAX_PAGE_SIZE + 1).to_string())),
            PAGE_SIZE
        );
    }

    #[tokio::test]
    async fn expired_pages_reload_without_file_invalidation() {
        let cache = ParquetPageCache::with_ttl(1024 * 1024, PAGE_SIZE, Duration::from_millis(50));
        let retained = ParquetPageCache::new(1024 * 1024, PAGE_SIZE);
        let file = RegionFileId::new(RegionId::new(1, 1), FileId::random());
        let reader = Reader::default();
        let ranges = [0..4, 4..8];
        let expected = cache
            .fetch(file, 100, &[], &ranges, &reader)
            .await
            .unwrap()
            .0;
        retained
            .fetch(file, 100, &[], &ranges, &reader)
            .await
            .unwrap();
        cache.cache.run_pending_tasks().await;
        retained.cache.run_pending_tasks().await;
        assert!(retained.contains(file, 0).await);
        tokio::time::timeout(Duration::from_secs(5), async {
            while cache.contains(file, 0).await {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .unwrap();
        assert!(retained.contains(file, 0).await);
        let (actual, stats) = cache.fetch(file, 100, &[], &ranges, &reader).await.unwrap();
        assert_eq!(actual, expected);
        assert_eq!(stats.cache_miss, 1);
        assert_eq!(reader.0.lock().unwrap().len(), 3);
    }

    #[tokio::test]
    async fn invalid_block_size_is_rejected_before_io() {
        let file = RegionFileId::new(RegionId::new(1, 1), FileId::random());
        for page_size in [0, MAX_PAGE_SIZE + 1, u64::MAX] {
            let cache = ParquetPageCache::new(1024, page_size);
            let reader = Reader::default();
            let error = cache
                .fetch(file, 100, &[], std::slice::from_ref(&(0..4)), &reader)
                .await
                .unwrap_err();
            assert_eq!(error.kind(), io::ErrorKind::InvalidInput);
            assert!(reader.0.lock().unwrap().is_empty());
        }
    }

    #[tokio::test]
    async fn oversized_page_is_returned_without_retention() {
        let cache = ParquetPageCache::new(1, PAGE_SIZE);
        let file = RegionFileId::new(RegionId::new(1, 1), FileId::random());
        let reader = Reader::default();
        let result = cache
            .fetch(file, 100, &[], &[0..4, 4..8], &reader)
            .await
            .unwrap();
        assert_eq!(&result.0[0][..], &[0, 1, 2, 3]);
        cache.cache.run_pending_tasks().await;
        assert!(!cache.contains(file, 0).await);
    }
}
