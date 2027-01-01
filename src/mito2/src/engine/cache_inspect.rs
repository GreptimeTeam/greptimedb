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

//! Table warmup and lazy inspection of local cache residency.

use common_recordbatch::filter::MetadataFilter;
use datafusion_common::ScalarValue;
use datafusion_expr::Expr;
use futures::stream::BoxStream;
use store_api::cache_inspect::{CACHE_NAME, CacheEntry, SstCacheEntry};
use store_api::sst_entry::NODE_ID;
use store_api::storage::RegionId;

use crate::cache::file_cache::{FileCache, FileType, IndexKey};
use crate::cache::preload::downloadable_index;
use crate::engine::{MitoEngine, manifest_region_matches};
use crate::region::sst_file_matches;
use crate::sst::file::{FileFormat, FileMeta};

impl MitoEngine {
    /// Submits a node-local preload. Returns the number of accepted leader regions.
    pub async fn warmup_table(
        &self,
        ids: &[RegionId],
        range: Option<common_time::range::TimestampRange>,
    ) -> usize {
        let manager = self.cache_manager();
        let Some(write) = manager.write_cache() else {
            return 0;
        };
        let regions: Vec<_> = ids
            .iter()
            .filter_map(|id| self.find_region(*id))
            .filter(|r| r.is_confirmed_leader())
            .map(|region| std::sync::Arc::downgrade(&region))
            .collect();
        write.schedule_warmup(regions, range).await
    }

    /// Samples local budgets once per scan.
    pub fn inspect_caches(&self, filters: &[Expr]) -> Vec<CacheEntry> {
        let node_id = self.inner.workers.file_ref_manager().node_id();
        let filters = MetadataFilter::new(filters);
        self.inner
            .workers
            .cache_manager()
            .cache_entries(node_id)
            .into_iter()
            .filter(|row| {
                filters.matches(|name| match name {
                    NODE_ID => Some(ScalarValue::UInt64(node_id)),
                    CACHE_NAME => Some(ScalarValue::Utf8(Some(row.cache_name.to_string()))),
                    _ => None,
                })
            })
            .collect()
    }

    /// Prunes regions and time ranges before looking up physical cache keys.
    pub fn scan_ssts_cache(
        &self,
        filters: &[Expr],
        batch_size: usize,
        check_data: bool,
        check_index: bool,
    ) -> BoxStream<'static, Vec<SstCacheEntry>> {
        let engine = self.clone();
        let filters = MetadataFilter::new(filters);
        let batch_size = batch_size.max(1);
        Box::pin(async_stream::stream! {
            let node_id = engine.inner.workers.file_ref_manager().node_id();
            let cache = engine.cache_manager().write_cache().map(|write| write.file_cache());
            let mut batch = Vec::with_capacity(batch_size);
            for region in engine.inner.workers.registered_regions() {
                if !manifest_region_matches(region.region_id, node_id, &filters) {
                    continue;
                }
                let ssts = region.version().ssts.clone();
                for (i, file) in ssts.files_with_series_indexes().enumerate() {
                    if i > 0 && i % 1024 == 0 {
                        tokio::task::yield_now().await;
                    }
                    let meta = file.meta_ref();
                    let data_size = match meta.format {
                        FileFormat::NarthexSeriesIndex(_) => 0,
                        _ => meta.file_size,
                    };
                    if !sst_file_matches(meta, data_size, &filters) {
                        continue;
                    }
                    batch.push(sst_cache_entry(
                        meta, region.region_id, node_id, cache.as_deref(), check_data, check_index,
                    ));
                    if batch.len() == batch_size {
                        yield std::mem::replace(&mut batch, Vec::with_capacity(batch_size));
                    }
                }
            }
            if !batch.is_empty() {
                yield batch;
            }
        })
    }
}

fn sst_cache_entry(
    meta: &FileMeta,
    region_id: RegionId,
    node_id: Option<u64>,
    cache: Option<&FileCache>,
    check_data: bool,
    check_index: bool,
) -> SstCacheEntry {
    let resident = |(key, size)| {
        if cache.is_some_and(|c| c.contains_key(&key)) {
            size
        } else {
            0
        }
    };
    let parts = || {
        IndexKey::narthex_part_sizes(meta)
            .into_iter()
            .map(resident)
            .sum::<u64>()
    };
    let mut row = SstCacheEntry {
        region_id,
        node_id,
        file_id: meta.file_id,
        file_format: "parquet",
        time_range: meta.time_range,
        file_size: meta.file_size,
        cached_size: 0,
        index_file_size: meta.index_file_size,
        cached_index_size: 0,
    };
    match &meta.format {
        FileFormat::Parquet => {
            if check_data {
                row.cached_size = resident((
                    IndexKey::new(meta.region_id, meta.file_id, FileType::Parquet),
                    meta.file_size,
                ));
            }
            if check_index {
                row.cached_index_size = downloadable_index(meta).map(resident).unwrap_or_default();
            }
        }
        FileFormat::NarthexSamples(_) => {
            row.file_format = "narthex";
            if check_data && cache.is_some() {
                row.cached_size = parts();
            }
        }
        FileFormat::NarthexSeriesIndex(_) => {
            // Series files have independent lifetimes and no one-to-one sample owner.
            row.file_format = "narthex_series";
            row.file_size = 0;
            row.index_file_size = meta.file_size;
            if check_index && cache.is_some() {
                row.cached_index_size = parts();
            }
        }
    }
    row
}

#[cfg(test)]
mod tests {
    use common_base::readable_size::ReadableSize;
    use object_store::{ObjectStore, services};
    use smallvec::smallvec;

    use super::*;
    use crate::cache::file_cache::IndexValue;
    use crate::sst::file::{NarthexPartMeta, NarthexSeriesIndexMeta};

    #[tokio::test]
    async fn test_partial_series_index_residency() {
        let cache = FileCache::new(
            ObjectStore::new(services::Memory::default()).unwrap(),
            ReadableSize::mb(1),
            None,
            None,
            false,
        );
        let meta = FileMeta {
            file_size: 12,
            format: FileFormat::NarthexSeriesIndex(Box::new(NarthexSeriesIndexMeta {
                catalog_tail_size: 1,
                parts: smallvec![
                    NarthexPartMeta { file_size: 5 },
                    NarthexPartMeta { file_size: 7 }
                ],
            })),
            ..Default::default()
        };
        let key = IndexKey::new(meta.region_id, meta.file_id, FileType::Series(1));
        cache.put(key, IndexValue::new(7)).await;

        let row = sst_cache_entry(&meta, meta.region_id, None, Some(&cache), true, true);
        assert_eq!((row.file_size, row.cached_size), (0, 0));
        assert_eq!((row.index_file_size, row.cached_index_size), (12, 7));
    }
}
