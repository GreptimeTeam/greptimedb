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

//! Local storage-engine cache budgets.

use common_cache::CacheStats;
use store_api::cache_inspect::{CacheEntry, CacheTarget};

use crate::cache::CacheManager;

impl CacheManager {
    /// Reports enabled budgets without running eviction or loading data.
    pub(crate) fn cache_entries(&self, node_id: Option<u64>) -> Vec<CacheEntry> {
        let mut entries = Vec::new();
        let mut push = |target: CacheTarget, stats: CacheStats| {
            entries.push(CacheEntry {
                node_id,
                cache_name: target.into(),
                capacity: stats.capacity,
                used: stats.used,
                entries: stats.entries,
            });
        };
        if let Some(write) = self.write_cache() {
            let (data, index) = write.file_cache().stats();
            push(CacheTarget::WriteCacheData, data);
            push(CacheTarget::WriteCacheIndex, index);
            if let Some(cache) = write.manifest_cache() {
                push(CacheTarget::Manifest, cache.stats());
            }
        }
        if let Some(cache) = &self.inverted_index_cache {
            let (meta, content) = cache.stats();
            push(CacheTarget::InvertedIndexMeta, meta);
            push(CacheTarget::InvertedIndexContent, content);
        }
        if let Some(cache) = &self.bloom_filter_index_cache {
            let (meta, content) = cache.stats();
            push(CacheTarget::BloomFilterIndexMeta, meta);
            push(CacheTarget::BloomFilterIndexContent, content);
        }
        if let Some(cache) = &self.sst_meta_cache {
            push(CacheTarget::SstMeta, CacheStats::from_sync_cache(cache));
        }
        if let Some(cache) = &self.vector_cache {
            push(CacheTarget::Vector, CacheStats::from_sync_cache(cache));
        }
        if let Some(cache) = &self.selector_result_cache {
            push(
                CacheTarget::SelectorResult,
                CacheStats::from_sync_cache(cache),
            );
        }
        if let Some(cache) = &self.prefilter_result_cache {
            push(
                CacheTarget::PrefilterResult,
                CacheStats::from_sync_cache(cache),
            );
        }
        if let Some(cache) = &self.sst_decoded_meta_cache {
            push(CacheTarget::SstDecodedMeta, cache.stats());
        }
        if let Some(cache) = &self.page_cache {
            push(CacheTarget::SstPage, cache.stats());
        }
        if let Some(cache) = &self.puffin_metadata_cache {
            push(CacheTarget::PuffinMetadata, cache.stats());
        }
        if let Some(cache) = &self.range_result_cache {
            push(CacheTarget::RangeResult, cache.stats());
        }
        if let Some(cache) = &self.index_result_cache {
            push(CacheTarget::IndexResult, cache.stats());
        }
        entries
    }

    /// Invalidates local cache entries. In-flight reads can populate new entries.
    pub async fn clear_cache(&self, target: CacheTarget) {
        if let Some(write) = self.write_cache() {
            let data = target.includes(CacheTarget::WriteCacheData);
            let index = target.includes(CacheTarget::WriteCacheIndex);
            if data || index {
                write.file_cache().invalidate_all(data, index).await;
            }
            if target.includes(CacheTarget::Manifest)
                && let Some(cache) = write.manifest_cache()
            {
                cache.invalidate_all().await;
            }
        }
        if let Some(cache) = &self.inverted_index_cache {
            cache
                .invalidate_all(
                    target.includes(CacheTarget::InvertedIndexMeta),
                    target.includes(CacheTarget::InvertedIndexContent),
                )
                .await;
        }
        if let Some(cache) = &self.bloom_filter_index_cache {
            cache
                .invalidate_all(
                    target.includes(CacheTarget::BloomFilterIndexMeta),
                    target.includes(CacheTarget::BloomFilterIndexContent),
                )
                .await;
        }
        if target.includes(CacheTarget::SstMeta)
            && let Some(cache) = &self.sst_meta_cache
        {
            invalidate_sync_cache(cache);
        }
        if target.includes(CacheTarget::Vector)
            && let Some(cache) = &self.vector_cache
        {
            invalidate_sync_cache(cache);
        }
        if target.includes(CacheTarget::SelectorResult)
            && let Some(cache) = &self.selector_result_cache
        {
            invalidate_sync_cache(cache);
        }
        if target.includes(CacheTarget::PrefilterResult)
            && let Some(cache) = &self.prefilter_result_cache
        {
            invalidate_sync_cache(cache);
        }
        if target.includes(CacheTarget::SstDecodedMeta)
            && let Some(cache) = &self.sst_decoded_meta_cache
        {
            cache.invalidate_all().await;
        }
        if target.includes(CacheTarget::SstPage)
            && let Some(cache) = &self.page_cache
        {
            cache.invalidate_all().await;
        }
        if target.includes(CacheTarget::PuffinMetadata)
            && let Some(cache) = &self.puffin_metadata_cache
        {
            cache.invalidate_all().await;
        }
        if target.includes(CacheTarget::RangeResult)
            && let Some(cache) = &self.range_result_cache
        {
            cache.invalidate_all();
        }
        if target.includes(CacheTarget::IndexResult)
            && let Some(cache) = &self.index_result_cache
        {
            cache.invalidate_all().await;
        }
    }
}

fn invalidate_sync_cache<K, V>(cache: &moka::sync::Cache<K, V>)
where
    K: std::hash::Hash + Eq + Send + Sync + 'static,
    V: Clone + Send + Sync + 'static,
{
    cache.invalidate_all();
    cache.run_pending_tasks();
}
