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
use store_api::cache_inspect::CacheEntry;

use crate::cache::CacheManager;

impl CacheManager {
    /// Reports enabled budgets without running eviction or loading data.
    pub(crate) fn cache_entries(&self, node_id: Option<u64>) -> Vec<CacheEntry> {
        let mut entries = Vec::new();
        let mut push = |cache_name: &'static str, stats: CacheStats| {
            entries.push(CacheEntry {
                node_id,
                cache_name,
                capacity: stats.capacity,
                used: stats.used,
                entries: stats.entries,
            });
        };
        if let Some(write) = self.write_cache() {
            let (data, index) = write.file_cache().stats();
            push("write_cache_data", data);
            push("write_cache_index", index);
            if let Some(cache) = write.manifest_cache() {
                push("manifest", cache.stats());
            }
        }
        if let Some(cache) = &self.inverted_index_cache {
            let (meta, content) = cache.stats();
            push("inverted_index_meta", meta);
            push("inverted_index_content", content);
        }
        if let Some(cache) = &self.bloom_filter_index_cache {
            let (meta, content) = cache.stats();
            push("bloom_filter_index_meta", meta);
            push("bloom_filter_index_content", content);
        }
        if let Some(cache) = &self.sst_meta_cache {
            push("sst_meta", CacheStats::from_sync_cache(cache));
        }
        if let Some(cache) = &self.vector_cache {
            push("vector", CacheStats::from_sync_cache(cache));
        }
        if let Some(cache) = &self.selector_result_cache {
            push("selector_result", CacheStats::from_sync_cache(cache));
        }
        if let Some(cache) = &self.prefilter_result_cache {
            push("prefilter_result", CacheStats::from_sync_cache(cache));
        }
        if let Some(cache) = &self.sst_decoded_meta_cache {
            push("sst_decoded_meta", cache.stats());
        }
        if let Some(cache) = &self.page_cache {
            push("sst_page", cache.stats());
        }
        if let Some(cache) = &self.puffin_metadata_cache {
            push("puffin_metadata", cache.stats());
        }
        if let Some(cache) = &self.range_result_cache {
            push("range_result", cache.stats());
        }
        if let Some(cache) = &self.index_result_cache {
            push("index_result", cache.stats());
        }
        entries
    }
}
