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

//! Shared memory caches.

mod cache;
mod sync_cache;

pub mod batch;
pub mod metrics;
pub mod page;
pub mod paged;

pub use cache::{Cache, LoadPool, RemovalCause};
pub use sync_cache::SyncCache;

/// Point-in-time, approximate occupancy of a weighted cache.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CacheStats {
    /// Maximum weight.
    pub capacity: u64,
    /// Current weight.
    pub used: u64,
    /// Number of resident entries.
    pub entries: u64,
}

impl CacheStats {
    /// Samples a synchronous Moka cache without running pending eviction tasks.
    pub fn from_sync_cache<K, V>(cache: &moka::sync::Cache<K, V>) -> Self
    where
        K: Eq + std::hash::Hash + Send + Sync + 'static,
        V: Clone + Send + Sync + 'static,
    {
        Self {
            capacity: cache.policy().max_capacity().unwrap_or_default(),
            used: cache.weighted_size(),
            entries: cache.entry_count(),
        }
    }
}
