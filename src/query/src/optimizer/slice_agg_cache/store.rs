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

use std::fmt;
use std::hash::Hash;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use arrow::record_batch::RecordBatch;
use common_telemetry::warn;
use moka::sync::Cache;
use sha2::{Digest, Sha256};
use store_api::region_engine::TimeRangeFingerprint;

use crate::metrics::SLICE_AGG_CACHE_BYTES;
use crate::options::QueryOptions;

use crate::optimizer::slice_agg_cache::identity::PlanDigest;

/// Distinct plans [SliceCacheStore::seen] remembers within the idle timeout.
const SEEN_PLANS_CAPACITY: u64 = 10_000;
/// Distinct plans [SliceCacheStore::oversized] remembers within the idle timeout.
const OVERSIZED_PLANS_CAPACITY: u64 = 1024;

#[derive(Clone, PartialEq, Eq, Hash)]
pub(super) struct SliceKey {
    pub(super) plan: PlanDigest,
    pub(super) start: i64,
    pub(super) end: i64,
}

/// SHA-256 of a [TimeRangeFingerprint]. A fingerprint grows with the files overlapping
/// its slice; a query retains one per slice it misses until the slice is cached.
pub(super) type FingerprintDigest = [u8; 32];

pub(super) fn fingerprint_digest(fingerprint: &TimeRangeFingerprint) -> FingerprintDigest {
    Sha256::digest(fingerprint.as_bytes()).into()
}

pub(super) struct SliceEntry {
    pub(super) fingerprint: FingerprintDigest,
    pub(super) batches: Vec<RecordBatch>,
}

/// The caches of one query engine.
pub(super) struct SliceCacheStore {
    pub(super) entries: Cache<SliceKey, Arc<SliceEntry>>,
    /// Plans whose states exceeded `max_collect_bytes`, which are not rewritten until the
    /// idle timeout passes: they would pay for the extra grouping without being cached.
    pub(super) oversized: Cache<PlanDigest, ()>,
    /// Plans seen once. A plan that needs an extra slice group is rewritten only when it
    /// comes again, so a query that runs once does not pay for that grouping. Each lookup renews the entry, so a
    /// plan that keeps coming is never taken for a first run again.
    pub(super) seen: Cache<PlanDigest, ()>,
    /// An aggregation stops collecting states for the cache once they exceed this size, a
    /// quarter of the cache, so one plan cannot fill it.
    pub(super) max_collect_bytes: usize,
    /// Slice width in nanoseconds for every plan, instead of one chosen by window span.
    pub(super) fixed_width: Option<i64>,
    /// The size of `entries` last added to [SLICE_AGG_CACHE_BYTES], which sums the
    /// caches of all engines in the process.
    reported_bytes: AtomicU64,
}

impl fmt::Debug for SliceCacheStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let entries = self.entries.policy();
        f.debug_struct("SliceCacheStore")
            .field("capacity_bytes", &entries.max_capacity())
            .field("size_bytes", &self.entries.weighted_size())
            .field("entries", &self.entries.entry_count())
            .field("idle_timeout", &entries.time_to_idle())
            .field("max_collect_bytes", &self.max_collect_bytes)
            .field("fixed_width", &self.fixed_width)
            .field("seen_plans", &self.seen.entry_count())
            .field("seen_capacity", &SEEN_PLANS_CAPACITY)
            .field("oversized_plans", &self.oversized.entry_count())
            .field("oversized_capacity", &OVERSIZED_PLANS_CAPACITY)
            .finish()
    }
}

impl SliceCacheStore {
    pub(super) fn new(options: &QueryOptions) -> Self {
        let idle_timeout = options.experimental_slice_agg_cache_idle_timeout;
        Self {
            entries: Cache::builder()
                .max_capacity(options.experimental_slice_agg_cache_size.as_bytes())
                .weigher(|_key: &SliceKey, entry: &Arc<SliceEntry>| {
                    let bytes = size_of::<SliceKey>()
                        + size_of::<FingerprintDigest>()
                        + entry
                            .batches
                            .iter()
                            .map(|b| b.get_array_memory_size())
                            .sum::<usize>();
                    bytes.try_into().unwrap_or(u32::MAX)
                })
                .time_to_idle(idle_timeout)
                .build(),
            oversized: Cache::builder()
                .max_capacity(OVERSIZED_PLANS_CAPACITY)
                .time_to_live(idle_timeout)
                .build(),
            seen: Cache::builder()
                .max_capacity(SEEN_PLANS_CAPACITY)
                .time_to_idle(idle_timeout)
                .build(),
            max_collect_bytes: (options.experimental_slice_agg_cache_size / 4).as_bytes() as usize,
            fixed_width: options.experimental_slice_agg_cache_slice_width.and_then(|width| {
                let nanos = i64::try_from(width.as_nanos())
                    .ok()
                    .filter(|nanos| *nanos > 0);
                if nanos.is_none() {
                    warn!(
                        "Ignoring slice aggregate cache slice width {width:?}, choosing it by window span"
                    );
                }
                nanos
            }),
            reported_bytes: AtomicU64::new(0),
        }
    }

    pub(super) fn report_bytes(&self) {
        let bytes = self.entries.weighted_size();
        let last = self.reported_bytes.swap(bytes, Ordering::Relaxed);
        SLICE_AGG_CACHE_BYTES.add(bytes as i64 - last as i64);
    }
}

impl Drop for SliceCacheStore {
    fn drop(&mut self) {
        SLICE_AGG_CACHE_BYTES.sub(*self.reported_bytes.get_mut() as i64);
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;

    #[test]
    fn test_fixed_width() {
        // A zero width would divide by zero when splitting the window into slices.
        for (width, expected) in [
            (None, None),
            (Some(Duration::from_secs(900)), Some(900_000_000_000)),
            (Some(Duration::ZERO), None),
            (Some(Duration::MAX), None),
        ] {
            let options = QueryOptions {
                experimental_slice_agg_cache_slice_width: width,
                ..Default::default()
            };
            assert_eq!(
                expected,
                SliceCacheStore::new(&options).fixed_width,
                "{width:?}"
            );
        }
    }
}
