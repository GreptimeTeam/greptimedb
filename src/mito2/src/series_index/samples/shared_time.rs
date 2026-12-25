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

//! Decoded timestamp columns shared by every stream of one samples reader.
//!
//! Series of one scrape target are sampled together, so their blocks store the same timestamp
//! payload byte for byte. Decoding it once also lets the blocks share one buffer.

use std::sync::{Arc, Mutex};

use datafusion::execution::memory_pool::{
    MemoryConsumer, MemoryLimit, MemoryPool, MemoryReservation,
};
use datatypes::arrow::buffer::ScalarBuffer;
use hashbrown::HashMap;
use twox_hash::XxHash64;

use crate::error::Result;
use crate::series_index::samples::metadata::PayloadReference;

const SHARDS: usize = 16;
/// Bytes one shard may retain before its entries have proven useful. Timestamps that are unique to
/// each series would otherwise fill the cache for nothing.
const UNPROVEN_SHARD_BYTES: usize = 256 << 10;
/// Retained bytes of one shard. A full shard keeps its entries: blocks arrive in series ID order,
/// which is unrelated to the scrape target, so an older entry is as likely to repeat as a new one.
const SHARD_BYTES: usize = 4 << 20;

struct Entry {
    stored: Box<[u8]>,
    compression: u16,
    decoded: u32,
    times: ScalarBuffer<i64>,
}

#[derive(Default)]
struct Shard {
    entries: HashMap<u64, Entry>,
    hits: usize,
    bytes: usize,
    reservation: Option<MemoryReservation>,
}

/// Covers explicit (delta-of-delta) timestamp payloads only; a regular one is two integers.
#[derive(Default)]
pub(super) struct SharedTimes {
    shards: [Mutex<Shard>; SHARDS],
}

impl SharedTimes {
    /// Returns the timestamps of `stored`, calling `decode` unless an identical payload with the
    /// same metadata was decoded before. The caller still checks them against its own block.
    pub(super) fn get_or_decode(
        &self,
        payload: &PayloadReference,
        stored: &[u8],
        rows: usize,
        pool: Option<&Arc<dyn MemoryPool>>,
        decode: impl FnOnce() -> Result<ScalarBuffer<i64>>,
    ) -> Result<ScalarBuffer<i64>> {
        let hash = XxHash64::oneshot(0, stored);
        let shard = &self.shards[hash as usize % SHARDS];
        {
            let mut shard = shard.lock().unwrap();
            let Shard { entries, hits, .. } = &mut *shard;
            if let Some(entry) = entries.get(&hash)
                && entry.compression == payload.compression
                && entry.decoded == payload.decoded
                && payload.stored as usize == stored.len()
                && entry.times.len() == rows
                && *entry.stored == *stored
            {
                *hits += 1;
                return Ok(entry.times.clone());
            }
        }
        let times = decode()?;
        let bytes = stored.len() + times.inner().capacity() + size_of::<(u64, Entry)>() * 2;
        let mut shard = shard.lock().unwrap();
        let limit = if shard.hits < shard.entries.len() {
            UNPROVEN_SHARD_BYTES
        } else {
            SHARD_BYTES
        };
        if shard.bytes + bytes > limit || shard.entries.contains_key(&hash) {
            return Ok(times);
        }
        if let Some(pool) = pool {
            // Leave the rest of a limited pool to reservations a query cannot do without.
            if let MemoryLimit::Finite(limit) = pool.memory_limit()
                && pool.reserved().saturating_add(bytes) > limit / 2
            {
                return Ok(times);
            }
            let reservation = shard
                .reservation
                .get_or_insert_with(|| MemoryConsumer::new("NarthexSharedTimes").register(pool));
            // Sharing is optional, so a denied reservation only forgoes it.
            if reservation.try_grow(bytes).is_err() {
                return Ok(times);
            }
        }
        shard.bytes += bytes;
        shard.entries.insert(
            hash,
            Entry {
                stored: stored.into(),
                compression: payload.compression,
                decoded: payload.decoded,
                times: times.clone(),
            },
        );
        Ok(times)
    }
}

#[cfg(test)]
mod tests {
    use datafusion::execution::memory_pool::{GreedyMemoryPool, UnboundedMemoryPool};

    use super::*;

    const ROWS: usize = 1024;

    /// Looks up `distinct` payloads `rounds` times and returns the number of decodes.
    fn decodes(times: &SharedTimes, pool: &Arc<dyn MemoryPool>, distinct: u64, rounds: u64) -> u64 {
        let mut decoded = 0;
        for _ in 0..rounds {
            for id in 0..distinct {
                let stored = id.to_le_bytes();
                let payload = PayloadReference {
                    offset: id,
                    stored: stored.len() as u32,
                    decoded: ROWS as u32,
                    encoding: 2,
                    compression: 1,
                };
                let actual = times
                    .get_or_decode(&payload, &stored, ROWS, Some(pool), || {
                        decoded += 1;
                        Ok(ScalarBuffer::from(vec![id as i64; ROWS]))
                    })
                    .unwrap();
                assert_eq!(id as i64, actual[ROWS - 1]);
            }
        }
        decoded
    }

    #[test]
    fn cache_grows_only_with_hits() {
        let pool: Arc<dyn MemoryPool> = Arc::new(UnboundedMemoryPool::default());
        // 32 MiB of timestamps, none of which repeats.
        let times = SharedTimes::default();
        assert_eq!(4096, decodes(&times, &pool, 4096, 1));
        assert!(pool.reserved() <= SHARDS * UNPROVEN_SHARD_BYTES);
        drop(times);
        assert_eq!(0, pool.reserved());

        // The same ones repeating: all of them end up cached.
        let times = SharedTimes::default();
        decodes(&times, &pool, 4096, 16);
        assert_eq!(0, decodes(&times, &pool, 4096, 1));
    }

    #[test]
    fn cache_leaves_half_of_a_limited_pool() {
        let limit = 1 << 20;
        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(limit));
        let times = SharedTimes::default();
        decodes(&times, &pool, 256, 4);
        assert!(pool.reserved() > 0 && pool.reserved() <= limit / 2);
    }
}
