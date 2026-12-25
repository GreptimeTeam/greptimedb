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

use datafusion::execution::memory_pool::{MemoryConsumer, MemoryPool, MemoryReservation};
use datatypes::arrow::buffer::ScalarBuffer;
use hashbrown::HashMap;
use twox_hash::XxHash64;

use crate::error::Result;
use crate::series_index::samples::metadata::PayloadReference;

const SHARDS: usize = 16;
/// Retained bytes of one shard. A full shard keeps its entries: blocks arrive in series ID order,
/// which is unrelated to the scrape target, so an older entry is as likely to repeat as a new one.
const SHARD_BYTES: usize = 1 << 20;

struct Entry {
    stored: Box<[u8]>,
    compression: u16,
    decoded: u32,
    times: ScalarBuffer<i64>,
}

#[derive(Default)]
struct Shard {
    entries: HashMap<u64, Entry>,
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
        if let Some(entry) = shard.lock().unwrap().entries.get(&hash)
            && entry.compression == payload.compression
            && entry.decoded == payload.decoded
            && payload.stored as usize == stored.len()
            && entry.times.len() == rows
            && *entry.stored == *stored
        {
            return Ok(entry.times.clone());
        }
        let times = decode()?;
        let bytes = stored.len() + times.inner().capacity() + size_of::<(u64, Entry)>() * 2;
        let mut shard = shard.lock().unwrap();
        if shard.bytes + bytes > SHARD_BYTES || shard.entries.contains_key(&hash) {
            return Ok(times);
        }
        if let Some(pool) = pool {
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
