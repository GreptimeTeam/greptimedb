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

//! Consumer tracking for the bounded query memory pool.

use std::collections::HashMap;
use std::fmt;
use std::sync::{Mutex, MutexGuard};

use datafusion::error::{DataFusionError, Result as DfResult};
use datafusion::execution::memory_pool::{
    MemoryConsumer, MemoryLimit, MemoryPool, MemoryReservation, human_readable_size,
};

const SHARDS: usize = 64;

struct TrackedConsumer {
    name: String,
    can_spill: bool,
    reserved: usize,
    peak: usize,
}

/// Aligned so that neighbouring locks do not share a cache line.
#[derive(Default)]
#[repr(align(128))]
struct Shard(Mutex<HashMap<usize, TrackedConsumer>>);

/// Names the largest consumers when `inner` refuses a reservation.
///
/// Does what DataFusion's `TrackConsumersPool` does, whose single lock is taken by every
/// registration, growth and shrink in the process. Scans and PromQL operators make several of
/// those per block, so the consumers are spread over [`SHARDS`] locks by ID here.
pub(crate) struct ShardedTrackConsumersPool<I> {
    inner: I,
    top: usize,
    shards: [Shard; SHARDS],
}

impl<I: MemoryPool> ShardedTrackConsumersPool<I> {
    pub(crate) fn new(inner: I, top: usize) -> Self {
        Self {
            inner,
            top,
            shards: std::array::from_fn(|_| Shard::default()),
        }
    }

    fn shard(&self, consumer: &MemoryConsumer) -> MutexGuard<'_, HashMap<usize, TrackedConsumer>> {
        self.shards[consumer.id() % SHARDS].0.lock().unwrap()
    }

    fn track_grow(&self, reservation: &MemoryReservation, additional: usize) {
        let consumer = reservation.consumer();
        if let Some(tracked) = self.shard(consumer).get_mut(&consumer.id()) {
            tracked.reserved += additional;
            tracked.peak = tracked.peak.max(tracked.reserved);
        }
    }

    /// Reads one shard at a time, so the listed sizes are not a snapshot of a single moment: bytes
    /// that move between consumers meanwhile can be listed twice or not at all.
    fn report_top(&self) -> String {
        let mut consumers = Vec::new();
        for shard in &self.shards {
            let shard = shard.0.lock().unwrap();
            consumers.extend(shard.iter().map(|(id, tracked)| {
                (
                    tracked.reserved,
                    *id,
                    tracked.name.clone(),
                    tracked.can_spill,
                    tracked.peak,
                )
            }));
        }
        consumers.sort_unstable_by_key(|consumer| std::cmp::Reverse(consumer.0));
        let lines = consumers
            .iter()
            .take(self.top)
            .map(|(reserved, id, name, can_spill, peak)| {
                format!(
                    "  {name}#{id}(can spill: {can_spill}) consumed {}, peak {}",
                    human_readable_size(*reserved),
                    human_readable_size(*peak)
                )
            })
            .collect::<Vec<_>>();
        lines.join(",\n") + "."
    }
}

impl<I: MemoryPool> fmt::Debug for ShardedTrackConsumersPool<I> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(self, f)
    }
}

impl<I: MemoryPool> fmt::Display for ShardedTrackConsumersPool<I> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "{}(inner_pool: {}, num_of_top_consumers: {})",
            self.name(),
            self.inner,
            self.top
        )
    }
}

impl<I: MemoryPool> MemoryPool for ShardedTrackConsumersPool<I> {
    fn name(&self) -> &str {
        "track_consumers"
    }

    fn register(&self, consumer: &MemoryConsumer) {
        self.inner.register(consumer);
        let tracked = TrackedConsumer {
            name: consumer.name().to_string(),
            can_spill: consumer.can_spill(),
            reserved: 0,
            peak: 0,
        };
        self.shard(consumer).insert(consumer.id(), tracked);
    }

    fn unregister(&self, consumer: &MemoryConsumer) {
        self.inner.unregister(consumer);
        self.shard(consumer).remove(&consumer.id());
    }

    fn grow(&self, reservation: &MemoryReservation, additional: usize) {
        self.inner.grow(reservation, additional);
        self.track_grow(reservation, additional);
    }

    fn shrink(&self, reservation: &MemoryReservation, shrink: usize) {
        self.inner.shrink(reservation, shrink);
        let consumer = reservation.consumer();
        if let Some(tracked) = self.shard(consumer).get_mut(&consumer.id()) {
            tracked.reserved = tracked.reserved.saturating_sub(shrink);
        }
    }

    fn try_grow(&self, reservation: &MemoryReservation, additional: usize) -> DfResult<()> {
        self.inner
            .try_grow(reservation, additional)
            .map_err(|error| match error {
                DataFusionError::ResourcesExhausted(message) => {
                    DataFusionError::ResourcesExhausted(format!(
                        "Additional allocation failed for {} with top memory consumers (across reservations) as:\n{}\nError: {message}",
                        reservation.consumer().name(),
                        self.report_top()
                    ))
                }
                error => error,
            })?;
        self.track_grow(reservation, additional);
        Ok(())
    }

    fn reserved(&self) -> usize {
        self.inner.reserved()
    }

    fn memory_limit(&self) -> MemoryLimit {
        self.inner.memory_limit()
    }
}

#[cfg(test)]
mod tests {
    use std::num::NonZeroUsize;
    use std::sync::Arc;

    use datafusion::execution::memory_pool::{GreedyMemoryPool, TrackConsumersPool};

    use super::*;
    use crate::query_engine::greedy_pool::StockedGreedyPool;

    /// The refusal text is what users see, so it must stay the one DataFusion produces.
    #[test]
    fn refusal_matches_datafusion() {
        let refusal = |pool: Arc<dyn MemoryPool>| {
            let consumers = [("a", 100), ("b", 300), ("c", 200), ("d", 0)].map(|(name, bytes)| {
                let consumer = MemoryConsumer::new(name).with_can_spill(name == "b");
                let id = consumer.id();
                let reservation = consumer.register(&pool);
                reservation.try_grow(bytes + 50).unwrap();
                reservation.shrink(50);
                (format!("{name}#{id}("), reservation)
            });
            // Two reservations of one consumer count together.
            let second = consumers[0].1.new_empty();
            second.try_grow(250).unwrap();
            let mut message = consumers[3].1.try_grow(1000).unwrap_err().to_string();
            for (tagged, reservation) in &consumers {
                message = message.replace(tagged, &format!("{}(", reservation.consumer().name()));
            }
            drop((consumers, second));
            assert_eq!(0, pool.reserved());
            message
        };
        let expected = refusal(Arc::new(TrackConsumersPool::new(
            GreedyMemoryPool::new(1000),
            NonZeroUsize::new(3).unwrap(),
        )));
        assert!(
            expected.contains("a(can spill: false) consumed 350"),
            "{expected}"
        );
        assert_eq!(
            expected,
            refusal(Arc::new(ShardedTrackConsumersPool::new(
                StockedGreedyPool::new(1000),
                3
            )))
        );
    }
}
