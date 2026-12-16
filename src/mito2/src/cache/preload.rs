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

//! Limits the network I/O of edit-triggered cache preloads.
//!
//! An edit that publishes files this datanode did not write itself, such as an external SST
//! import, also preloads them into the write cache. One edit can add many files, so without a
//! limit that preload turns into one unbounded download per file and competes with foreground
//! reads for object store bandwidth. [`EditPreloadLimiter`] bounds the traffic with two gates:
//! how many files preload at once, and how many bytes per second all of them may read.

use std::sync::Arc;
use std::time::Duration;

use common_base::readable_size::ReadableSize;
use tokio::sync::{Mutex, OwnedSemaphorePermit, Semaphore};
use tokio::time::Instant;

/// Number of files one edit preloads at once when the operator sets no limit.
pub(crate) const DEFAULT_EDIT_PRELOAD_CONCURRENCY: usize = 16;

/// Read size of a paced preload, which is also the smallest bandwidth bucket.
///
/// Keeping the two equal bounds the data a throttled preload reads ahead of its share to one
/// chunk per preloading file.
pub(crate) const PACED_PRELOAD_CHUNK: usize = 1024 * 1024;

/// Bounds the network I/O edit preloads spend.
#[derive(Debug, Clone)]
pub(crate) struct EditPreloadLimiter {
    /// Slots held by the preloads that are running.
    slots: Arc<Semaphore>,
    /// Byte rate shared by every preload, absent when they run unthrottled.
    bandwidth: Option<Arc<ByteBucket>>,
}

impl EditPreloadLimiter {
    /// Returns `None` when `concurrency` is zero, which disables edit preloads entirely.
    ///
    /// A zero `bandwidth` leaves the read rate unlimited.
    pub(crate) fn new(concurrency: usize, bandwidth: ReadableSize) -> Option<Self> {
        if concurrency == 0 {
            return None;
        }

        Some(Self {
            slots: Arc::new(Semaphore::new(concurrency)),
            bandwidth: ByteBucket::new(bandwidth).map(Arc::new),
        })
    }

    /// Returns the limiter used when the operator configures nothing.
    pub(crate) fn with_defaults() -> Self {
        Self::new(DEFAULT_EDIT_PRELOAD_CONCURRENCY, ReadableSize::mb(0))
            .expect("the default edit preload concurrency is not zero")
    }

    /// Takes a slot without waiting, so a preload that finds every slot busy is dropped.
    pub(crate) fn try_acquire(&self) -> Option<EditPreloadPermit> {
        let slot = self.slots.clone().try_acquire_owned().ok()?;
        Some(self.permit(slot))
    }

    /// Waits for a slot, so the preload runs after the ones already admitted.
    ///
    /// Returns `None` only if the limiter stopped while waiting.
    pub(crate) async fn acquire(&self) -> Option<EditPreloadPermit> {
        let slot = self.slots.clone().acquire_owned().await.ok()?;
        Some(self.permit(slot))
    }

    fn permit(&self, slot: OwnedSemaphorePermit) -> EditPreloadPermit {
        EditPreloadPermit {
            _slot: slot,
            bandwidth: self.bandwidth.clone(),
        }
    }
}

/// One running edit preload.
///
/// The slot returns to the limiter when the permit drops. A permit also paces the reads of the
/// download it guards, so every preload under one limiter shares a single byte rate.
#[derive(Debug)]
pub(crate) struct EditPreloadPermit {
    _slot: OwnedSemaphorePermit,
    bandwidth: Option<Arc<ByteBucket>>,
}

impl EditPreloadPermit {
    /// Waits until `bytes` of preload bandwidth are available.
    pub(crate) async fn pace(&self, bytes: u64) {
        if let Some(bucket) = &self.bandwidth {
            bucket.acquire(bytes).await;
        }
    }

    /// Builds an unthrottled permit that holds a slot of a test-owned semaphore.
    #[cfg(test)]
    pub(crate) fn from_test_slot(slot: OwnedSemaphorePermit) -> Self {
        Self {
            _slot: slot,
            bandwidth: None,
        }
    }
}

/// A token bucket denominated in bytes.
#[derive(Debug)]
struct ByteBucket {
    /// Bytes the bucket refills per second.
    rate: f64,
    /// Most bytes the bucket holds.
    burst: f64,
    state: Mutex<BucketState>,
}

#[derive(Debug)]
struct BucketState {
    /// Bytes available to spend.
    tokens: f64,
    /// When the tokens were last refilled.
    last: Instant,
}

impl ByteBucket {
    fn new(bandwidth: ReadableSize) -> Option<Self> {
        let rate = bandwidth.as_bytes();
        if rate == 0 {
            return None;
        }

        let burst = rate.max(PACED_PRELOAD_CHUNK as u64);
        Some(Self {
            rate: rate as f64,
            burst: burst as f64,
            state: Mutex::new(BucketState {
                tokens: burst as f64,
                last: Instant::now(),
            }),
        })
    }

    /// Spends `bytes` tokens, waiting until the bucket holds them.
    async fn acquire(&self, bytes: u64) {
        // A read never exceeds the bucket, so each wait below makes progress.
        let bytes = (bytes as f64).min(self.burst);
        loop {
            let wait = {
                let mut state = self.state.lock().await;
                let now = Instant::now();
                let refilled = now.duration_since(state.last).as_secs_f64() * self.rate;
                state.last = now;
                state.tokens = (state.tokens + refilled).min(self.burst);
                if state.tokens >= bytes {
                    state.tokens -= bytes;
                    return;
                }

                Duration::from_secs_f64((bytes - state.tokens) / self.rate)
            };
            // Sleep without the lock so other preloads keep refilling the bucket.
            tokio::time::sleep(wait).await;
        }
    }
}

#[cfg(test)]
mod tests {
    use futures::poll;

    use super::*;

    fn limiter(concurrency: usize, bandwidth: ReadableSize) -> EditPreloadLimiter {
        EditPreloadLimiter::new(concurrency, bandwidth).unwrap()
    }

    #[test]
    fn test_zero_concurrency_disables_preloads() {
        assert!(EditPreloadLimiter::new(0, ReadableSize::mb(0)).is_none());
        assert!(EditPreloadLimiter::new(0, ReadableSize::mb(10)).is_none());
    }

    #[test]
    fn test_try_acquire_reports_busy_slots() {
        let limiter = limiter(2, ReadableSize::mb(0));
        let first = limiter.try_acquire().unwrap();
        let _second = limiter.try_acquire().unwrap();
        assert!(limiter.try_acquire().is_none());

        drop(first);
        assert!(limiter.try_acquire().is_some());
    }

    #[tokio::test]
    async fn test_acquire_waits_for_a_slot() {
        let limiter = limiter(1, ReadableSize::mb(0));
        let held = limiter.try_acquire().unwrap();
        let mut waiting = Box::pin(limiter.acquire());
        assert!(poll!(&mut waiting).is_pending());

        drop(held);
        assert!(waiting.await.is_some());
    }

    #[tokio::test(start_paused = true)]
    async fn test_paced_reads_follow_the_bandwidth() {
        // One MiB per second with a one MiB bucket: the first MiB is free and each later MiB
        // costs a second.
        let start = Instant::now();
        let permit = limiter(1, ReadableSize::mb(1)).acquire().await.unwrap();
        for _ in 0..4 {
            permit.pace(PACED_PRELOAD_CHUNK as u64).await;
        }

        assert!(start.elapsed() >= Duration::from_secs(3));
    }

    #[tokio::test(start_paused = true)]
    async fn test_unlimited_bandwidth_does_not_wait() {
        let start = Instant::now();
        let permit = limiter(1, ReadableSize::mb(0)).acquire().await.unwrap();
        for _ in 0..64 {
            permit.pace(PACED_PRELOAD_CHUNK as u64).await;
        }

        assert_eq!(Duration::ZERO, start.elapsed());
    }
}
