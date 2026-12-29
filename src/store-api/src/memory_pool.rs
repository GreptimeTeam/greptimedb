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

//! The query memory pool used when no limit is configured.

use std::fmt;
use std::sync::atomic::{AtomicUsize, Ordering};

use datafusion_common::Result as DfResult;
use datafusion_execution::memory_pool::{
    MemoryLimit, MemoryPool, MemoryReservation, UnboundedMemoryPool, human_readable_size,
};

/// Number of counters a process-wide total is spread over.
pub const STRIPES: usize = 64;

/// The counter the current thread updates, below [`STRIPES`].
pub fn thread_stripe() -> usize {
    static NEXT: AtomicUsize = AtomicUsize::new(0);
    thread_local! {
        static INDEX: usize = NEXT.fetch_add(1, Ordering::Relaxed) % STRIPES;
    }
    INDEX.with(|index| *index)
}

/// Aligned so that neighbouring counters do not share a cache line.
#[derive(Debug, Default)]
#[repr(align(128))]
struct Stripe(AtomicUsize);

/// DataFusion's `UnboundedMemoryPool` with the usage spread over one counter per thread.
///
/// Scans and PromQL operators adjust reservations several times per series, so a single counter
/// is written by every worker thread in the process.
#[derive(Debug)]
pub struct StripedUnboundedPool {
    /// Each wraps on its own, as memory can be released on another thread than reserved it. Only
    /// their wrapping sum is meaningful.
    stripes: [Stripe; STRIPES],
}

impl Default for StripedUnboundedPool {
    fn default() -> Self {
        Self {
            stripes: std::array::from_fn(|_| Stripe::default()),
        }
    }
}

impl StripedUnboundedPool {
    fn stripe(&self) -> &AtomicUsize {
        &self.stripes[thread_stripe()].0
    }
}

impl fmt::Display for StripedUnboundedPool {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "{}(used: {})",
            self.name(),
            human_readable_size(self.reserved())
        )
    }
}

impl MemoryPool for StripedUnboundedPool {
    fn name(&self) -> &str {
        "unbounded"
    }

    fn grow(&self, _reservation: &MemoryReservation, additional: usize) {
        self.stripe().fetch_add(additional, Ordering::Relaxed);
    }

    fn shrink(&self, _reservation: &MemoryReservation, shrink: usize) {
        self.stripe().fetch_sub(shrink, Ordering::Relaxed);
    }

    fn try_grow(&self, reservation: &MemoryReservation, additional: usize) -> DfResult<()> {
        self.grow(reservation, additional);
        Ok(())
    }

    /// Not a snapshot of one moment while other threads reserve. A release seen without its
    /// reservation would make the sum negative, which reads as nothing reserved.
    fn reserved(&self) -> usize {
        let sum = self.stripes.iter().fold(0usize, |sum, stripe| {
            sum.wrapping_add(stripe.0.load(Ordering::Relaxed))
        });
        (sum as isize).max(0) as usize
    }

    fn memory_limit(&self) -> MemoryLimit {
        MemoryLimit::Infinite
    }
}

/// Whether `pool` never refuses a reservation.
///
/// Checks the type, as a wrapper can report an infinite limit and still enforce a parent budget.
pub fn is_unbounded(pool: &dyn MemoryPool) -> bool {
    pool.is::<UnboundedMemoryPool>() || pool.is::<StripedUnboundedPool>()
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use datafusion_execution::memory_pool::MemoryConsumer;

    use super::*;

    #[test]
    fn counts_memory_released_on_another_thread() {
        let pool: Arc<dyn MemoryPool> = Arc::new(StripedUnboundedPool::default());
        let reservation = MemoryConsumer::new("test").register(&pool);
        reservation.try_grow(100).unwrap();
        let moved = reservation.split(60);
        std::thread::spawn(move || drop(moved)).join().unwrap();
        assert_eq!(pool.reserved(), 40);
        drop(reservation);
        assert_eq!(pool.reserved(), 0);
    }
}
