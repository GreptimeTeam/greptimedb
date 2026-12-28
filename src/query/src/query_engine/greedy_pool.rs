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

//! The first-come-first-served limit of the query memory pool.

use std::fmt;
use std::sync::Mutex;
use std::sync::atomic::{AtomicUsize, Ordering};

use datafusion::common::resources_datafusion_err;
use datafusion::error::Result as DfResult;
use datafusion::execution::memory_pool::{
    MemoryLimit, MemoryPool, MemoryReservation, human_readable_size,
};
use store_api::memory_pool::{STRIPES, thread_stripe};

const MAX_BATCH: usize = 256 * 1024;

/// Bytes charged to the pool that no reservation holds, at most two batches.
///
/// Aligned so that neighbouring stocks do not share a cache line.
#[derive(Debug, Default)]
#[repr(align(128))]
struct Stock(AtomicUsize);

impl Stock {
    /// Neither gives nor accepts bytes.
    const CLOSED: usize = usize::MAX;

    fn held(&self) -> usize {
        match self.0.load(Ordering::Acquire) {
            Self::CLOSED => 0,
            held => held,
        }
    }

    /// Adds bytes that are already charged and returns those the caller has to give back to the
    /// total. More than two batches are cut to one in the same update, because threads can share
    /// a stock and would otherwise see a release of any size.
    ///
    /// `Release` pairs with the `Acquire` in the methods that take bytes, so that returning them
    /// to the total is ordered after charging them.
    fn put(&self, bytes: usize, batch: usize) -> usize {
        self.0
            .try_update(Ordering::AcqRel, Ordering::Relaxed, |held| {
                if held == Self::CLOSED {
                    return None;
                }
                let total = held + bytes;
                Some(if total > 2 * batch { batch } else { total })
            })
            .map_or(bytes, |held| {
                let total = held + bytes;
                if total > 2 * batch { total - batch } else { 0 }
            })
    }

    fn take(&self, bytes: usize) -> bool {
        self.0
            .try_update(Ordering::Acquire, Ordering::Relaxed, |held| {
                (held != Self::CLOSED).then(|| held.checked_sub(bytes))?
            })
            .is_ok()
    }

    /// Returns the bytes it held.
    fn close(&self) -> usize {
        self.0
            .try_update(Ordering::Acquire, Ordering::Relaxed, |held| {
                (held != Self::CLOSED).then_some(Self::CLOSED)
            })
            .unwrap_or(0)
    }

    fn is_closed(&self) -> bool {
        self.0.load(Ordering::Relaxed) == Self::CLOSED
    }

    fn reopen(&self) {
        let _ = self
            .0
            .compare_exchange(Self::CLOSED, 0, Ordering::Relaxed, Ordering::Relaxed);
    }
}

/// DataFusion's `GreedyMemoryPool`, with most reservations served from a stock per thread.
///
/// Scans and PromQL operators adjust reservations several times per series, so a single counter
/// is written by every worker thread in the process. Here a thread charges the total in batches
/// and keeps the rest as stock. All stocks are returned to the total before a reservation is
/// refused. Bytes that another thread is moving between the total and its stock at that moment
/// cannot be returned, so a reservation that fits can still be refused close to the limit.
#[derive(Debug)]
pub(crate) struct StockedGreedyPool {
    limit: usize,
    /// Bytes held by reservations and stocks.
    charged: AtomicUsize,
    /// Zero for a small limit, which is then counted like in `GreedyMemoryPool`.
    batch: usize,
    stocks: [Stock; STRIPES],
    /// Held while stocks are closed or reopened.
    closing: Mutex<()>,
}

impl StockedGreedyPool {
    pub(crate) fn new(limit: usize) -> Self {
        Self {
            limit,
            charged: AtomicUsize::new(0),
            // A stock holds up to two batches, so all of them hold at most an eighth of the limit.
            batch: (limit / (16 * STRIPES)).min(MAX_BATCH),
            stocks: std::array::from_fn(|_| Stock::default()),
            closing: Mutex::new(()),
        }
    }

    /// Above this total the pool stops filling stocks, so that the last bytes stay available to
    /// every thread.
    fn stock_limit(&self) -> usize {
        self.limit - self.limit / 8
    }

    /// Fails with the total that left no room for `bytes`.
    fn charge(&self, bytes: usize, limit: usize) -> Result<(), usize> {
        self.charged
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |charged| {
                charged.checked_add(bytes).filter(|total| *total <= limit)
            })
            .map(|_| ())
    }

    /// Puts bytes that are already charged into `stock`. What it does not accept goes back to the
    /// total.
    fn fill(&self, stock: &Stock, bytes: usize) {
        let excess = stock.put(bytes, self.batch);
        if excess > 0 {
            self.charged.fetch_sub(excess, Ordering::Relaxed);
        }
    }

    /// Returns all stocks to the total and closes them. The caller holds `closing`.
    fn close_stocks(&self) {
        let returned = self.stocks.iter().map(|stock| stock.close()).sum();
        self.charged.fetch_sub(returned, Ordering::Relaxed);
    }

    /// Reopens a closed stock once the total is low enough to fill it.
    fn reopen(&self, stock: &Stock) {
        let low = || self.charged.load(Ordering::Relaxed) <= self.stock_limit();
        if !low() {
            return;
        }
        let _closing = self.closing.lock().unwrap();
        // Checked under the lock: a `grow` over the limit that this does not see closes the stock
        // again afterwards.
        if low() {
            stock.reopen();
        }
    }

    /// Charges `bytes` with all stocks closed, so that none of the total is held by them.
    fn close_and_charge(&self, bytes: usize) -> Result<(), usize> {
        let _closing = self.closing.lock().unwrap();
        self.close_stocks();
        self.charge(bytes, self.limit)
    }
}

impl fmt::Display for StockedGreedyPool {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "{}(used: {}, pool_size: {})",
            self.name(),
            human_readable_size(self.reserved()),
            human_readable_size(self.limit)
        )
    }
}

impl MemoryPool for StockedGreedyPool {
    fn name(&self) -> &str {
        "greedy"
    }

    fn grow(&self, _reservation: &MemoryReservation, additional: usize) {
        if self.stocks[thread_stripe()].take(additional) {
            return;
        }
        let charged = self.charged.fetch_add(additional, Ordering::Relaxed);
        // Over the limit nothing may be granted, not even from a stock. Closing them also stops
        // threads that passed the check of the total before and have yet to fill their stock.
        if self.batch > 0 && charged.saturating_add(additional) > self.limit {
            let _closing = self.closing.lock().unwrap();
            self.close_stocks();
        }
    }

    fn shrink(&self, _reservation: &MemoryReservation, shrink: usize) {
        if self.batch == 0 || self.charged.load(Ordering::Relaxed) > self.stock_limit() {
            self.charged.fetch_sub(shrink, Ordering::Relaxed);
            return;
        }
        self.fill(&self.stocks[thread_stripe()], shrink);
    }

    fn try_grow(&self, reservation: &MemoryReservation, additional: usize) -> DfResult<()> {
        let stock = &self.stocks[thread_stripe()];
        if stock.take(additional) {
            return Ok(());
        }
        if stock.is_closed() {
            self.reopen(stock);
        }
        // A larger request would leave the current stock unused and add another batch to it.
        if additional <= self.batch
            && self
                .charge(additional + self.batch, self.stock_limit())
                .is_ok()
        {
            self.fill(stock, self.batch);
            return Ok(());
        }
        if self.charge(additional, self.limit).is_ok() {
            return Ok(());
        }
        let Err(charged) = self.close_and_charge(additional) else {
            return Ok(());
        };
        Err(resources_datafusion_err!(
            "Failed to allocate additional {} for {} with {} already allocated for this reservation - {} remain available for the total memory pool: {}",
            human_readable_size(additional),
            reservation.consumer().name(),
            human_readable_size(reservation.size()),
            human_readable_size(self.limit.saturating_sub(charged)),
            self
        ))
    }

    /// Not a snapshot of one moment while other threads reserve.
    fn reserved(&self) -> usize {
        let stocked = self.stocks.iter().map(|stock| stock.held()).sum();
        self.charged.load(Ordering::Relaxed).saturating_sub(stocked)
    }

    fn memory_limit(&self) -> MemoryLimit {
        MemoryLimit::Finite(self.limit)
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::AtomicBool;
    use std::sync::{Arc, Barrier};

    use datafusion::execution::memory_pool::MemoryConsumer;

    use super::*;

    const LIMIT: usize = 64 << 20;

    /// Threads can share a stock. One of them must not get to see a large release before it is
    /// capped.
    #[test]
    fn large_release_is_never_available_from_a_stock() {
        const ROUNDS: usize = 200_000;
        let pool = StockedGreedyPool::new(LIMIT);
        let stock = &pool.stocks[0];
        let done = AtomicBool::new(false);
        let barrier = Barrier::new(2);
        let taken = std::thread::scope(|scope| {
            let taker = scope.spawn(|| {
                let mut taken = 0;
                barrier.wait();
                while !done.load(Ordering::Relaxed) {
                    taken += usize::from(stock.take(2 * pool.batch + 1));
                }
                taken
            });
            barrier.wait();
            for _ in 0..ROUNDS {
                pool.charged.fetch_add(LIMIT / 2, Ordering::Relaxed);
                pool.fill(stock, LIMIT / 2);
            }
            done.store(true, Ordering::Relaxed);
            taker.join().unwrap()
        });
        assert_eq!(0, taken);
        pool.close_stocks();
        assert_eq!(0, pool.charged.load(Ordering::Relaxed));
    }

    #[test]
    fn stocks_of_other_threads_do_not_cost_a_reservation_memory() {
        let pool: Arc<dyn MemoryPool> = Arc::new(StockedGreedyPool::new(LIMIT));
        std::thread::scope(|scope| {
            for _ in 0..STRIPES {
                scope.spawn(|| {
                    let reservation = MemoryConsumer::new("stock").register(&pool);
                    reservation.try_grow(100).unwrap();
                });
            }
        });
        assert_eq!(0, pool.reserved());

        let reservation = MemoryConsumer::new("all").register(&pool);
        reservation.try_grow(LIMIT).unwrap();
        assert_eq!(LIMIT, pool.reserved());
        reservation.try_grow(1).unwrap_err();
        reservation.shrink(1);
        reservation.try_grow(1).unwrap();
        drop(reservation);
        assert_eq!(0, pool.reserved());
    }

    /// All requests of a round fit, but the last ones only with the bytes held as stock.
    #[test]
    fn concurrent_reservations_that_fit_are_granted() {
        const THREADS: usize = 8;
        const ROUNDS: usize = 2000;
        const BYTES: usize = 128 << 10;
        let pool: Arc<dyn MemoryPool> = Arc::new(StockedGreedyPool::new(LIMIT));
        let refused = AtomicUsize::new(0);
        let barrier = Barrier::new(THREADS + 1);
        std::thread::scope(|scope| {
            for _ in 0..THREADS {
                scope.spawn(|| {
                    let reservation = MemoryConsumer::new("fits").register(&pool);
                    for _ in 0..ROUNDS {
                        // Leaves a stock behind.
                        reservation.try_grow(1).unwrap();
                        reservation.free();
                        barrier.wait();
                        barrier.wait();
                        if reservation.try_grow(BYTES).is_err() {
                            refused.fetch_add(1, Ordering::Relaxed);
                        }
                        barrier.wait();
                        // Before the rest is freed, so that it does not end up in the stock.
                        reservation.free();
                        barrier.wait();
                        barrier.wait();
                    }
                });
            }
            let rest = MemoryConsumer::new("rest").register(&pool);
            for _ in 0..ROUNDS {
                barrier.wait();
                rest.grow(LIMIT - THREADS * BYTES);
                barrier.wait();
                barrier.wait();
                barrier.wait();
                rest.free();
                barrier.wait();
            }
        });
        assert_eq!(0, refused.load(Ordering::Relaxed));
        assert_eq!(0, pool.reserved());
    }

    #[test]
    fn stocks_grant_nothing_over_the_limit() {
        let pool: Arc<dyn MemoryPool> = Arc::new(StockedGreedyPool::new(LIMIT));
        let reservation = MemoryConsumer::new("small").register(&pool);
        reservation.try_grow(1).unwrap();
        let forced = MemoryConsumer::new("forced").register(&pool);
        forced.grow(LIMIT);
        assert_eq!(LIMIT + 1, pool.reserved());
        reservation.try_grow(1).unwrap_err();
        drop(forced);
        reservation.try_grow(1).unwrap();
        drop(reservation);
        assert_eq!(0, pool.reserved());
    }

    /// A thread charges a batch, and before it fills its stock another one goes over the limit.
    #[test]
    fn late_refill_grants_nothing_over_the_limit() {
        let pool = Arc::new(StockedGreedyPool::new(LIMIT));
        let dyn_pool: Arc<dyn MemoryPool> = pool.clone();
        let stock = &pool.stocks[thread_stripe()];
        pool.charge(pool.batch, pool.stock_limit()).unwrap();
        let forced = MemoryConsumer::new("forced").register(&dyn_pool);
        forced.grow(LIMIT);
        pool.fill(stock, pool.batch);
        assert_eq!(LIMIT, pool.charged.load(Ordering::Relaxed));

        let reservation = MemoryConsumer::new("small").register(&dyn_pool);
        reservation.try_grow(1).unwrap_err();
        // Stocks are used again once the total is low enough.
        drop(forced);
        reservation.try_grow(1).unwrap();
        assert_eq!(pool.batch, stock.held());
    }

    /// The threads together ask for more than the limit, so they keep filling, closing and
    /// being refused.
    #[test]
    fn concurrent_reservations_stay_within_the_limit() {
        const THREADS: usize = 8;
        let pool: Arc<dyn MemoryPool> = Arc::new(StockedGreedyPool::new(LIMIT));
        let held = AtomicUsize::new(0);
        let refused = AtomicUsize::new(0);
        let barrier = Barrier::new(THREADS);
        std::thread::scope(|scope| {
            for thread in 0..THREADS {
                let (pool, held, refused, barrier) = (&pool, &held, &refused, &barrier);
                scope.spawn(move || {
                    let reservation = MemoryConsumer::new("limit").register(pool);
                    barrier.wait();
                    for round in 0..20_000 {
                        let bytes = (round * 7919 + thread * 104_729) % (LIMIT / 64);
                        if reservation.try_grow(bytes).is_ok() {
                            let total = held.fetch_add(bytes, Ordering::SeqCst) + bytes;
                            assert!(total <= LIMIT, "{total}");
                        } else {
                            refused.fetch_add(1, Ordering::Relaxed);
                            let size = reservation.size();
                            held.fetch_sub(size, Ordering::SeqCst);
                            reservation.free();
                        }
                    }
                    held.fetch_sub(reservation.size(), Ordering::SeqCst);
                });
            }
        });
        assert!(refused.load(Ordering::Relaxed) > 0);
        assert_eq!(0, pool.reserved());
        // Nothing leaked: the whole limit is available again.
        let reservation = MemoryConsumer::new("all").register(&pool);
        reservation.try_grow(LIMIT).unwrap();
    }
}
