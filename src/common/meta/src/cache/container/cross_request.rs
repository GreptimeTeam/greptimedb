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

//! Batches ready cache misses across callers without a collection timer.

use std::collections::VecDeque;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use common_cache::batch::BatchSender;
use futures::FutureExt;
use futures::channel::oneshot;
use futures::future::BoxFuture;
use snafu::OptionExt;
use tokio::sync::Notify;
use tokio::time::{Instant, sleep_until};

use crate::cache::Initializer;
use crate::cache::container::concurrency::{Action, BatchConcurrency, Expansion};
use crate::error::{self, Error, Result};

const BATCH_SIZE: usize = 128;

/// Returns one result per key in input order, or an error for the whole RPC.
pub(crate) type CrossRequestBatchInitializer<K, V> =
    Arc<dyn Fn(Vec<K>) -> BoxFuture<'static, Result<Vec<Result<Option<V>>>>> + Send + Sync>;

type BatchReply<V> = oneshot::Sender<Result<Option<V>>>;

struct State<K, V> {
    queue: VecDeque<(K, BatchReply<V>)>,
    workers: usize,
    expansion: Option<Expansion>,
}

/// Only Moka's active initializers enqueue reads. Workers never access the cache.
pub(crate) struct CrossRequestBatchLoader<K, V> {
    point: Initializer<K, V>,
    batch: CrossRequestBatchInitializer<K, V>,
    state: Mutex<State<K, V>>,
    space: Notify,
    capacity: usize,
    concurrency: usize,
}

// Reserve one worker slot for an uncontended read. If it is
// cancelled, queued reads must still make progress even at concurrency one.
struct InlineReadGuard<'a, K: Send + 'static, V: Send + 'static>(
    &'a Arc<CrossRequestBatchLoader<K, V>>,
);

impl<K: Send + 'static, V: Send + 'static> Drop for InlineReadGuard<'_, K, V> {
    fn drop(&mut self) {
        let mut state = self.0.state();
        if state.queue.is_empty() {
            state.workers -= 1;
        } else {
            common_runtime::spawn_global(self.0.clone().drain());
        }
    }
}

impl<K: Send + 'static, V: Send + 'static> CrossRequestBatchLoader<K, V> {
    /// Bounds backend concurrency and queued keys for this cache.
    pub(crate) fn new(
        point: Initializer<K, V>,
        batch: CrossRequestBatchInitializer<K, V>,
        concurrency: BatchConcurrency,
    ) -> Arc<Self> {
        let (concurrency, expansion) = concurrency.split();
        Arc::new(Self {
            point,
            batch,
            state: Mutex::new(State {
                queue: VecDeque::new(),
                workers: 0,
                expansion,
            }),
            space: Notify::new(),
            capacity: 2 * BATCH_SIZE * concurrency,
            concurrency,
        })
    }

    fn state(&self) -> MutexGuard<'_, State<K, V>> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn try_start_inline_read(self: &Arc<Self>) -> Option<InlineReadGuard<'_, K, V>> {
        let mut state = self.state();
        if state.workers != 0 {
            return None;
        }
        state.workers = 1;
        Some(InlineReadGuard(self))
    }

    /// Loads one key inline when idle or joins the shared queue.
    pub(crate) async fn load(self: &Arc<Self>, key: &K) -> Result<Option<V>>
    where
        K: Clone + Sync,
    {
        if let Some(_read) = self.try_start_inline_read() {
            return (self.point)(key).await;
        }
        let (reply, receiver) = oneshot::channel();
        self.enqueue(std::iter::once((key.clone(), reply))).await;
        receiver.await.ok().context(error::UnexpectedSnafu {
            err_msg: "Cache batch reply dropped",
        })?
    }

    /// Forwards misses elected by Moka to the caller's batch.
    pub(crate) fn queued_initializer(
        requests: BatchSender<K, Result<Option<V>>>,
    ) -> Initializer<K, V>
    where
        K: Clone + Sync,
    {
        Arc::new(move |key| {
            let requests = requests.clone();
            Box::pin(async move {
                requests
                    .request(key.clone())
                    .await
                    .context(error::UnexpectedSnafu {
                        err_msg: "Cache batch reply dropped",
                    })?
            })
        })
    }

    /// Dispatches one caller's ready misses and replies in key order.
    pub(crate) async fn submit(self: &Arc<Self>, keys: Vec<K>, replies: Vec<BatchReply<V>>) {
        if keys.len() <= BATCH_SIZE
            && let Some(_read) = self.try_start_inline_read()
        {
            let _ = self.load_batch(keys, replies).await;
        } else {
            self.enqueue(keys.into_iter().zip(replies)).await;
        }
    }

    // A paused caller must not reserve queue space. Registration and the
    // capacity check share the lock so a concurrent drain cannot skip a waiter.
    async fn wait_for_space(&self) -> MutexGuard<'_, State<K, V>> {
        loop {
            let space = {
                let state = self.state();
                if state.queue.len() < self.capacity {
                    return state;
                }
                self.space.notified()
            };
            space.await;
        }
    }

    async fn enqueue(
        self: &Arc<Self>,
        mut requests: impl ExactSizeIterator<Item = (K, BatchReply<V>)>,
    ) {
        while requests.len() > 0 {
            let mut state = self.wait_for_space().await;
            let before = state.queue.len();
            // Large requests make progress even when only a few slots are free.
            let count = requests.len().min(BATCH_SIZE).min(self.capacity - before);
            state.queue.extend(requests.by_ref().take(count));
            if state.workers < self.concurrency {
                state.workers += 1;
                common_runtime::spawn_global(self.clone().drain());
                continue;
            }
            self.watch_if_needed(&mut state);
        }
    }

    fn watch_if_needed(self: &Arc<Self>, state: &mut State<K, V>) {
        if let Some(policy) = &mut state.expansion
            && policy.enqueue(state.workers, Instant::now())
        {
            common_runtime::spawn_global(self.clone().watch_queue());
        }
    }

    fn next_action(&self) -> Action {
        let mut state = self.state();
        let workers = state.workers;
        let Some(policy) = state.expansion.as_mut() else {
            return Action::Stop;
        };
        let action = policy.poll(workers, Instant::now());
        if matches!(action, Action::Probe) {
            state.workers += 1;
        }
        action
    }

    async fn watch_queue(self: Arc<Self>) {
        loop {
            match self.next_action() {
                Action::Stop => return,
                Action::SleepUntil(deadline) => sleep_until(deadline).await,
                Action::Probe => {
                    common_runtime::spawn_global(self.clone().probe());
                }
            }
        }
    }

    /// Claims a batch of live replies or releases an idle worker.
    fn take_batch(&self, limit: usize) -> Option<(Vec<K>, Vec<BatchReply<V>>)> {
        let mut state = self.state();
        let notify = state.queue.len() == self.capacity;
        let mut keys = Vec::new();
        let mut replies = Vec::new();
        while keys.len() < limit {
            let Some((key, reply)) = state.queue.pop_front() else {
                break;
            };
            if !reply.is_canceled() {
                keys.push(key);
                replies.push(reply);
            }
        }
        let pending = !state.queue.is_empty();
        if let Some(policy) = state.expansion.as_mut() {
            policy.dispatched(pending, Instant::now());
        }
        if keys.is_empty() {
            state.workers -= 1;
        }
        drop(state);
        if notify {
            self.space.notify_waiters();
        }
        (!keys.is_empty()).then_some((keys, replies))
    }

    /// Reads a single real miss before allowing an overflow worker to batch.
    async fn probe(self: Arc<Self>) {
        let Some((keys, replies)) = self.take_batch(1) else {
            return;
        };
        if self.load_batch(keys, replies).await || self.retain_after_failure() {
            self.drain().await;
        }
    }

    /// Preserves the base worker count if other workers left during the probe.
    fn retain_after_failure(self: &Arc<Self>) -> bool {
        let mut state = self.state();
        if let Some(policy) = state.expansion.as_mut() {
            policy.failed(Instant::now());
        }
        if state.workers <= self.concurrency && !state.queue.is_empty() {
            return true;
        }
        state.workers -= 1;
        // At the ceiling the watcher stops. A failed probe can reopen a
        // slot even if no new caller arrives to restart it.
        if !state.queue.is_empty() {
            self.watch_if_needed(&mut state);
        }
        false
    }

    async fn drain(self: Arc<Self>) {
        while let Some((keys, replies)) = self.take_batch(BATCH_SIZE) {
            self.load_batch(keys, replies).await;
        }
    }

    async fn load_batch(&self, keys: Vec<K>, mut replies: Vec<BatchReply<V>>) -> bool {
        let load = async {
            if let [key] = keys.as_slice() {
                Ok(vec![(self.point)(key).await])
            } else {
                (self.batch)(keys).await
            }
        };
        // A shared read remains useful until the last receiver leaves.
        let cancelled = async {
            for reply in &mut replies {
                reply.cancellation().await;
            }
        };
        // A panicking initializer must not strand the worker slot or its waiters.
        let result = tokio::select! {
            biased;
            result = std::panic::AssertUnwindSafe(load).catch_unwind() => result,
            _ = cancelled => return false,
        }
        .unwrap_or_else(|_| {
            error::UnexpectedSnafu {
                err_msg: "Cache batch initializer panicked",
            }
            .fail()
        });
        // A missing key still confirms that the backend answered the probe.
        let ok = matches!(
            result.as_deref(),
            Ok([Ok(_) | Err(Error::ValueNotExist { .. })])
        );
        match result {
            Ok(values) => {
                for (reply, value) in replies.into_iter().zip(values) {
                    let _ = reply.send(value);
                }
            }
            Err(err) => {
                let error = Arc::new(err);
                for reply in replies {
                    let _ = reply.send(Err(Error::GetCache {
                        error: error.clone(),
                    }));
                }
            }
        }
        ok
    }
}
