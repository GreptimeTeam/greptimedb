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
use std::num::NonZeroU16;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use common_cache::batch::BatchSender;
use futures::FutureExt;
use futures::channel::oneshot;
use futures::future::BoxFuture;
use snafu::OptionExt;
use tokio::sync::Semaphore;

use crate::cache::Initializer;
use crate::error::{self, Error, Result};

const BATCH_SIZE: usize = 128;

/// Returns one result per key in input order, or an error for the whole RPC.
pub(crate) type CrossRequestBatchInitializer<K, V> =
    Arc<dyn Fn(Vec<K>) -> BoxFuture<'static, Result<Vec<Result<Option<V>>>>> + Send + Sync>;

type BatchReply<V> = oneshot::Sender<Result<Option<V>>>;

struct State<K, V> {
    queue: VecDeque<(K, BatchReply<V>)>,
    workers: usize,
}

/// Only Moka's active initializers enqueue reads. Workers never access the cache.
pub(crate) struct CrossRequestBatchLoader<K, V> {
    point: Initializer<K, V>,
    batch: CrossRequestBatchInitializer<K, V>,
    state: Mutex<State<K, V>>,
    slots: Semaphore,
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
        concurrency: NonZeroU16,
    ) -> Arc<Self> {
        let concurrency = usize::from(concurrency.get());
        Arc::new(Self {
            point,
            batch,
            state: Mutex::new(State {
                queue: VecDeque::new(),
                workers: 0,
            }),
            slots: Semaphore::new(2 * BATCH_SIZE * concurrency),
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
            self.load_batch(keys, replies).await;
        } else {
            self.enqueue(keys.into_iter().zip(replies)).await;
        }
    }

    async fn enqueue(
        self: &Arc<Self>,
        mut requests: impl ExactSizeIterator<Item = (K, BatchReply<V>)>,
    ) {
        while requests.len() > 0 {
            let count = requests.len().min(BATCH_SIZE);
            // The semaphore is private and never closed.
            let Ok(permits) = self.slots.acquire_many(count as u32).await else {
                return;
            };
            let mut state = self.state();
            state.queue.extend(requests.by_ref().take(count));
            permits.forget();
            if state.workers < self.concurrency {
                state.workers += 1;
                common_runtime::spawn_global(self.clone().drain());
            }
        }
    }

    async fn drain(self: Arc<Self>) {
        loop {
            let (keys, replies): (Vec<_>, Vec<_>) = {
                let mut state = self.state();
                let count = state.queue.len().min(BATCH_SIZE);
                if count == 0 {
                    state.workers -= 1;
                    return;
                }
                self.slots.add_permits(count);
                state
                    .queue
                    .drain(..count)
                    .filter(|(_, reply)| !reply.is_canceled())
                    .unzip()
            };
            if !keys.is_empty() {
                self.load_batch(keys, replies).await;
            }
        }
    }

    async fn load_batch(&self, keys: Vec<K>, replies: Vec<BatchReply<V>>) {
        let load = async {
            if let [key] = keys.as_slice() {
                Ok(vec![(self.point)(key).await])
            } else {
                (self.batch)(keys).await
            }
        };
        // A panicking initializer must not strand the worker slot or its waiters.
        let result = std::panic::AssertUnwindSafe(load)
            .catch_unwind()
            .await
            .unwrap_or_else(|_| {
                error::UnexpectedSnafu {
                    err_msg: "Cache batch initializer panicked",
                }
                .fail()
            });
        match result {
            Ok(values) => {
                for (reply, value) in replies.into_iter().zip(values) {
                    let _ = reply.send(value);
                }
            }
            Err(err) => {
                let source = Arc::new(err);
                for reply in replies {
                    let _ = reply.send(Err(Error::GetCache {
                        source: source.clone(),
                    }));
                }
            }
        }
    }
}
