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

use std::collections::{HashMap, VecDeque};
use std::hash::Hash;
use std::num::NonZeroU16;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use futures::FutureExt;
use futures::future::try_join_all;
use snafu::{OptionExt, ResultExt};
use tokio::sync::{Semaphore, watch};

use crate::cache::container::{BatchInitializer, CacheLoader};
use crate::error::{self, Error, Result};

const BATCH_SIZE: usize = 128;

type Reply<V> = Option<std::result::Result<Option<V>, Arc<Error>>>;

struct State<K, V> {
    pending: HashMap<K, watch::Sender<Reply<V>>>,
    queue: VecDeque<(K, watch::Sender<Reply<V>>)>,
    workers: usize,
}

/// The map holds only unfinished work. Moka owns all values and serializes
/// publication with invalidation, including for keys that hit while queued.
pub(super) struct SharedBatchLoader<K, V> {
    loader: Arc<CacheLoader<K, V>>,
    init: BatchInitializer<K, V>,
    state: Mutex<State<K, V>>,
    slots: Semaphore,
    concurrency: usize,
}

impl<K, V> SharedBatchLoader<K, V>
where
    K: Clone + Eq + Hash + Send + Sync + 'static,
    V: Clone + Send + Sync + 'static,
{
    pub(super) fn new(
        loader: Arc<CacheLoader<K, V>>,
        init: BatchInitializer<K, V>,
        concurrency: NonZeroU16,
    ) -> Arc<Self> {
        let concurrency = usize::from(concurrency.get());
        Arc::new(Self {
            loader,
            init,
            state: Mutex::new(State {
                pending: HashMap::new(),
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

    pub(super) fn clear(&self) {
        self.state().pending.clear();
    }

    pub(super) fn invalidate(&self, key: &K) {
        self.state().pending.remove(key);
    }

    pub(super) async fn load(
        self: &Arc<Self>,
        keys: &[K],
        indices: &[usize],
        values: &mut [Option<V>],
    ) -> Result<()> {
        let mut replies = Vec::with_capacity(indices.len());
        for chunk in indices.chunks(BATCH_SIZE) {
            let mut misses = Vec::new();
            {
                let state = self.state();
                for &index in chunk {
                    let key = &keys[index];
                    if let Some(tx) = state.pending.get(key) {
                        replies.push((index, tx.subscribe()));
                    } else {
                        misses.push((index, key));
                    }
                }
            }
            if misses.is_empty() {
                continue;
            }
            let mut permits = self
                .slots
                .acquire_many(misses.len() as u32)
                .await
                .ok()
                .context(error::UnexpectedSnafu {
                    err_msg: "Cache batch queue closed",
                })?;
            let mut state = self.state();
            let mut added = 0;
            for (index, key) in misses {
                let receiver = if let Some(tx) = state.pending.get(key) {
                    tx.subscribe()
                } else {
                    let (tx, rx) = watch::channel(None);
                    state.pending.insert(key.clone(), tx.clone());
                    state.queue.push_back((key.clone(), tx));
                    added += 1;
                    rx
                };
                replies.push((index, receiver));
            }
            // Only new keys occupy slots, until a worker takes them.
            if let Some(queued) = permits.split(added) {
                queued.forget();
            }
            if added > 0 && state.workers < self.concurrency {
                state.workers += 1;
                common_runtime::spawn_global(self.clone().drain());
            }
        }
        for (index, value) in try_join_all(replies.into_iter().map(|(index, mut rx)| async move {
            rx.changed().await.ok().context(error::UnexpectedSnafu {
                err_msg: "Cache batch reply dropped",
            })?;
            let value = rx
                .borrow()
                .clone()
                .context(error::UnexpectedSnafu {
                    err_msg: "Cache batch reply missing",
                })?
                .context(error::GetCacheSnafu)?;
            Ok::<_, Error>((index, value))
        }))
        .await?
        {
            values[index] = value;
        }
        Ok(())
    }

    async fn drain(self: Arc<Self>) {
        loop {
            let (keys, senders): (Vec<_>, Vec<_>) = {
                let mut state = self.state();
                let count = state.queue.len().min(BATCH_SIZE);
                if count == 0 {
                    state.workers -= 1;
                    return;
                }
                self.slots.add_permits(count);
                state.queue.drain(..count).unzip()
            };
            let mut values = vec![None; keys.len()];
            let load = async {
                if let [key] = keys.as_slice() {
                    values[0] = self
                        .loader
                        .get_by_ref_with(key, self.loader.initializer.clone())
                        .await?;
                    Ok(())
                } else {
                    self.loader
                        .load_batch(&keys, 0..keys.len(), &self.init, &mut values)
                        .await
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
                })
                .map_err(Arc::new);
            let mut state = self.state();
            for ((key, tx), value) in keys.into_iter().zip(senders).zip(values) {
                // A post-invalidation reader may already own a new load.
                if state
                    .pending
                    .get(&key)
                    .is_some_and(|current| current.same_channel(&tx))
                {
                    state.pending.remove(&key);
                }
                let _ = tx.send(Some(result.clone().map(|()| value)));
            }
        }
    }
}
