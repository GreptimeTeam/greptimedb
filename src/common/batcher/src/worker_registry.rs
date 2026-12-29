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

use std::future::Future;
use std::hash::Hash;
use std::time::Duration;

use dashmap::DashMap;
use dashmap::mapref::entry::Entry;
use tokio::sync::broadcast;
use tokio::sync::mpsc::{self, Receiver, Sender};

/// Registers worker senders by key, without owning workers or their execution.
///
/// Closed senders are replaced on lookup/creation. Cleanup checks channel
/// identity under the same lock as replacement, so an old worker cannot remove
/// a replacement registered under its key.
pub struct WorkerRegistry<K, T> {
    workers: DashMap<K, Sender<T>>,
}

impl<K: Eq + Hash, T> Default for WorkerRegistry<K, T> {
    fn default() -> Self {
        Self {
            workers: DashMap::new(),
        }
    }
}

impl<K: Eq + Hash, T> WorkerRegistry<K, T> {
    pub fn new() -> Self {
        Self::default()
    }

    /// Returns a live sender, if one is currently registered.
    /// The receiver can close after this method returns; callers must handle a
    /// failed send and retry worker lookup without discarding the unsent item.
    pub async fn get(&self, key: &K) -> Option<Sender<T>> {
        self.workers
            .get(key)
            .filter(|tx| !tx.is_closed())
            .map(|tx| tx.value().clone())
    }

    /// Returns the registered sender and, only when created, its receiver.
    ///
    /// Start the new worker before the next await so cancellation cannot leave
    /// a registered channel without a consumer. Existing channels retain their
    /// original capacity. New channel capacity must satisfy `mpsc::channel`.
    pub async fn get_or_create(&self, key: K, capacity: usize) -> (Sender<T>, Option<Receiver<T>>) {
        let mut receiver = None;
        let sender = self
            .get_or_insert_with(key, || {
                let (sender, rx) = mpsc::channel(capacity);
                receiver = Some(rx);
                sender
            })
            .await;
        (sender, receiver)
    }

    /// Reuses a live sender or atomically creates its replacement.
    ///
    /// `create` runs synchronously under the registry shard lock. It should only
    /// prepare the sender and capture any initialization state (such as the
    /// receiver) for the caller; start the worker after this method returns.
    /// Do not block or reenter the registry from `create`.
    pub async fn get_or_insert_with<F>(&self, key: K, create: F) -> Sender<T>
    where
        F: FnOnce() -> Sender<T>,
    {
        if let Some(tx) = self.get(&key).await {
            return tx;
        }

        match self.workers.entry(key) {
            Entry::Occupied(mut entry) => {
                if entry.get().is_closed() {
                    entry.insert(create());
                }
                entry.get().clone()
            }
            Entry::Vacant(entry) => entry.insert(create()).value().clone(),
        }
    }

    /// Enqueues an item, retrying with the original payload if a worker retires.
    /// The callback starts the worker synchronously so cancellation cannot strand its receiver.
    ///
    /// # Panics
    ///
    /// Panics when creating or replacing a worker if `capacity` is zero or exceeds
    /// [`tokio::sync::Semaphore::MAX_PERMITS`].
    pub async fn submit(
        &self,
        key: &K,
        capacity: usize,
        mut item: T,
        mut start: impl FnMut(Sender<T>, Receiver<T>),
    ) where
        K: Clone,
    {
        loop {
            let (tx, rx) = self.get_or_create(key.clone(), capacity).await;
            if let Some(rx) = rx {
                start(tx.clone(), rx);
            }
            match tx.send(item).await {
                Ok(()) => return,
                Err(err) => item = err.0,
            }
        }
    }

    /// Executes one batch at a time, taking up to the channel capacity without
    /// waiting for more items. Submissions during execution form the next batch.
    ///
    /// Signal shutdown after stopping submissions. A signal or a closed
    /// shutdown channel closes admission and drains accepted sends, including
    /// outstanding permits, without interrupting an executing batch.
    ///
    /// On idle expiry, reserving the whole channel excludes both queued items
    /// and outstanding send permits. Close it while holding the reservation so
    /// a replacement can never execute alongside a draining worker.
    pub async fn run_serial_worker<F, Fut>(
        &self,
        key: K,
        tx: Sender<T>,
        mut rx: Receiver<T>,
        idle_timeout: Duration,
        mut shutdown: broadcast::Receiver<()>,
        mut execute: F,
    ) where
        F: FnMut(Vec<T>) -> Fut,
        Fut: Future<Output = ()>,
    {
        let capacity = tx.max_capacity();
        loop {
            let mut batch = Vec::new();
            tokio::select! {
                biased;
                _ = shutdown.recv(), if !rx.is_closed() => rx.close(),
                count = rx.recv_many(&mut batch, capacity) => {
                    if count == 0 {
                        break;
                    }
                    execute(batch).await;
                }
                _ = tokio::time::sleep(idle_timeout), if !rx.is_closed() => {
                    if let Ok(_reservation) = tx.try_reserve_many(capacity) {
                        rx.close();
                        break;
                    }
                }
            }
        }
        self.remove_if_same(&key, &tx).await;
    }

    /// Removes the key only if it still points to this worker's channel.
    pub async fn remove_if_same(&self, key: &K, tx: &Sender<T>) -> bool {
        self.workers
            .remove_if(key, |_, current| current.same_channel(tx))
            .is_some()
    }

    /// Number of registered entries, including senders whose receivers closed.
    pub async fn len(&self) -> usize {
        self.workers.len()
    }

    pub async fn is_empty(&self) -> bool {
        self.workers.is_empty()
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;

    use tokio::sync::{Barrier, broadcast, mpsc};

    use crate::worker_registry::WorkerRegistry;

    #[tokio::test]
    async fn test_submit_retries_after_blocked_send_loses_receiver() {
        let workers = WorkerRegistry::new();
        let (old, receiver) = workers.get_or_create(1, 1).await;
        old.send(1).await.unwrap();
        let mut replacement = None;
        {
            let send = workers.submit(&1, 1, 2, |_, rx| replacement = Some(rx));
            tokio::pin!(send);
            assert!(futures::poll!(&mut send).is_pending());
            drop(receiver);
            send.await;
        }
        assert_eq!(replacement.unwrap().recv().await, Some(2));
        assert!(!workers.remove_if_same(&1, &old).await);
    }

    #[tokio::test]
    async fn test_live_lookup_uses_read_lock() {
        let registry = Arc::new(WorkerRegistry::<_, ()>::new());
        let (sender, _receiver) = registry.get_or_create(1, 1).await;
        let guard = registry.workers.get(&1).unwrap();
        let (result_tx, result_rx) = std::sync::mpsc::channel();
        let worker_registry = registry.clone();
        let runtime = tokio::runtime::Handle::current();
        let thread = std::thread::spawn(move || {
            let result = runtime.block_on(worker_registry.get_or_create(1, 1));
            let _ = result_tx.send(result);
        });
        // Release the read guard before joining, even if lookup needs a write lock.
        let result = result_rx.recv_timeout(std::time::Duration::from_secs(5));
        drop(guard);
        thread.join().unwrap();
        let (reused, receiver) = result.expect("live lookup must not wait for an exclusive lock");
        assert!(sender.same_channel(&reused));
        assert!(receiver.is_none());
    }

    #[tokio::test]
    async fn test_reuses_live_sender_and_returns_receiver_to_caller() {
        let registry = WorkerRegistry::new();
        assert!(registry.is_empty().await);
        assert!(registry.get(&1).await.is_none());
        let mut receiver = None;
        let first = registry
            .get_or_insert_with(1, || {
                let (tx, rx) = mpsc::channel(1);
                receiver = Some(rx);
                tx
            })
            .await;
        let second = registry
            .get_or_insert_with(1, || panic!("live worker must be reused"))
            .await;
        assert!(first.same_channel(&second));
        assert!(registry.get(&1).await.unwrap().same_channel(&first));
        first.send(7).await.unwrap();
        assert_eq!(Some(7), receiver.as_mut().unwrap().recv().await);
        assert_eq!(1, registry.len().await);
        assert!(registry.remove_if_same(&1, &first).await);
        assert!(!registry.remove_if_same(&1, &first).await);
        assert!(registry.is_empty().await);
    }

    #[tokio::test]
    async fn test_old_cleanup_does_not_remove_replacement() {
        let registry = WorkerRegistry::<_, ()>::new();
        let (first, mut receiver) = mpsc::channel(1);
        registry.get_or_insert_with("table", || first.clone()).await;
        receiver.close();
        assert!(registry.get(&"table").await.is_none());
        // Closed entries remain accounted until replacement or explicit removal.
        assert_eq!(1, registry.len().await);
        let (second, _receiver) = mpsc::channel(1);
        registry
            .get_or_insert_with("table", || second.clone())
            .await;
        assert!(!registry.remove_if_same(&"table", &first).await);
        assert!(registry.get(&"table").await.unwrap().same_channel(&second));
        assert_eq!(1, registry.len().await);
        assert!(registry.remove_if_same(&"table", &second).await);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_concurrent_lookup_initializes_once() {
        let registry = Arc::new(WorkerRegistry::<_, ()>::new());
        let barrier = Arc::new(Barrier::new(3));
        let count = Arc::new(AtomicUsize::new(0));
        let mut tasks = Vec::new();
        for _ in 0..2 {
            let registry = registry.clone();
            let barrier = barrier.clone();
            let count = count.clone();
            tasks.push(tokio::spawn(async move {
                barrier.wait().await;
                let mut receiver = None;
                let tx = registry
                    .get_or_insert_with(1, || {
                        count.fetch_add(1, Ordering::Relaxed);
                        let (tx, rx) = mpsc::channel(1);
                        receiver = Some(rx);
                        tx
                    })
                    .await;
                // Keep the newly created receiver alive while both lookups run.
                barrier.wait().await;
                (tx, receiver)
            }));
        }
        barrier.wait().await;
        barrier.wait().await;
        let first = tasks.remove(0).await.unwrap();
        let second = tasks.remove(0).await.unwrap();
        assert!(first.0.same_channel(&second.0));
        assert_eq!(1, count.load(Ordering::Relaxed));
        assert_eq!(1, registry.len().await);
    }
    #[tokio::test]
    async fn test_channel_creation_replacement_and_cleanup() {
        let registry = WorkerRegistry::<_, usize>::new();
        let (first, receiver) = registry.get_or_create(1, 2).await;
        let mut receiver = receiver.unwrap();
        let (reused, absent) = registry.get_or_create(1, 3).await;
        assert!(absent.is_none());
        assert!(first.same_channel(&reused));
        assert_eq!(2, reused.max_capacity());
        first.send(7).await.unwrap();
        assert_eq!(Some(7), receiver.recv().await);
        receiver.close();
        let (replacement, receiver) = registry.get_or_create(1, 3).await;
        assert!(receiver.is_some());
        assert_eq!(3, replacement.max_capacity());
        assert!(!first.same_channel(&replacement));
        assert!(!registry.remove_if_same(&1, &first).await);
        assert!(registry.get(&1).await.unwrap().same_channel(&replacement));
        assert!(registry.remove_if_same(&1, &replacement).await);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_concurrent_channel_creation_returns_one_receiver() {
        let registry = Arc::new(WorkerRegistry::<_, ()>::new());
        let barrier = Arc::new(Barrier::new(3));
        let mut tasks = Vec::new();
        for _ in 0..2 {
            let registry = registry.clone();
            let barrier = barrier.clone();
            tasks.push(tokio::spawn(async move {
                barrier.wait().await;
                let channel = registry.get_or_create(1, 2).await;
                barrier.wait().await;
                channel
            }));
        }
        barrier.wait().await;
        barrier.wait().await;
        let first = tasks.remove(0).await.unwrap();
        let second = tasks.remove(0).await.unwrap();
        assert!(first.0.same_channel(&second.0));
        assert_ne!(first.1.is_some(), second.1.is_some());
        assert_eq!(1, registry.len().await);
    }

    #[tokio::test(start_paused = true)]
    async fn test_send_at_idle_deadline_keeps_worker_registered() {
        let registry = WorkerRegistry::new();
        let (tx, rx) = registry.get_or_create(1, 2).await;
        let (_shutdown, shutdown_rx) = broadcast::channel(1);
        let idle = Duration::from_secs(1);
        let (observed, mut batches) = mpsc::unbounded_channel();
        let worker =
            registry.run_serial_worker(1, tx.clone(), rx.unwrap(), idle, shutdown_rx, |items| {
                observed.send(items).unwrap();
                std::future::ready(())
            });
        tokio::pin!(worker);
        assert!(futures::poll!(&mut worker).is_pending());
        tokio::time::advance(idle).await;
        tx.try_send(1).unwrap();
        tx.try_send(2).unwrap();
        assert!(futures::poll!(&mut worker).is_pending());
        assert_eq!(batches.try_recv().unwrap(), vec![1, 2]);
        assert!(registry.get(&1).await.unwrap().same_channel(&tx));
        worker.await;
        assert!(registry.is_empty().await);
    }

    #[tokio::test(start_paused = true)]
    async fn test_serial_worker_preserves_reserved_send_and_retires() {
        let registry = WorkerRegistry::new();
        let (tx, rx) = registry.get_or_create(1, 3).await;
        let permit = tx.clone().reserve_owned().await.unwrap();
        tx.send(1).await.unwrap();
        tx.send(2).await.unwrap();
        let mut batches = vec![];
        let idle = Duration::from_secs(1);
        {
            let (_shutdown, shutdown_rx) = broadcast::channel(1);
            let worker = registry.run_serial_worker(
                1,
                tx.clone(),
                rx.unwrap(),
                idle,
                shutdown_rx,
                |items| {
                    batches.push(items);
                    std::future::ready(())
                },
            );
            tokio::pin!(worker);
            assert!(futures::poll!(&mut worker).is_pending());
            tokio::time::advance(idle).await;
            assert!(futures::poll!(&mut worker).is_pending());
            assert!(!tx.is_closed());
            permit.send(3);
            worker.await;
        }
        assert_eq!(vec![vec![1, 2], vec![3]], batches);
        assert!(tx.is_closed());
        assert!(registry.is_empty().await);
    }

    #[tokio::test(start_paused = true)]
    async fn test_serial_worker_shutdown_drains_reserved_send() {
        let registry = WorkerRegistry::new();
        let (tx, rx) = registry.get_or_create(1, 3).await;
        let permit = tx.clone().reserve_owned().await.unwrap();
        tx.send(1).await.unwrap();
        let (shutdown, shutdown_rx) = broadcast::channel(1);
        let mut delivered = Vec::new();
        let idle = Duration::from_secs(60);
        {
            let worker = registry.run_serial_worker(
                1,
                tx.clone(),
                rx.unwrap(),
                idle,
                shutdown_rx,
                |batch| {
                    delivered.extend(batch);
                    std::future::ready(())
                },
            );
            tokio::pin!(worker);
            shutdown.send(()).unwrap();
            assert!(futures::poll!(&mut worker).is_pending());
            assert!(tx.is_closed());
            permit.send(2);
            assert!(futures::poll!(&mut worker).is_ready());
        }
        assert_eq!(vec![1, 2], delivered);
        assert!(registry.is_empty().await);
    }
}
