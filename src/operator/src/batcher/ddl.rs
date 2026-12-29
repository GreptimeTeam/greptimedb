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

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use common_batcher::worker_registry::WorkerRegistry;
use common_meta::rpc::ddl::QueryContext as MetaQueryContext;
use session::context::{QueryContextRef, REMOTE_QUERY_ID_EXTENSION_KEY};
use table::table_name::TableName;
use tokio::sync::broadcast;

use crate::utils::to_meta_query_context;

/// Executes compatible automatic DDL requests for one physical table.
#[async_trait]
pub trait DdlBatchHandler: Send + Sync + 'static {
    /// A schema change and its caller-owned completion state.
    type Request: Send + 'static;

    /// Rechecks schemas, executes the merged changes and notifies the callers.
    async fn execute(&self, ctx: QueryContextRef, requests: Vec<Self::Request>);
}

/// Serializes automatic DDL per physical table across ingestion requests.
pub struct DdlBatcher<H: DdlBatchHandler> {
    workers: Arc<WorkerRegistry<TableName, (QueryContextRef, H::Request)>>,
    handler: Arc<H>,
    capacity: usize,
    idle_timeout: Duration,
    shutdown: broadcast::Sender<()>,
}

impl<H: DdlBatchHandler> DdlBatcher<H> {
    /// Uses `capacity` for both the channel bound and the maximum requests per
    /// batch. Workers retire after `idle_timeout` without submissions. The owner
    /// signals `shutdown` after stopping submissions to drain all workers.
    ///
    /// Returns `None` for zero capacity, capacity above [`tokio::sync::Semaphore::MAX_PERMITS`],
    /// or a zero idle timeout.
    pub fn try_new(
        handler: H,
        capacity: usize,
        idle_timeout: Duration,
        shutdown: broadcast::Sender<()>,
    ) -> Option<Self> {
        if !(1..=tokio::sync::Semaphore::MAX_PERMITS).contains(&capacity) || idle_timeout.is_zero()
        {
            return None;
        }
        Some(Self {
            workers: Arc::new(WorkerRegistry::new()),
            handler: Arc::new(handler),
            capacity,
            idle_timeout,
            shutdown,
        })
    }

    /// Returns once the worker owns the request. Caller cancellation after
    /// admission leaves the worker responsible for completing the DDL.
    pub async fn submit(&self, physical_table: &str, ctx: QueryContextRef, item: H::Request) {
        let key = TableName::new(ctx.current_catalog(), ctx.current_schema(), physical_table);
        let mut request = (ctx, item);
        loop {
            let (tx, rx) = self.workers.get_or_create(key.clone(), self.capacity).await;
            if let Some(rx) = rx {
                let key = key.clone();
                let workers = self.workers.clone();
                let worker_tx = tx.clone();
                let idle_timeout = self.idle_timeout;
                let handler = self.handler.clone();
                // Subscribe before spawning so shutdown cannot race the first poll.
                let shutdown_rx = self.shutdown.subscribe();
                common_runtime::spawn_ingest(async move {
                    workers
                        .run_serial_worker(
                            key,
                            worker_tx,
                            rx,
                            idle_timeout,
                            shutdown_rx,
                            |batch| async {
                                for (ctx, items) in group_by_context(batch) {
                                    handler.execute(ctx, items).await;
                                }
                            },
                        )
                        .await;
                });
            }
            match tx.send(request).await {
                Ok(()) => return,
                Err(err) => request = err.0,
            }
        }
    }
}

// Catalog and schema are already part of the worker key. Normalize maps so
// matching contexts hash identically regardless of extension insertion order.
#[derive(PartialEq, Eq, Hash)]
struct DdlContextKey {
    username: String,
    is_admin: bool,
    channel: u8,
    timezone: String,
    extensions: BTreeMap<String, String>,
    snapshot_seqs: BTreeMap<u64, u64>,
    sst_min_sequences: BTreeMap<u64, u64>,
}

impl DdlContextKey {
    fn new(ctx: &QueryContextRef) -> Self {
        let MetaQueryContext {
            current_catalog: _,
            current_schema: _,
            channel,
            timezone,
            mut extensions,
            snapshot_seqs,
            sst_min_sequences,
        } = to_meta_query_context(ctx.clone());
        // Tracing IDs are unique per request and do not affect schema changes.
        extensions.remove(REMOTE_QUERY_ID_EXTENSION_KEY);
        let user = ctx.current_user();
        Self {
            username: user.username().to_string(),
            is_admin: user.is_admin(),
            channel,
            timezone,
            extensions: extensions.into_iter().collect(),
            snapshot_seqs: snapshot_seqs.into_iter().collect(),
            sst_min_sequences: sst_min_sequences.into_iter().collect(),
        }
    }
}

fn group_by_context<T>(batch: Vec<(QueryContextRef, T)>) -> Vec<(QueryContextRef, Vec<T>)> {
    if batch.len() == 1 {
        return batch
            .into_iter()
            .map(|(ctx, item)| (ctx, vec![item]))
            .collect();
    }
    let mut groups = Vec::<(QueryContextRef, Vec<T>)>::new();
    let mut positions = HashMap::new();
    for (ctx, item) in batch {
        let index = positions
            .entry(DdlContextKey::new(&ctx))
            .or_insert_with(|| {
                groups.push((ctx, Vec::new()));
                groups.len() - 1
            });
        groups[*index].1.push(item);
    }
    groups
}

#[cfg(test)]
mod tests {
    use session::context::QueryContext;
    use tokio::sync::{Notify, mpsc};

    use super::*;

    #[test]
    fn test_group_by_context_ignores_only_query_id() {
        let first = QueryContext::arc();
        let mut other = QueryContext::with("greptime", "public");
        other.set_extension("ttl", "1d");
        let groups = group_by_context(vec![
            (first.clone(), 1),
            (Arc::new(other), 2),
            (QueryContext::arc(), 3),
        ]);
        assert_eq!(2, groups.len());
        assert!(Arc::ptr_eq(&groups[0].0, &first));
        assert_eq!(vec![1, 3], groups[0].1);
        assert_eq!(vec![2], groups[1].1);
    }

    #[test]
    fn test_group_by_context_preserves_identity_and_session_settings() {
        use common_time::Timezone;
        use session::context::Channel;

        #[derive(Debug)]
        struct User(&'static str, bool);

        impl auth::UserInfo for User {
            fn as_any(&self) -> &dyn std::any::Any {
                self
            }
            fn username(&self) -> &str {
                self.0
            }
            fn is_admin(&self) -> bool {
                self.1
            }
        }

        let context = |user, admin, channel, zone, reverse| {
            let mut ctx = QueryContext::with_channel("greptime", "public", channel);
            ctx.set_current_user(Arc::new(User(user, admin)));
            ctx.set_timezone(Timezone::from_tz_string(zone).unwrap());
            let mut extensions = [("ttl", "1d"), ("protocol", "test")];
            if reverse {
                extensions.reverse();
            }
            for (key, value) in extensions {
                ctx.set_extension(key, value);
            }
            Arc::new(ctx)
        };
        let groups = group_by_context(vec![
            (context("alice", false, Channel::Otlp, "UTC", false), 1),
            (context("bob", false, Channel::Otlp, "UTC", false), 2),
            (context("alice", true, Channel::Otlp, "UTC", false), 3),
            (context("alice", false, Channel::Mysql, "UTC", false), 4),
            (
                context("alice", false, Channel::Otlp, "Asia/Shanghai", false),
                5,
            ),
            (context("alice", false, Channel::Otlp, "UTC", true), 6),
        ]);
        assert_eq!(
            groups
                .into_iter()
                .map(|(_, items)| items)
                .collect::<Vec<_>>(),
            [vec![1, 6], vec![2], vec![3], vec![4], vec![5]]
        );
    }

    struct RecordingHandler {
        started: mpsc::UnboundedSender<Vec<usize>>,
        release: Arc<Notify>,
    }

    #[async_trait]
    impl DdlBatchHandler for RecordingHandler {
        type Request = usize;

        async fn execute(&self, _: QueryContextRef, requests: Vec<usize>) {
            let block = requests == [1];
            self.started.send(requests).unwrap();
            if block {
                self.release.notified().await;
            }
        }
    }

    fn recording_batcher(
        idle_timeout: Duration,
    ) -> (
        DdlBatcher<RecordingHandler>,
        mpsc::UnboundedReceiver<Vec<usize>>,
        Arc<Notify>,
    ) {
        let (started, calls) = mpsc::unbounded_channel();
        let release = Arc::new(Notify::new());
        let handler = RecordingHandler {
            started,
            release: release.clone(),
        };
        let batcher =
            DdlBatcher::try_new(handler, 8, idle_timeout, broadcast::Sender::new(1)).unwrap();
        (batcher, calls, release)
    }

    #[tokio::test]
    async fn test_drop_drains_ddl_without_waiting_for_idle_timeout() {
        let (batcher, mut calls, release) = recording_batcher(Duration::from_secs(3600));
        tokio::time::timeout(Duration::from_secs(5), async {
            batcher.submit("metrics", QueryContext::arc(), 1).await;
            assert_eq!(Some(vec![1]), calls.recv().await);
            for i in 2..=3 {
                batcher.submit("metrics", QueryContext::arc(), i).await;
            }
            drop(batcher);
            release.notify_one();
            assert_eq!(Some(vec![2, 3]), calls.recv().await);
            // The last handler drops its sender when the worker exits.
            assert_eq!(None, calls.recv().await);
        })
        .await
        .expect("worker retained the handler after draining accepted DDL");
    }

    #[tokio::test]
    async fn test_serial_per_physical_table() {
        let (batcher, mut calls, release) = recording_batcher(Duration::from_secs(1));
        tokio::time::timeout(Duration::from_secs(5), async {
            batcher.submit("metrics", QueryContext::arc(), 1).await;
            assert_eq!(Some(vec![1]), calls.recv().await);
            for i in 2..=4 {
                batcher.submit("metrics", QueryContext::arc(), i).await;
            }
            batcher.submit("other", QueryContext::arc(), 5).await;
            assert_eq!(Some(vec![5]), calls.recv().await);
            batcher
                .submit(
                    "metrics",
                    Arc::new(QueryContext::with("greptime", "other")),
                    6,
                )
                .await;
            assert_eq!(Some(vec![6]), calls.recv().await);
            release.notify_one();
            assert_eq!(Some(vec![2, 3, 4]), calls.recv().await);
        })
        .await
        .unwrap();
    }
}
