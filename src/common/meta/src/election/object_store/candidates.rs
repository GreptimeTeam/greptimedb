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

use std::sync::Arc;
use std::time::Duration;

use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use common_telemetry::warn;
use futures::{StreamExt, stream};
use object_store::{Entry, Error, ErrorKind, Metadata, ObjectStore, util};
use serde::{Deserialize, Serialize};
use snafu::ResultExt;
use tokio::time::{Instant, sleep_until, timeout_at};
use uuid::Uuid;

use crate::election::object_store::authority::utc_now_ns;
use crate::election::{CANDIDATE_LEASE_SECS, MetasrvNodeInfo};
use crate::error::{self, Result};

const IO_TIMEOUT: Duration = Duration::from_secs(5);
const DISCOVERY_TIMEOUT: Duration = Duration::from_secs(2);
const DISCOVERY_CONCURRENCY: usize = 8;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum PutCandidateOutcome {
    Written,
    TemporaryFailure,
    PermanentFailure,
}

/// Storage and discovery I/O for candidate records under `<prefix>/candidates/`.
pub(crate) struct CandidateStore {
    operator: ObjectStore,
    candidate_prefix: String,
    wall_now_ns: Arc<dyn Fn() -> i128 + Send + Sync>,
}

#[derive(Serialize, Deserialize)]
struct CandidateRecord {
    node_info: MetasrvNodeInfo,
    refresh_id: Uuid,
}

impl CandidateStore {
    pub(crate) fn new(operator: ObjectStore, prefix: &str) -> Self {
        Self::with_clock(operator, prefix, Arc::new(utc_now_ns))
    }

    #[cfg(test)]
    pub(crate) fn new_for_test(
        operator: ObjectStore,
        prefix: &str,
        wall_now_ns: Arc<dyn Fn() -> i128 + Send + Sync>,
    ) -> Self {
        Self::with_clock(operator, prefix, wall_now_ns)
    }

    fn with_clock(
        operator: ObjectStore,
        prefix: &str,
        wall_now_ns: Arc<dyn Fn() -> i128 + Send + Sync>,
    ) -> Self {
        // OpenDAL list entries use paths relative to the configured root.
        let candidate_prefix = util::join_dir(prefix, "candidates")
            .trim_start_matches('/')
            .to_string();
        Self {
            operator,
            candidate_prefix,
            wall_now_ns,
        }
    }

    /// Writes a fresh candidate record for `node_info` with a new refresh identifier.
    pub(crate) async fn put_candidate(&self, node_info: &MetasrvNodeInfo) -> PutCandidateOutcome {
        let path = self.path(&node_info.addr);
        let body = match serde_json::to_vec(&CandidateRecord {
            node_info: node_info.clone(),
            refresh_id: Uuid::new_v4(),
        }) {
            Ok(body) => body,
            Err(error) => {
                warn!(error; "Could not serialize object store election candidate at {path}");
                return PutCandidateOutcome::PermanentFailure;
            }
        };
        match bounded(self.operator.write(&path, body)).await {
            Ok(_) => PutCandidateOutcome::Written,
            Err(error) => {
                let outcome = if error.is_temporary() {
                    PutCandidateOutcome::TemporaryFailure
                } else {
                    PutCandidateOutcome::PermanentFailure
                };
                warn!(error; "Could not refresh object store election candidate at {path}");
                outcome
            }
        }
    }

    /// Lists and reads fresh candidates within the shared discovery deadline.
    pub(crate) async fn all_candidates(&self) -> Result<Vec<MetasrvNodeInfo>> {
        let deadline = Instant::now() + DISCOVERY_TIMEOUT;
        let entries = self.list(deadline).await?;
        let reads = stream::iter(entries.into_iter().enumerate())
            .map(|(index, entry)| async move { (index, self.read(&entry, deadline).await) })
            .buffer_unordered(DISCOVERY_CONCURRENCY);
        tokio::pin!(reads);
        let timer = sleep_until(deadline);
        tokio::pin!(timer);

        let mut completed = Vec::new();
        while Instant::now() < deadline {
            tokio::select! {
                biased;
                _ = &mut timer => break,
                result = reads.next() => match result {
                    Some((index, Some((record, metadata)))) if Instant::now() < deadline => {
                        completed.push((index, record, metadata));
                    }
                    Some(_) => {}
                    None => break,
                },
            }
        }
        let now = (self.wall_now_ns)();
        completed.sort_unstable_by_key(|(index, _, _)| *index);
        Ok(completed
            .into_iter()
            .filter(|(_, _, metadata)| !expired(metadata, now))
            .map(|(_, record, _)| record.node_info)
            .collect())
    }

    async fn list(&self, deadline: Instant) -> Result<Vec<Entry>> {
        bounded_until(deadline, self.operator.list(&self.candidate_prefix))
            .await
            .context(error::ElectionCandidateStorageSnafu {
                path: &self.candidate_prefix,
            })
    }

    async fn read(&self, entry: &Entry, deadline: Instant) -> Option<(CandidateRecord, Metadata)> {
        let path = entry.path();
        if !path.starts_with(&self.candidate_prefix)
            || !entry.metadata().is_file()
            || !path.ends_with(".json")
        {
            return None;
        }

        let result = bounded_until(deadline, async {
            let reader = self.operator.reader(path).await?;
            let body = reader.read(..).await?;
            Ok((body, reader.metadata().cloned()))
        })
        .await;
        let (body, metadata) = match result {
            Ok(result) => result,
            Err(error) => {
                warn!(path, err = ?error, "Could not read object store election candidate");
                return None;
            }
        };
        let Some(metadata) = metadata.filter(|metadata| metadata.last_modified().is_some()) else {
            warn!(path, "Object store election candidate has no last_modified");
            return None;
        };
        match serde_json::from_slice::<CandidateRecord>(&body.to_vec()) {
            Ok(record) if self.path(&record.node_info.addr) == path => Some((record, metadata)),
            Ok(_) => {
                warn!(
                    path,
                    "Object store election candidate address does not match its path"
                );
                None
            }
            Err(error) => {
                warn!(path, err = ?error, "Invalid object store election candidate");
                None
            }
        }
    }

    fn path(&self, addr: &str) -> String {
        format!(
            "{}{}.json",
            self.candidate_prefix,
            URL_SAFE_NO_PAD.encode(addr)
        )
    }
}

fn expired(metadata: &Metadata, now: i128) -> bool {
    metadata.last_modified().is_some_and(|modified| {
        now >= modified.into_inner().as_nanosecond()
            + Duration::from_secs(CANDIDATE_LEASE_SECS).as_nanos() as i128
    })
}

async fn bounded<T>(
    operation: impl IntoFuture<Output = object_store::Result<T>>,
) -> object_store::Result<T> {
    bounded_until(Instant::now() + IO_TIMEOUT, operation).await
}

async fn bounded_until<T>(
    deadline: Instant,
    operation: impl IntoFuture<Output = object_store::Result<T>>,
) -> object_store::Result<T> {
    if Instant::now() < deadline
        && let Ok(result) = timeout_at(deadline, operation.into_future()).await
        && Instant::now() < deadline
    {
        return result;
    }
    Err(Error::new(
        ErrorKind::Unexpected,
        "candidate storage operation timed out",
    )
    .set_temporary())
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::time::Duration;

    use common_error::ext::{ErrorExt, RetryHint};
    use object_store::layers::mock::MetadataBuilder;
    use object_store::{Error as StorageError, ErrorKind, ObjectStore, services, util};
    use tokio::time::advance;

    use super::{CandidateRecord, CandidateStore, PutCandidateOutcome};
    use crate::election::MetasrvNodeInfo;
    use crate::election::object_store::test_util::{CandidateLayer, TestClock, denied};
    use crate::error::Error;

    struct Fixture {
        clock: TestClock,
        layer: CandidateLayer,
    }

    impl Fixture {
        fn new() -> Self {
            let clock = TestClock::default();
            let layer = CandidateLayer::new(clock.clone());
            Self { clock, layer }
        }

        fn store(&self) -> Arc<CandidateStore> {
            self.store_in("cluster")
        }

        fn store_in(&self, prefix: &str) -> Arc<CandidateStore> {
            let base = ObjectStore::new(services::Memory::default())
                .unwrap()
                .layer(self.layer.clone());
            let operator = util::with_instrument_layers(base, false);
            Arc::new(CandidateStore::new_for_test(
                operator,
                prefix,
                self.clock.reader(),
            ))
        }

        fn record(&self, path: &str) -> CandidateRecord {
            serde_json::from_slice(&self.layer.body(path)).unwrap()
        }
    }

    fn node_info(addr: &str, start_time_ms: u64) -> MetasrvNodeInfo {
        MetasrvNodeInfo {
            addr: addr.into(),
            start_time_ms,
            version: "1.0".into(),
            git_commit: "test".into(),
            total_cpu_millicores: 0,
            total_memory_bytes: 0,
            cpu_usage_millicores: 0,
            memory_usage_bytes: 0,
            hostname: String::new(),
        }
    }

    async fn publish_candidates(store: &CandidateStore, addresses: &[&str]) {
        for addr in addresses {
            assert_eq!(
                store.put_candidate(&node_info(addr, 1)).await,
                PutCandidateOutcome::Written
            );
        }
    }

    #[tokio::test(start_paused = true)]
    async fn test_candidate_prefix_encoding_refresh_and_same_address_overwrite() {
        let fixture = Fixture::new();
        let addr = "[::1]:3002/路";
        let path = "cluster/candidates/Wzo6MV06MzAwMi_ot68.json";
        let store = fixture.store();
        assert_eq!(
            store.put_candidate(&node_info(addr, 1)).await,
            PutCandidateOutcome::Written
        );
        let first = fixture.record(path);
        assert_eq!(first.node_info.addr, addr);

        let other = fixture.store_in("/other//cluster/");
        assert_eq!(
            other.put_candidate(&node_info("other", 1)).await,
            PutCandidateOutcome::Written
        );
        assert!(
            fixture
                .layer
                .contains("other/cluster/candidates/b3RoZXI.json")
        );

        let root_store = fixture.store_in("");
        assert_eq!(
            root_store.put_candidate(&node_info("root", 1)).await,
            PutCandidateOutcome::Written
        );
        assert!(fixture.layer.contains("candidates/cm9vdA.json"));

        let candidates = store.all_candidates().await.unwrap();
        assert_eq!(candidates.len(), 1);
        assert_eq!(candidates[0].addr, addr);
        assert_eq!(other.all_candidates().await.unwrap()[0].addr, "other");
        assert_eq!(root_store.all_candidates().await.unwrap()[0].addr, "root");

        fixture.clock.set_secs(300);
        assert_eq!(
            store.put_candidate(&node_info(addr, 1)).await,
            PutCandidateOutcome::Written
        );
        let refreshed = fixture.record(path);
        assert_eq!(refreshed.node_info.start_time_ms, 1);
        assert_ne!(first.refresh_id, refreshed.refresh_id);

        assert_eq!(
            store.put_candidate(&node_info(addr, 2)).await,
            PutCandidateOutcome::Written
        );
        let replacement = fixture.record(path);
        assert_ne!(refreshed.refresh_id, replacement.refresh_id);
        let candidates = store.all_candidates().await.unwrap();
        assert_eq!(candidates.len(), 1);
        assert_eq!(candidates[0].start_time_ms, 2);
    }

    #[tokio::test(start_paused = true)]
    async fn test_candidate_put_classifies_temporary_and_permanent_errors() {
        let fixture = Fixture::new();
        let store = fixture.store();

        fixture
            .layer
            .fail_next_write(StorageError::new(ErrorKind::Unexpected, "temporary").set_temporary());
        assert_eq!(
            store.put_candidate(&node_info("a", 1)).await,
            PutCandidateOutcome::TemporaryFailure
        );
        assert!(store.all_candidates().await.unwrap().is_empty());

        fixture
            .layer
            .fail_next_write(StorageError::new(ErrorKind::PermissionDenied, "denied"));
        assert_eq!(
            store.put_candidate(&node_info("a", 1)).await,
            PutCandidateOutcome::PermanentFailure
        );

        assert_eq!(
            store.put_candidate(&node_info("a", 1)).await,
            PutCandidateOutcome::Written
        );
        assert_eq!(store.all_candidates().await.unwrap().len(), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn test_candidate_ttl_filters_at_exact_boundary() {
        let fixture = Fixture::new();
        let store = fixture.store();
        assert_eq!(
            store.put_candidate(&node_info("stale", 1)).await,
            PutCandidateOutcome::Written
        );

        fixture.clock.set_secs(599);
        assert_eq!(store.all_candidates().await.unwrap()[0].addr, "stale");
        fixture.clock.set_secs(600);
        assert!(store.all_candidates().await.unwrap().is_empty());
        assert!(fixture.layer.contains("cluster/candidates/c3RhbGU.json"));

        assert_eq!(
            store.put_candidate(&node_info("active", 1)).await,
            PutCandidateOutcome::Written
        );
        fixture.clock.set_secs(900);
        assert_eq!(
            store.put_candidate(&node_info("active", 1)).await,
            PutCandidateOutcome::Written
        );

        let candidates = store.all_candidates().await.unwrap();
        assert_eq!(candidates.len(), 1);
        assert_eq!(candidates[0].addr, "active");
        assert!(fixture.layer.contains("cluster/candidates/c3RhbGU.json"));
    }

    #[tokio::test(start_paused = true)]
    async fn test_candidate_list_skips_corruption_missing_timestamp_mismatched_path_and_disappearance()
     {
        let fixture = Fixture::new();
        let store = fixture.store();
        assert_eq!(
            store.put_candidate(&node_info("gone", 1)).await,
            PutCandidateOutcome::Written
        );

        let gate = fixture.layer.pause_next_read();
        let listing = tokio::spawn({
            let store = store.clone();
            async move { store.all_candidates().await }
        });
        gate.arrived.notified().await;
        fixture.layer.remove_raw("cluster/candidates/Z29uZQ.json");
        gate.release.notify_one();
        assert!(listing.await.unwrap().unwrap().is_empty());

        assert_eq!(
            store.put_candidate(&node_info("reader", 1)).await,
            PutCandidateOutcome::Written
        );
        assert_eq!(
            store.put_candidate(&node_info("no-timestamp", 1)).await,
            PutCandidateOutcome::Written
        );
        // Confirm the canonical record for "no-timestamp" is valid before stripping last_modified.
        assert_eq!(store.all_candidates().await.unwrap().len(), 2);

        let canonical_no_ts_path = "cluster/candidates/bm8tdGltZXN0YW1w.json";
        assert_eq!(store.path("no-timestamp"), canonical_no_ts_path);
        let no_ts_body = fixture.layer.body(canonical_no_ts_path);
        let mut no_ts_meta = MetadataBuilder::file(no_ts_body.len() as u64);
        no_ts_meta.etag("\"99\"").version("99");
        fixture
            .layer
            .put_raw(canonical_no_ts_path, no_ts_body, no_ts_meta.build());

        let reader_body = fixture.layer.body("cluster/candidates/cmVhZGVy.json");
        let mut valid_meta = MetadataBuilder::file(reader_body.len() as u64);
        valid_meta
            .etag("\"100\"")
            .version("100")
            .last_modified(fixture.clock.timestamp());
        let valid_meta = valid_meta.build();
        fixture.layer.put_raw(
            "cluster/candidates/mismatched.json",
            reader_body,
            valid_meta.clone(),
        );
        fixture.layer.put_raw(
            "cluster/candidates/malformed.json",
            b"invalid JSON".to_vec(),
            valid_meta,
        );

        let candidates = store.all_candidates().await.unwrap();
        assert_eq!(candidates.len(), 1);
        assert_eq!(candidates[0].addr, "reader");

        fixture.layer.fail_list_with(denied());
        let error = store.all_candidates().await.unwrap_err();
        assert!(matches!(error, Error::ElectionCandidateStorage { .. }));
        assert_eq!(error.retry_hint(), RetryHint::NonRetryable);
    }

    #[tokio::test(start_paused = true)]
    async fn test_candidate_discovery_list_and_get_share_deadline() {
        let fixture = Fixture::new();
        let store = fixture.store();
        publish_candidates(&store, &["a", "b", "c"]).await;
        let list_gate = fixture.layer.pause_list();
        let slow_get = fixture.layer.pause_read("cluster/candidates/YQ.json");
        let start = tokio::time::Instant::now();
        let discovery = tokio::spawn({
            let store = store.clone();
            async move { store.all_candidates().await.unwrap() }
        });

        list_gate.arrived.notified().await;
        advance(Duration::from_millis(1500)).await;
        list_gate.release.notify_one();
        slow_get.arrived.notified().await;
        let candidates = discovery.await.unwrap();
        assert_eq!(start.elapsed(), Duration::from_secs(2));
        assert_eq!(
            candidates
                .iter()
                .map(|info| info.addr.as_str())
                .collect::<Vec<_>>(),
            ["b", "c"]
        );
    }

    #[tokio::test(start_paused = true)]
    async fn test_candidate_discovery_list_timeout_issues_no_get() {
        let fixture = Fixture::new();
        let store = fixture.store();
        publish_candidates(&store, &["a"]).await;
        let list_gate = fixture.layer.pause_list();
        let start = tokio::time::Instant::now();
        let discovery = tokio::spawn({
            let store = store.clone();
            async move { store.all_candidates().await }
        });

        list_gate.arrived.notified().await;
        let error = discovery.await.unwrap().unwrap_err();
        assert!(matches!(error, Error::ElectionCandidateStorage { .. }));
        assert_eq!(error.retry_hint(), RetryHint::Retryable);
        assert_eq!(start.elapsed(), Duration::from_secs(2));
        assert!(fixture.layer.reads().is_empty());
    }

    #[tokio::test(start_paused = true)]
    async fn test_candidate_discovery_limits_gets_and_returns_list_order() {
        use base64::Engine;

        let fixture = Fixture::new();
        let store = fixture.store();
        let addresses = ["a", "b", "c", "d", "e", "f", "g", "h", "i"];
        publish_candidates(&store, &addresses).await;
        let gates = addresses.map(|addr| {
            let encoded = base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(addr);
            fixture
                .layer
                .pause_read(&format!("cluster/candidates/{encoded}.json"))
        });
        let discovery = tokio::spawn({
            let store = store.clone();
            async move { store.all_candidates().await.unwrap() }
        });

        for gate in &gates[..8] {
            tokio::time::timeout(Duration::from_millis(100), gate.arrived.notified())
                .await
                .expect("eight GETs can run concurrently");
        }
        assert_eq!(fixture.layer.reads().len(), 8);
        gates[7].release.notify_one();
        gates[8].arrived.notified().await;
        for gate in gates[..7].iter().rev().chain([&gates[8]]) {
            gate.release.notify_one();
            tokio::task::yield_now().await;
        }
        let result = discovery.await.unwrap();
        assert_eq!(
            result
                .iter()
                .map(|info| info.addr.as_str())
                .collect::<Vec<_>>(),
            addresses
        );
    }
}
