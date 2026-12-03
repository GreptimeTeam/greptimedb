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
use std::sync::atomic::{AtomicI64, Ordering};
use std::time::Duration;

use object_store::layers::mock::{MetadataBuilder, OperationContext, Timestamp};
use object_store::{Error as StorageError, ErrorKind, ObjectStore, util};
use tokio::time::{advance, sleep};

use super::super::tests::Backend;
use super::{CandidateRecord, CandidateStore, PutCandidateOutcome};
use crate::election::MetasrvNodeInfo;
use crate::error::Error;

struct Fixture {
    backend: Backend,
    wall_seconds: Arc<AtomicI64>,
}

impl Fixture {
    fn new(backend: Backend) -> Self {
        let fixture = Self {
            backend,
            wall_seconds: Arc::default(),
        };
        fixture.set_time(0);
        fixture
    }

    fn set_time(&self, secs: i64) {
        self.wall_seconds.store(secs, Ordering::Relaxed);
        self.backend.data.lock().unwrap().modified = Some(Timestamp::from_second(secs).unwrap());
    }

    fn store(&self) -> Arc<CandidateStore> {
        self.store_in("cluster")
    }

    fn store_in(&self, prefix: &str) -> Arc<CandidateStore> {
        let operator = util::with_instrument_layers(
            ObjectStore::from_parts(OperationContext::default(), Arc::new(self.backend.clone())),
            false,
        );
        let wall_seconds = self.wall_seconds.clone();
        Arc::new(CandidateStore::new_for_test(
            operator,
            prefix,
            Arc::new(move || i128::from(wall_seconds.load(Ordering::Relaxed)) * 1_000_000_000),
        ))
    }

    fn record(&self, path: &str) -> CandidateRecord {
        let data = self.backend.data.lock().unwrap();
        serde_json::from_slice(&data.objects[path].0).unwrap()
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
    let fixture = Fixture::new(Backend::default());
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
            .backend
            .data
            .lock()
            .unwrap()
            .objects
            .contains_key("other/cluster/candidates/b3RoZXI.json")
    );

    let candidates = store.all_candidates().await.unwrap();
    assert_eq!(candidates.len(), 1);
    assert_eq!(candidates[0].addr, addr);
    assert_eq!(other.all_candidates().await.unwrap()[0].addr, "other");

    fixture.set_time(300);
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
    let fixture = Fixture::new(Backend::default());
    let store = fixture.store();

    fixture.backend.data.lock().unwrap().candidate_write_error =
        Some(StorageError::new(ErrorKind::Unexpected, "temporary").set_temporary());
    assert_eq!(
        store.put_candidate(&node_info("a", 1)).await,
        PutCandidateOutcome::TemporaryFailure
    );
    assert!(store.all_candidates().await.unwrap().is_empty());

    fixture.backend.data.lock().unwrap().candidate_write_error =
        Some(StorageError::new(ErrorKind::PermissionDenied, "denied"));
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
async fn test_candidate_ttl_without_native_delete_filters_at_exact_boundary() {
    let fixture = Fixture::new(Backend::default());
    let store = fixture.store();
    assert_eq!(
        store.put_candidate(&node_info("stale", 1)).await,
        PutCandidateOutcome::Written
    );

    fixture.set_time(599);
    assert_eq!(store.all_candidates().await.unwrap()[0].addr, "stale");
    fixture.set_time(600);
    assert!(store.all_candidates().await.unwrap().is_empty());

    assert_eq!(
        store.put_candidate(&node_info("active", 1)).await,
        PutCandidateOutcome::Written
    );
    fixture.set_time(900);
    assert_eq!(
        store.put_candidate(&node_info("active", 1)).await,
        PutCandidateOutcome::Written
    );
    let lists_before = fixture.backend.data.lock().unwrap().candidate_lists;
    store.clean_expired().await;
    assert_eq!(
        fixture.backend.data.lock().unwrap().candidate_lists,
        lists_before
    );

    let candidates = store.all_candidates().await.unwrap();
    assert_eq!(candidates.len(), 1);
    assert_eq!(candidates[0].addr, "active");
    let data = fixture.backend.data.lock().unwrap();
    assert_eq!(data.candidate_deletes, 0);
    assert_eq!(data.objects.len(), 2);
}

#[tokio::test(start_paused = true)]
async fn test_candidate_cleanup_keeps_concurrent_refresh() {
    let fixture = Fixture::new(Backend::default().with_conditional_delete());
    let store = fixture.store();
    assert_eq!(
        store.put_candidate(&node_info("a", 1)).await,
        PutCandidateOutcome::Written
    );

    fixture.set_time(900);
    let stale_delete = fixture.backend.pause_candidate_delete();
    let cleanup = tokio::spawn({
        let store = store.clone();
        async move { store.clean_expired().await }
    });
    stale_delete.arrived.notified().await;

    assert_eq!(
        store.put_candidate(&node_info("a", 2)).await,
        PutCandidateOutcome::Written
    );
    stale_delete.release.notify_one();
    cleanup.await.unwrap();

    let candidates = store.all_candidates().await.unwrap();
    assert_eq!(
        candidates
            .iter()
            .find(|n| n.addr == "a")
            .unwrap()
            .start_time_ms,
        2
    );
    assert_eq!(
        fixture
            .backend
            .data
            .lock()
            .unwrap()
            .candidate_delete_conflicts,
        1
    );

    fixture.set_time(1500);
    store.clean_expired().await;
    assert!(
        !fixture
            .backend
            .data
            .lock()
            .unwrap()
            .objects
            .contains_key("cluster/candidates/YQ.json")
    );
}

#[tokio::test(start_paused = true)]
async fn test_candidate_list_skips_corruption_missing_metadata_and_disappearance() {
    let fixture = Fixture::new(Backend::default());
    let store = fixture.store();
    assert_eq!(
        store.put_candidate(&node_info("gone", 1)).await,
        PutCandidateOutcome::Written
    );

    let gate = fixture.backend.pause_next_read();
    let listing = tokio::spawn({
        let store = store.clone();
        async move { store.all_candidates().await }
    });
    gate.arrived.notified().await;
    fixture
        .backend
        .data
        .lock()
        .unwrap()
        .objects
        .remove("cluster/candidates/Z29uZQ.json");
    gate.release.notify_one();
    assert!(listing.await.unwrap().unwrap().is_empty());

    assert_eq!(
        store.put_candidate(&node_info("reader", 1)).await,
        PutCandidateOutcome::Written
    );
    {
        let mut data = fixture.backend.data.lock().unwrap();
        let (body, metadata) = data.objects["cluster/candidates/cmVhZGVy.json"].clone();
        data.objects.insert(
            "cluster/candidates/no-timestamp.json".into(),
            (body.clone(), MetadataBuilder::file(1).build()),
        );
        data.objects.insert(
            "cluster/candidates/mismatched.json".into(),
            (body, metadata.clone()),
        );
        data.objects.insert(
            "cluster/candidates/malformed.json".into(),
            (b"invalid JSON".to_vec(), metadata),
        );
    }
    let candidates = store.all_candidates().await.unwrap();
    assert_eq!(candidates.len(), 1);
    assert_eq!(candidates[0].addr, "reader");
    fixture.backend.data.lock().unwrap().fail_candidate_list = true;
    assert!(matches!(
        store.all_candidates().await,
        Err(Error::ElectionCandidateStorage { .. })
    ));
}

#[tokio::test(start_paused = true)]
async fn test_candidate_cleanup_requires_a_usable_current_object_condition() {
    let fixture = Fixture::new(Backend::default().with_conditional_delete());
    let store = fixture.store();
    assert_eq!(
        store.put_candidate(&node_info("stale", 1)).await,
        PutCandidateOutcome::Written
    );

    let path = "cluster/candidates/c3RhbGU.json";
    {
        let mut data = fixture.backend.data.lock().unwrap();
        let (body, metadata) = data.objects.get_mut(path).unwrap();
        let mut builder = MetadataBuilder::file(body.len() as u64);
        builder
            .last_modified(Timestamp::from_second(0).unwrap())
            .version("old-target-version");
        *metadata = builder.build();
    }

    fixture.set_time(900);
    store.clean_expired().await;
    {
        let data = fixture.backend.data.lock().unwrap();
        assert_eq!(data.candidate_lists, 1);
        assert_eq!(data.candidate_deletes, 0);
        assert!(data.objects.contains_key(path));
    }
    assert!(store.all_candidates().await.unwrap().is_empty());
}

#[tokio::test(start_paused = true)]
async fn test_candidate_discovery_list_and_get_share_deadline() {
    let fixture = Fixture::new(Backend::default());
    let store = fixture.store();
    publish_candidates(&store, &["a", "b", "c"]).await;
    let list_gate = fixture.backend.pause_candidate_list();
    let slow_get = fixture
        .backend
        .pause_candidate_read("cluster/candidates/YQ.json");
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
    let fixture = Fixture::new(Backend::default());
    let store = fixture.store();
    publish_candidates(&store, &["a"]).await;
    let list_gate = fixture.backend.pause_candidate_list();
    let start = tokio::time::Instant::now();
    let discovery = tokio::spawn({
        let store = store.clone();
        async move { store.all_candidates().await }
    });

    list_gate.arrived.notified().await;
    assert!(matches!(
        discovery.await.unwrap(),
        Err(Error::ElectionCandidateStorage { .. })
    ));
    assert_eq!(start.elapsed(), Duration::from_secs(2));
    assert!(
        fixture
            .backend
            .data
            .lock()
            .unwrap()
            .candidate_reads
            .is_empty()
    );
}

#[tokio::test(start_paused = true)]
async fn test_candidate_discovery_limits_gets_and_returns_list_order() {
    use base64::Engine;

    let fixture = Fixture::new(Backend::default());
    let store = fixture.store();
    let addresses = ["a", "b", "c", "d", "e", "f", "g", "h", "i"];
    publish_candidates(&store, &addresses).await;
    let gates = addresses.map(|addr| {
        let encoded = base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(addr);
        fixture
            .backend
            .pause_candidate_read(&format!("cluster/candidates/{encoded}.json"))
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
    assert_eq!(
        fixture.backend.data.lock().unwrap().candidate_reads.len(),
        8
    );
    gates[7].release.notify_one();
    gates[8].arrived.notified().await;
    for gate in gates[..7].iter().rev().chain([&gates[8]]) {
        gate.release.notify_one();
        sleep(Duration::from_millis(1)).await;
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
