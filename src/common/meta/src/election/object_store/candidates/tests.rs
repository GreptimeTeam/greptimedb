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
use object_store::{Error as StorageError, ErrorKind, ObjectStore};
use tokio::task::JoinHandle;
use tokio::time::{advance, sleep};

use super::super::tests::{Backend, store};
use super::super::{HeadStore, NodeIdentity, ObjectStoreElection};
use super::CandidateRecord;
use crate::election::{Election, MetasrvNodeInfo};
use crate::error::{Error, Result};

struct Fixture {
    backend: Backend,
    store: Arc<HeadStore>,
    wall_seconds: Arc<AtomicI64>,
}

impl Fixture {
    async fn new(backend: Backend) -> Self {
        let fixture = Self {
            store: Arc::new(store(&backend)),
            backend,
            wall_seconds: Arc::default(),
        };
        fixture.set_time(0);
        fixture.store.create_initial_head().await.unwrap();
        fixture
    }

    fn set_time(&self, secs: i64) {
        self.wall_seconds.store(secs, Ordering::Relaxed);
        self.backend.data.lock().unwrap().modified = Some(Timestamp::from_second(secs).unwrap());
    }

    fn node(&self, addr: &str) -> Arc<ObjectStoreElection> {
        self.node_in(addr, self.store.clone())
    }

    fn node_in(&self, addr: &str, store: Arc<HeadStore>) -> Arc<ObjectStoreElection> {
        let wall_seconds = self.wall_seconds.clone();
        Arc::new(ObjectStoreElection::new_for_test(
            store,
            NodeIdentity::new(addr.into()),
            move || i128::from(wall_seconds.load(Ordering::Relaxed)) * 1_000_000_000,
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

fn register(election: &Arc<ObjectStoreElection>, info: MetasrvNodeInfo) -> JoinHandle<Result<()>> {
    let election = election.clone();
    tokio::spawn(async move { election.register_candidate(&info).await })
}

async fn stop(election: &ObjectStoreElection, registration: JoinHandle<Result<()>>) {
    election.shutdown().await;
    assert!(matches!(
        registration.await.unwrap(),
        Err(Error::AuthorityClosed { .. })
    ));
}

#[tokio::test(start_paused = true)]
async fn test_candidate_prefix_encoding_refresh_and_same_address_restart() {
    let fixture = Fixture::new(Backend::default()).await;
    let addr = "[::1]:3002/路";
    let path = "cluster/candidates/Wzo6MV06MzAwMi_ot68.json";
    let election = fixture.node(addr);
    let registration = register(&election, node_info(addr, 1));
    sleep(Duration::from_millis(1)).await;
    let first = fixture.record(path);
    assert_eq!(first.node_info.addr, addr);

    let other_store = Arc::new(HeadStore::new_for_test(
        ObjectStore::from_parts(
            OperationContext::default(),
            Arc::new(fixture.backend.clone()),
        ),
        "/other//cluster/",
    ));
    let other = fixture.node_in("other", other_store);
    let other_registration = register(&other, node_info("other", 1));
    sleep(Duration::from_millis(1)).await;

    let candidates = election.all_candidates().await.unwrap();
    assert_eq!(candidates.len(), 1);
    assert_eq!(candidates[0].addr, addr);
    assert_eq!(other.all_candidates().await.unwrap()[0].addr, "other");

    fixture.set_time(300);
    advance(Duration::from_secs(300)).await;
    sleep(Duration::from_millis(1)).await;
    let refreshed = fixture.record(path);
    assert_eq!(refreshed.node_info.start_time_ms, 1);
    assert_ne!(first.refresh_id, refreshed.refresh_id);
    stop(&election, registration).await;

    let restarted = fixture.node(addr);
    let registration = register(&restarted, node_info(addr, 2));
    sleep(Duration::from_millis(1)).await;
    let replacement = fixture.record(path);
    assert_ne!(refreshed.refresh_id, replacement.refresh_id);
    let candidates = restarted.all_candidates().await.unwrap();
    assert_eq!(candidates.len(), 1);
    assert_eq!(candidates[0].start_time_ms, 2);
    stop(&restarted, registration).await;
    stop(&other, other_registration).await;
}

#[tokio::test(start_paused = true)]
async fn test_candidate_refresh_backs_off_and_shutdown_cancels_inflight_io() {
    let fixture = Fixture::new(Backend::default()).await;
    let election = fixture.node("a");
    fixture.backend.data.lock().unwrap().candidate_write_error =
        Some(StorageError::new(ErrorKind::Unexpected, "temporary").set_temporary());
    let registration = register(&election, node_info("a", 1));
    sleep(Duration::from_millis(1)).await;
    assert!(election.all_candidates().await.unwrap().is_empty());

    advance(Duration::from_millis(98)).await;
    assert_eq!(fixture.backend.data.lock().unwrap().candidate_writes, 1);
    advance(Duration::from_millis(1)).await;
    sleep(Duration::from_millis(1)).await;
    assert_eq!(election.all_candidates().await.unwrap().len(), 1);

    let write = fixture.backend.pause_candidate_write();
    advance(Duration::from_secs(299)).await;
    assert_eq!(fixture.backend.data.lock().unwrap().candidate_writes, 2);
    advance(Duration::from_secs(1)).await;
    write.arrived.notified().await;

    let before = tokio::time::Instant::now();
    stop(&election, registration).await;
    assert_eq!(
        tokio::time::Instant::now(),
        before,
        "shutdown cancels the GET/PUT wait"
    );
    write.release.notify_one();
    advance(Duration::from_secs(600)).await;
    assert_eq!(fixture.backend.data.lock().unwrap().candidate_writes, 3);
    assert_eq!(fixture.backend.data.lock().unwrap().objects.len(), 2);
}

#[tokio::test(start_paused = true)]
async fn test_candidate_ttl_without_native_delete_filters_at_exact_boundary() {
    let fixture = Fixture::new(Backend::default()).await;
    let stale = fixture.node("stale");
    let registration = register(&stale, node_info("stale", 1));
    sleep(Duration::from_millis(1)).await;
    stop(&stale, registration).await;

    fixture.set_time(599);
    let active = fixture.node("active");
    assert_eq!(active.all_candidates().await.unwrap()[0].addr, "stale");
    fixture.set_time(600);
    assert!(active.all_candidates().await.unwrap().is_empty());

    let registration = register(&active, node_info("active", 1));
    sleep(Duration::from_millis(1)).await;
    fixture.set_time(900);
    advance(Duration::from_secs(300)).await;
    sleep(Duration::from_millis(1)).await;
    let candidates = active.all_candidates().await.unwrap();
    assert_eq!(candidates.len(), 1);
    assert_eq!(candidates[0].addr, "active");
    {
        let data = fixture.backend.data.lock().unwrap();
        assert_eq!(data.candidate_deletes, 0);
        assert_eq!(data.objects.len(), 3);
    }
    stop(&active, registration).await;
}

#[tokio::test(start_paused = true)]
async fn test_candidate_cleanup_keeps_concurrent_refresh() {
    let fixture = Fixture::new(Backend::default().with_conditional_delete()).await;
    let stale = fixture.node("a");
    let registration = register(&stale, node_info("a", 1));
    sleep(Duration::from_millis(1)).await;
    stop(&stale, registration).await;

    fixture.set_time(600);
    let cleaner = fixture.node("b");
    let cleanup_task = register(&cleaner, node_info("b", 1));
    let stale_delete = fixture.backend.pause_candidate_delete();
    sleep(Duration::from_millis(1)).await;
    fixture.set_time(900);
    advance(Duration::from_secs(300)).await;
    stale_delete.arrived.notified().await;

    let restarted = fixture.node("a");
    let registration = register(&restarted, node_info("a", 2));
    sleep(Duration::from_millis(1)).await;
    stale_delete.release.notify_one();
    sleep(Duration::from_millis(1)).await;
    let candidates = cleaner.all_candidates().await.unwrap();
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
    stop(&restarted, registration).await;

    fixture.set_time(1500);
    advance(Duration::from_secs(300)).await;
    sleep(Duration::from_millis(1)).await;
    assert!(
        !fixture
            .backend
            .data
            .lock()
            .unwrap()
            .objects
            .contains_key("cluster/candidates/YQ.json")
    );
    stop(&cleaner, cleanup_task).await;
}

#[tokio::test(start_paused = true)]
async fn test_candidate_list_skips_corruption_missing_metadata_and_disappearance() {
    let fixture = Fixture::new(Backend::default()).await;
    let disappearing = fixture.node("gone");
    let registration = register(&disappearing, node_info("gone", 1));
    sleep(Duration::from_millis(1)).await;
    stop(&disappearing, registration).await;

    let reader = fixture.node("reader");
    let gate = fixture.backend.pause_next_read();
    let listing = tokio::spawn({
        let reader = reader.clone();
        async move { reader.all_candidates().await }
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

    let registration = register(&reader, node_info("reader", 1));
    sleep(Duration::from_millis(1)).await;
    {
        let mut data = fixture.backend.data.lock().unwrap();
        let (body, metadata) = data.objects["cluster/candidates/cmVhZGVy.json"].clone();
        data.objects.insert(
            "cluster/candidates/no-timestamp.json".into(),
            (body, MetadataBuilder::file(1).build()),
        );
        data.objects.insert(
            "cluster/candidates/malformed.json".into(),
            (b"invalid JSON".to_vec(), metadata),
        );
    }
    let candidates = reader.all_candidates().await.unwrap();
    assert_eq!(candidates.len(), 1);
    assert_eq!(candidates[0].addr, "reader");
    fixture.backend.data.lock().unwrap().fail_candidate_list = true;
    assert!(matches!(
        reader.all_candidates().await,
        Err(Error::ElectionCandidateStorage { .. })
    ));
    stop(&reader, registration).await;
}

#[tokio::test(start_paused = true)]
async fn test_candidate_cleanup_requires_a_usable_current_object_condition() {
    let fixture = Fixture::new(Backend::default().with_conditional_delete()).await;
    let stale = fixture.node("stale");
    let registration = register(&stale, node_info("stale", 1));
    sleep(Duration::from_millis(1)).await;
    stop(&stale, registration).await;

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

    fixture.set_time(600);
    let cleaner = fixture.node("cleaner");
    let registration = register(&cleaner, node_info("cleaner", 1));
    sleep(Duration::from_millis(1)).await;
    fixture.set_time(900);
    advance(Duration::from_secs(300)).await;
    sleep(Duration::from_millis(1)).await;
    {
        let data = fixture.backend.data.lock().unwrap();
        assert_eq!(data.candidate_lists, 1);
        assert_eq!(data.candidate_deletes, 0);
        assert!(data.objects.contains_key(path));
    }
    assert_eq!(cleaner.all_candidates().await.unwrap().len(), 1);
    stop(&cleaner, registration).await;
}

async fn publish_candidates(fixture: &Fixture, addresses: &[&str]) {
    for addr in addresses {
        let node = fixture.node(addr);
        let registration = register(&node, node_info(addr, 1));
        sleep(Duration::from_millis(1)).await;
        stop(&node, registration).await;
    }
}

#[tokio::test(start_paused = true)]
async fn test_candidate_discovery_list_and_get_share_deadline() {
    let fixture = Fixture::new(Backend::default()).await;
    publish_candidates(&fixture, &["a", "b", "c"]).await;
    let reader = fixture.node("reader");
    let list_gate = fixture.backend.pause_candidate_list();
    let slow_get = fixture
        .backend
        .pause_candidate_read("cluster/candidates/YQ.json");
    let start = tokio::time::Instant::now();
    let discovery = tokio::spawn({
        let reader = reader.clone();
        async move { reader.all_candidates().await.unwrap() }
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
    reader.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn test_candidate_discovery_list_timeout_issues_no_get() {
    let fixture = Fixture::new(Backend::default()).await;
    publish_candidates(&fixture, &["a"]).await;
    let reader = fixture.node("reader");
    let list_gate = fixture.backend.pause_candidate_list();
    let start = tokio::time::Instant::now();
    let discovery = tokio::spawn({
        let reader = reader.clone();
        async move { reader.all_candidates().await }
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
    reader.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn test_candidate_discovery_limits_gets_and_returns_list_order() {
    use base64::Engine;

    let fixture = Fixture::new(Backend::default()).await;
    let addresses = ["a", "b", "c", "d", "e", "f", "g", "h", "i"];
    publish_candidates(&fixture, &addresses).await;
    let gates = addresses.map(|addr| {
        let encoded = base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(addr);
        fixture
            .backend
            .pause_candidate_read(&format!("cluster/candidates/{encoded}.json"))
    });
    let reader = fixture.node("reader");
    let discovery = tokio::spawn({
        let reader = reader.clone();
        async move { reader.all_candidates().await.unwrap() }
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
    reader.shutdown().await;
}
