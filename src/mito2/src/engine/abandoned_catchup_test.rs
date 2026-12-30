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

//! Tests for catchups whose caller gave up.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use api::v1::ColumnSchema;
use rstest::rstest;
use store_api::ManifestVersion;
use store_api::region_engine::{RegionEngine, RegionRole};
use store_api::region_request::{RegionCatchupRequest, RegionRequest};
use store_api::storage::RegionId;

use crate::config::MitoConfig;
use crate::engine::MitoEngine;
use crate::engine::lease_test::promote_to_await_leader_lease;
use crate::engine::object_store_wal_test::{
    CANDIDATE_LEASE_ID, count_rows, create_leased_region_on, is_replaced, new_engine, put_range,
    wait_until,
};
use crate::error::Error;
use crate::region::MitoRegionRef;
use crate::test_util::{CreateRequestBuilder, TestEnv, flush_region, rows_schema};

const NODE_ID: u64 = 0;
const REGION_ID: RegionId = RegionId::new(1, 1);
/// Longer than any test runs.
const LEASE: Duration = Duration::from_secs(600);

/// Sends the catchup in a batch, as the datanode does, and gives up on it once `delayed` returns
/// by dropping the future, as the datanode's timeout does when it fires.
async fn give_up(
    engine: &MitoEngine,
    region_id: RegionId,
    request: RegionCatchupRequest,
    delayed: impl Future<Output = ()>,
) {
    tokio::select! {
        result = engine.handle_batch_catchup_requests(1, vec![(region_id, request)]) => {
            panic!("the catchups ended: {result:?}")
        }
        () = delayed => {}
    }
}

async fn catch_up(engine: &MitoEngine, region_id: RegionId, request: RegionCatchupRequest) {
    let responses = engine
        .handle_batch_catchup_requests(1, vec![(region_id, request)])
        .await;
    responses.unwrap().pop().unwrap().1.unwrap();
}

async fn wait_for_catchup_end(engine: &MitoEngine, region_id: RegionId) -> MitoRegionRef {
    let region = || engine.get_region(region_id).unwrap();
    wait_until(|| {
        !region().state_control().is_catching_up() && !engine.is_region_catching_up(region_id)
    })
    .await;
    region()
}

fn grant_candidate_lease(engine: &MitoEngine, region_id: RegionId) {
    let now = Instant::now();
    let role = RegionRole::Follower;
    engine
        .set_region_role_with_lease(region_id, role, now, now + LEASE, Some(CANDIDATE_LEASE_ID))
        .unwrap();
}

/// The catchup of an upgrade instruction that takes the region over from [NODE_ID].
fn upgrade_request() -> RegionCatchupRequest {
    RegionCatchupRequest {
        set_writable: true,
        source_node_id: Some(NODE_ID),
        candidate_lease_id: Some(CANDIDATE_LEASE_ID),
        ..Default::default()
    }
}

/// Creates an engine whose writes need a lease, and an empty region that leads on it and whose
/// manifest is published `conditional`ly or not.
async fn create_region(env: &mut TestEnv, conditional: bool) -> (MitoEngine, Vec<ColumnSchema>) {
    let region_id = REGION_ID;
    let (engine, schema) = if conditional {
        let (engine, _) = new_engine(env).await;
        let (_, schema, _) = create_leased_region_on(&engine, region_id).await;
        (engine, schema)
    } else {
        let engine = env.create_engine(MitoConfig::default()).await;
        engine.require_write_lease();
        engine.renew_node_lease(Instant::now() + LEASE);
        let request = CreateRequestBuilder::new().build();
        let schema = rows_schema(&request);
        engine
            .handle_request(region_id, RegionRequest::Create(request))
            .await
            .unwrap();
        (engine, schema)
    };
    let region = engine.get_region(region_id).unwrap();
    assert_eq!(
        conditional,
        region.manifest_ctx.is_conditional_publication()
    );
    (engine, schema)
}

/// As [create_region], with 3 flushed rows.
async fn create_flushed_region(env: &mut TestEnv, conditional: bool) -> MitoEngine {
    let (engine, schema) = create_region(env, conditional).await;
    put_range(&engine, REGION_ID, &schema, 0, 3).await;
    flush_region(&engine, REGION_ID, None).await;
    engine
}

/// An abandoned catchup that replays this node's WAL does not make the region writable, whether
/// its manifest is published `conditional`ly, so the catchup would commit first, or not. The next
/// catchup does. With `again`, the region awaits the Leader lease of an earlier promotion and is
/// caught up again into a replacement.
#[rstest]
#[tokio::test]
async fn test_abandoned_replaying_catchup(
    #[values(false, true)] conditional: bool,
    #[values(false, true)] again: bool,
) {
    let mut env = TestEnv::with_prefix("abandoned-replaying-catchup").await;
    let engine = create_flushed_region(&mut env, conditional).await;
    let region_id = REGION_ID;
    if again {
        promote_to_await_leader_lease(&engine, region_id).await;
    } else {
        engine
            .set_region_role(region_id, RegionRole::Follower)
            .unwrap();
    }
    assert_abandoned_then_retried(&engine, region_id, None, conditional, again).await;
}

/// As [test_abandoned_replaying_catchup], for a takeover that catches the region up again and
/// receives its candidate lease after its caller gave up.
#[tokio::test]
async fn test_abandoned_takeover_again() {
    let mut env = TestEnv::with_prefix("abandoned-takeover-again").await;
    let region_id = REGION_ID;
    let engine = create_flushed_region(&mut env, true).await;
    promote_to_await_leader_lease(&engine, region_id).await;
    // The only node with a WAL here is the engine's own.
    assert_abandoned_then_retried(&engine, region_id, Some(NODE_ID), true, true).await;
}

/// An abandoned catchup that does not make the region writable still replaces it.
#[tokio::test]
async fn test_abandoned_catchup_without_promotion() {
    let mut env = TestEnv::with_prefix("abandoned-catchup-without-promotion").await;
    let region_id = REGION_ID;
    let (engine, _) = create_region(&mut env, true).await;
    promote_to_await_leader_lease(&engine, region_id).await;
    let region = engine.get_region(region_id).unwrap();
    let mut request = upgrade_request();
    request.set_writable = false;
    give_up_before_manifest_read(&engine, &region, request).await;

    let replacement = wait_for_catchup_end(&engine, region_id).await;
    assert!(!Arc::ptr_eq(&region, &replacement));
    assert!(replacement.is_follower());
}

/// A catchup whose caller gives up while its commit waits for the manifest lock commits nothing
/// and fails, whether the manifest is published `conditional`ly or not.
#[rstest]
#[tokio::test]
async fn test_catchup_abandoned_at_the_manifest_lock(#[values(false, true)] conditional: bool) {
    let mut env = TestEnv::with_prefix("catchup-abandoned-at-lock").await;
    let (engine, _) = create_region(&mut env, conditional).await;
    let region = engine.get_region(REGION_ID).unwrap();
    engine
        .set_region_role(REGION_ID, RegionRole::Follower)
        .unwrap();
    let version = region.manifest_ctx.manifest_version().await;
    let abandoned = AtomicBool::new(false);
    let manager = region.manifest_ctx.manifest_manager.write().await;
    let commit = region
        .manifest_ctx
        .commit_catchup(|| abandoned.load(Ordering::Relaxed));
    tokio::pin!(commit);
    assert!(futures::poll!(&mut commit).is_pending());
    abandoned.store(true, Ordering::Relaxed);
    drop(manager);

    let error = commit.await.err().unwrap();
    assert!(matches!(error, Error::CatchupAbandoned { .. }), "{error:?}");
    assert_eq!(version, region.manifest_ctx.manifest_version().await);
}

/// Gives up on a catchup that the worker began and holds where it reads the manifest of `region`.
async fn give_up_before_manifest_read(
    engine: &MitoEngine,
    region: &MitoRegionRef,
    request: RegionCatchupRequest,
) {
    let _manager = region.manifest_ctx.manifest_manager.write().await;
    let delayed = wait_until(|| region.state_control().is_catching_up());
    give_up(engine, region.region_id, request, delayed).await;
}

/// Gives up on a catchup of the region, a takeover if it names a `source`, before it commits or
/// promotes, and asserts that it does neither. Then asserts that the same catchup, retried,
/// promotes the region, commits first if `commits`, and catches it up `again` into a replacement.
async fn assert_abandoned_then_retried(
    engine: &MitoEngine,
    region_id: RegionId,
    source: Option<u64>,
    commits: bool,
    again: bool,
) {
    let region = engine.get_region(region_id).unwrap();
    let version = region.manifest_ctx.manifest_version().await;
    // A catchup again commits through its unregistered replacement, so read the storage.
    let stored = || async { region.manifest_ctx.latest_stored_version().await.unwrap() };
    assert_eq!(version, stored().await);
    let mut request = upgrade_request();
    request.source_node_id = source;
    let leases = engine.inner.workers.granted_leases();
    if source.is_some() {
        let delayed = wait_until(|| leases.is_waiting(region_id));
        give_up(engine, region_id, request, delayed).await;
        grant_candidate_lease(engine, region_id);
    } else {
        give_up_before_manifest_read(engine, &region, request).await;
    }

    let kept = wait_for_catchup_end(engine, region_id).await;
    assert!(Arc::ptr_eq(&region, &kept));
    assert!(kept.is_follower());
    assert_eq!(version, stored().await);

    if source.is_some() {
        let grant = async {
            wait_until(|| leases.is_waiting(region_id)).await;
            grant_candidate_lease(engine, region_id);
        };
        tokio::join!(catch_up(engine, region_id, request), grant);
    } else {
        catch_up(engine, region_id, request).await;
    }
    assert_eq!(again, is_replaced(engine, &kept));
    let promoted = engine.get_region(region_id).unwrap();
    assert!(promoted.is_writable());
    assert_eq!(
        version + ManifestVersion::from(commits),
        promoted.manifest_ctx.manifest_version().await
    );
    assert_eq!(3, count_rows(engine, region_id).await);
}
