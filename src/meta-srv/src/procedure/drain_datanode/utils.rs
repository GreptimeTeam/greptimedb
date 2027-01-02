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

pub(crate) mod batch_aggregator;
pub(crate) mod scan;

use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::time::Duration;

use common_meta::DatanodeId;
use common_meta::affinity::{AffinityFallback, AffinityRequirements, AffinityResolver};
use common_meta::distributed_time_constants::default_distributed_time_constants;
use common_meta::key::TableMetadataManagerRef;
use common_meta::key::table_route::TableRouteValue;
use common_meta::peer::Peer;
use common_meta::rpc::router::RegionRoute;
use common_time::util::current_time_millis;
use snafu::ResultExt;
use store_api::region_engine::RegionRole;
use store_api::storage::RegionId;
use tokio::time::{Instant, sleep};

use crate::error::{self, Result};
use crate::key::NodeSchedulingRole;
use crate::metasrv::SelectorContext;
use crate::node_scheduling::NodeSchedulingManager;
use crate::procedure::drain_datanode::Context;
use crate::procedure::drain_datanode::utils::batch_aggregator::BatchAggregator;
use crate::procedure::region_migration::DEFAULT_REGION_MIGRATION_TIMEOUT;
use crate::procedure::region_migration::manager::{
    RegionMigrationManager, RegionMigrationTriggerReason,
};
use crate::procedure::region_migration::utils::RegionMigrationTaskBatch;
use crate::selector::{SelectionAffinity, common};

/// Returns the datanode's current role in the region.
pub(super) fn region_role(route: &RegionRoute, node_id: DatanodeId) -> Option<RegionRole> {
    if route.is_leader(node_id) {
        route.leader_region_role()
    } else {
        route.is_follower(node_id).then_some(RegionRole::Follower)
    }
}

/// Returns the latest route if the region still exists.
pub(super) async fn get_region_route(
    metadata: &TableMetadataManagerRef,
    region_id: RegionId,
) -> Result<Option<RegionRoute>> {
    let route = metadata
        .table_route_manager()
        .table_route_storage()
        .get(region_id.table_id())
        .await
        .context(error::TableMetadataManagerSnafu)?;
    let Some(TableRouteValue::Physical(route)) = route else {
        return Ok(None);
    };
    Ok(route
        .region_routes
        .into_iter()
        .find(|route| route.region.id == region_id))
}

/// Returns the route if the source still hosts a role covered by this drain.
pub(crate) async fn read_route_to_drain(
    metadata: &TableMetadataManagerRef,
    migration_manager: &RegionMigrationManager,
    node_id: DatanodeId,
    region_id: RegionId,
) -> Result<Option<RegionRoute>> {
    let route = get_region_route(metadata, region_id).await?;
    Ok(route.filter(|route| {
        region_role(route, node_id).is_some_and(|role| migration_manager.supports_region_role(role))
    }))
}

/// Returns the remaining drain budget or an error if the deadline has elapsed.
pub(crate) fn ensure_drain_deadline(ctx: &Context) -> Result<Duration> {
    let now = current_time_millis();
    if now < ctx.persistent_ctx.deadline_ms {
        return Ok(Duration::from_millis(
            ctx.persistent_ctx.deadline_ms.abs_diff(now),
        ));
    }

    error::ExceededDeadlineSnafu {
        operation: format!(
            "Drain datanode {}, migrated leader regions: {}, migrated follower regions: {}",
            ctx.persistent_ctx.node_id,
            ctx.volatile_ctx.migrated_leaders,
            ctx.volatile_ctx.migrated_followers
        ),
    }
    .fail()
}

/// Resolves a pinned destination once for the group and checks each region for conflicts.
pub(crate) async fn assign_pinned_peer(
    ctx: &mut Context,
    target: DatanodeId,
    routes: Vec<RegionRoute>,
) -> Result<Vec<(RegionId, Peer)>> {
    let peer = match common::active_schedulable_datanodes(&ctx.selector_ctx, None).await {
        Ok(nodes) => nodes
            .into_iter()
            .map(|node| node.peer)
            .find(|peer| peer.id == target),
        Err(error) => {
            let regions = routes
                .iter()
                .map(|route| route.region.id)
                .collect::<Vec<_>>();
            ctx.handle_migration_error(error, &regions)?;
            return Ok(Vec::new());
        }
    };

    let mut targets = Vec::with_capacity(routes.len());
    for route in routes {
        let region_id = route.region.id;
        if let Some(peer) = peer.as_ref().filter(|peer| !route.contains_peer(peer.id)) {
            targets.push((region_id, peer.clone()));
        } else {
            let regions = [region_id];
            ctx.handle_migration_error(
                no_migration_target(ctx.persistent_ctx.node_id, &regions),
                &regions,
            )?;
        }
    }
    Ok(targets)
}

/// Inputs shared by selection groups in a dispatch round.
pub(crate) struct SelectionInputs {
    affinity: Option<AffinityRequirements>,
    excluded_peer_ids: HashSet<DatanodeId>,
    /// Deadline for allowing datanode heartbeats to arrive after a leader change.
    /// Shared across selection groups so unplaceable groups do not each wait a full lease.
    candidate_deadline: Instant,
}

impl SelectionInputs {
    /// Loads affinity and the node exclusions shared by the dispatch round.
    pub(crate) async fn load(
        resolver: Option<&dyn AffinityResolver>,
        scheduling_manager: &NodeSchedulingManager,
        node_id: DatanodeId,
    ) -> Result<Self> {
        let affinity = common::resolve_datanode_affinity(resolver, node_id).await?;
        let mut excluded_peer_ids = scheduling_manager
            .list_unschedulable_node_ids(NodeSchedulingRole::Datanode)
            .await?;
        excluded_peer_ids.insert(node_id);
        Ok(Self {
            affinity,
            excluded_peer_ids,
            candidate_deadline: Instant::now() + default_distributed_time_constants().node_lease,
        })
    }
}

/// Uses the configured selector to find targets when the drain has no pinned destination.
pub(crate) async fn select_peers(
    ctx: &mut Context,
    inputs: &SelectionInputs,
    routes: Vec<RegionRoute>,
) -> Result<Vec<(RegionId, Peer)>> {
    // An unpinned drain prioritizes evacuating the node when affinity cannot be satisfied.
    let selector_ctx = SelectorContext {
        affinity_fallback: AffinityFallback::Unconstrained,
        ..ctx.selector_ctx.clone()
    };
    let mut targets = Vec::new();
    for (region_exclusions, regions) in group_regions_by_exclusions(inputs, routes) {
        targets.extend(
            select_peers_for_group(ctx, &selector_ctx, inputs, region_exclusions, regions).await?,
        );
    }
    Ok(targets)
}

/// Groups selected regions by their destination for dispatch.
pub(crate) fn build_migration_batches(
    node_id: DatanodeId,
    targets: Vec<(RegionId, Peer)>,
) -> Vec<RegionMigrationTaskBatch> {
    BatchAggregator::group(
        targets
            .into_iter()
            .map(|(region, peer)| (peer.id, (region, peer))),
    )
    .into_iter()
    .map(|(_, targets)| RegionMigrationTaskBatch {
        region_ids: targets.iter().map(|(region, _)| *region).collect(),
        from_peer: Peer::empty(node_id),
        to_peer: targets[0].1.clone(),
        // Downgrade and catchup share this batch budget.
        timeout: DEFAULT_REGION_MIGRATION_TIMEOUT,
        trigger_reason: RegionMigrationTriggerReason::Manual,
    })
    .collect()
}

fn group_regions_by_exclusions(
    inputs: &SelectionInputs,
    routes: Vec<RegionRoute>,
) -> BTreeMap<BTreeSet<DatanodeId>, Vec<RegionId>> {
    let mut groups = BTreeMap::<_, Vec<_>>::new();
    for route in routes {
        // Hosts already excluded for the whole round do not distinguish selection groups.
        let region_exclusions = route
            .leader_peer
            .iter()
            .chain(&route.follower_peers)
            .map(|peer| peer.id)
            .filter(|id| !inputs.excluded_peer_ids.contains(id))
            .collect();
        groups
            .entry(region_exclusions)
            .or_default()
            .push(route.region.id);
    }
    groups
}

async fn select_peers_for_group(
    ctx: &mut Context,
    selector_ctx: &SelectorContext,
    inputs: &SelectionInputs,
    region_exclusions: BTreeSet<DatanodeId>,
    regions: Vec<RegionId>,
) -> Result<Vec<(RegionId, Peer)>> {
    let mut exclude_peer_ids = inputs.excluded_peer_ids.clone();
    exclude_peer_ids.extend(region_exclusions);
    let mut backoff = Duration::from_millis(100);
    let peers = loop {
        ensure_drain_deadline(ctx)?;
        let peers = match common::select_peers_for_group(
            &ctx.selector,
            selector_ctx,
            SelectionAffinity::from_requirements(inputs.affinity.as_ref()),
            regions.len(),
            exclude_peer_ids.clone(),
            None,
        )
        .await
        {
            Ok(peers) => peers,
            Err(error) => {
                ctx.handle_migration_error(error, &regions)?;
                return Ok(Vec::new());
            }
        };
        let drain_remaining = ensure_drain_deadline(ctx)?;
        let candidate_remaining = inputs
            .candidate_deadline
            .saturating_duration_since(Instant::now());
        if peers.len() >= regions.len() || candidate_remaining.is_zero() {
            break peers;
        }

        // Retries the whole group before recording any unplaced regions.
        sleep(backoff.min(candidate_remaining).min(drain_remaining)).await;
        backoff = (backoff * 2).min(Duration::from_secs(1));
    };

    if peers.len() < regions.len() {
        let unplaced = &regions[peers.len()..];
        ctx.handle_migration_error(
            no_migration_target(ctx.persistent_ctx.node_id, unplaced),
            unplaced,
        )?;
    }
    Ok(regions.into_iter().zip(peers).collect())
}

fn no_migration_target(node_id: DatanodeId, regions: &[RegionId]) -> error::Error {
    error::DrainDatanodeAbortSnafu {
        node_id,
        failed_regions: regions.to_vec(),
    }
    .build()
}

#[cfg(test)]
mod tests {
    use std::collections::HashSet;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;

    use common_meta::distributed_time_constants::default_distributed_time_constants;
    use common_meta::peer::Peer;
    use common_meta::rpc::router::RegionRoute;
    use common_time::util::current_time_millis;
    use store_api::storage::RegionId;
    use tokio::time::Instant;

    use crate::error;
    use crate::key::NodeSchedulingRole;
    use crate::metasrv::SelectorContext;
    use crate::procedure::drain_datanode::test_util::{
        TestEnv, follower_region, leader_region, new_persistent_context,
    };
    use crate::procedure::drain_datanode::{Context, DrainDatanodeStrategy, utils};
    use crate::selector::{Selector, SelectorOptions};

    async fn select_target(ctx: &mut Context, route: RegionRoute) -> error::Result<Peer> {
        let mut targets = if let Some(target) = ctx.persistent_ctx.target_node_id {
            utils::assign_pinned_peer(ctx, target, vec![route]).await?
        } else {
            let inputs = utils::SelectionInputs::load(
                ctx.affinity_resolver.as_deref(),
                &ctx.node_scheduling_manager,
                ctx.persistent_ctx.node_id,
            )
            .await?;
            utils::select_peers(ctx, &inputs, vec![route]).await?
        };
        assert_eq!(targets.len(), 1);
        Ok(targets.remove(0).1)
    }

    #[derive(Default)]
    struct ShortSelector {
        peers: Vec<Peer>,
        calls: AtomicUsize,
    }

    #[async_trait::async_trait]
    impl Selector for ShortSelector {
        type Context = SelectorContext;
        type Output = Vec<Peer>;

        async fn select(
            &self,
            _ctx: &SelectorContext,
            opts: SelectorOptions<'_>,
        ) -> error::Result<Vec<Peer>> {
            assert!(self.peers.len() < opts.min_required_items());
            self.calls.fetch_add(1, Ordering::Relaxed);
            Ok(self.peers.clone())
        }
    }

    #[tokio::test(start_paused = true)]
    async fn test_candidate_wait_exhausted() {
        let env = TestEnv::new().await;
        let regions = [RegionId::new(1024, 1), RegionId::new(1024, 2)];
        let lease = default_distributed_time_constants().node_lease;
        for strategy in [
            DrainDatanodeStrategy::FailFast,
            DrainDatanodeStrategy::TryAll,
        ] {
            for peers in [vec![], vec![Peer::empty(2)]] {
                let mut ctx = env.context(new_persistent_context(None, strategy));
                let selector = Arc::new(ShortSelector {
                    peers,
                    ..Default::default()
                });
                ctx.selector = selector.clone();
                let inputs = utils::SelectionInputs::load(None, &ctx.node_scheduling_manager, 1)
                    .await
                    .unwrap();
                let routes = regions.map(|id| leader_region(id, 1)).to_vec();
                let start = Instant::now();
                let result = utils::select_peers(&mut ctx, &inputs, routes).await;
                assert!(start.elapsed() >= lease);
                assert!(start.elapsed() < lease + Duration::from_secs(1));
                assert!(selector.calls.load(Ordering::Relaxed) > 1);
                let unplaced = &regions[selector.peers.len()..];
                match strategy {
                    DrainDatanodeStrategy::FailFast => {
                        let error = result.unwrap_err();
                        assert!(!error.is_retryable());
                        assert!(matches!(
                            error,
                            error::Error::DrainDatanodeAbort { failed_regions, .. }
                                if failed_regions == unplaced
                        ));
                    }
                    DrainDatanodeStrategy::TryAll => {
                        let expected = regions
                            .into_iter()
                            .zip(selector.peers.clone())
                            .collect::<Vec<_>>();
                        assert_eq!(expected, result.unwrap());
                        assert_eq!(unplaced, ctx.volatile_ctx.failed_regions);
                    }
                }
            }
        }
    }

    #[tokio::test(start_paused = true)]
    async fn test_candidate_wait_shared_across_groups() {
        let env = TestEnv::new().await;
        let mut ctx = env.context(new_persistent_context(None, DrainDatanodeStrategy::TryAll));
        let selector = Arc::new(ShortSelector::default());
        ctx.selector = selector.clone();
        let inputs = utils::SelectionInputs::load(None, &ctx.node_scheduling_manager, 1)
            .await
            .unwrap();
        let r1 = RegionId::new(1024, 1);
        let r2 = RegionId::new(1024, 2);
        let routes = vec![leader_region(r1, 1), follower_region(r2, 2, 1)];
        let lease = default_distributed_time_constants().node_lease;
        let start = Instant::now();
        let result = utils::select_peers(&mut ctx, &inputs, routes).await;
        let elapsed = start.elapsed();
        assert!(elapsed >= lease);
        assert!(elapsed < lease + Duration::from_secs(1));
        assert!(result.unwrap().is_empty());
        assert_eq!(vec![r1, r2], ctx.volatile_ctx.failed_regions);
        assert!(selector.calls.load(Ordering::Relaxed) >= 2);
    }

    #[tokio::test]
    async fn test_drain_deadline_during_candidate_wait() {
        let env = TestEnv::new().await;
        let mut ctx = env.context(new_persistent_context(None, DrainDatanodeStrategy::TryAll));
        let selector = Arc::new(ShortSelector::default());
        ctx.selector = selector.clone();
        let inputs = utils::SelectionInputs::load(None, &ctx.node_scheduling_manager, 1)
            .await
            .unwrap();
        let routes = vec![leader_region(RegionId::new(1024, 1), 1)];
        ctx.persistent_ctx.deadline_ms = current_time_millis() + 1000;
        let error = utils::select_peers(&mut ctx, &inputs, routes)
            .await
            .unwrap_err();
        assert!(matches!(error, error::Error::ExceededDeadline { .. }));
        assert!(selector.calls.load(Ordering::Relaxed) >= 1);
        assert!(ctx.volatile_ctx.failed_regions.is_empty());
    }

    #[tokio::test]
    async fn test_automatic_migration_target_uses_configured_selector() {
        struct ConfiguredSelector;

        #[async_trait::async_trait]
        impl Selector for ConfiguredSelector {
            type Context = SelectorContext;
            type Output = Vec<Peer>;

            async fn select(
                &self,
                _ctx: &SelectorContext,
                opts: SelectorOptions<'_>,
            ) -> error::Result<Vec<Peer>> {
                assert_eq!(&HashSet::from([1, 3, 4]), opts.exclude_peer_ids());
                Ok(vec![Peer {
                    id: 5,
                    addr: "dn5:3001".to_string(),
                }])
            }
        }

        let env = TestEnv::new().await;
        env.node_scheduling_manager
            .mark_unschedulable(NodeSchedulingRole::Datanode, 4)
            .await
            .unwrap();
        let mut ctx = env.context(new_persistent_context(
            None,
            DrainDatanodeStrategy::FailFast,
        ));
        ctx.selector = Arc::new(ConfiguredSelector);

        let route = follower_region(RegionId::new(1024, 1), 1, 3);
        let peer = select_target(&mut ctx, route).await.unwrap();
        assert_eq!(5, peer.id);
        assert_eq!("dn5:3001", peer.addr);
    }

    #[tokio::test]
    async fn test_select_migration_target() {
        let env = TestEnv::new().await;
        let region_id = RegionId::new(1024, 1);

        let mut ctx = env.context(new_persistent_context(
            None,
            DrainDatanodeStrategy::FailFast,
        ));
        let peer = select_target(&mut ctx, leader_region(region_id, 1))
            .await
            .unwrap();
        assert_eq!(2, peer.id);

        let peer = select_target(&mut ctx, leader_region(region_id, 1))
            .await
            .unwrap();
        assert_eq!(3, peer.id);

        // The existing followers and the drained datanode are excluded.
        let peer = select_target(&mut ctx, follower_region(region_id, 1, 2))
            .await
            .unwrap();
        assert_eq!(3, peer.id);
        assert_eq!("dn3:3001", peer.addr);

        // A pinned target is resolved to the active peer, so it carries its address.
        ctx.persistent_ctx.target_node_id = Some(2);
        let peer = select_target(&mut ctx, leader_region(region_id, 1))
            .await
            .unwrap();
        assert_eq!(2, peer.id);
        assert_eq!("dn2:3001", peer.addr);

        // A target that is already a follower, the drained datanode itself or an
        // unschedulable datanode is rejected.
        ctx.persistent_ctx.target_node_id = Some(2);
        let error = select_target(&mut ctx, follower_region(region_id, 1, 2))
            .await
            .unwrap_err();
        assert!(matches!(error, error::Error::DrainDatanodeAbort { .. }));

        ctx.persistent_ctx.target_node_id = Some(1);
        let error = select_target(&mut ctx, leader_region(region_id, 1))
            .await
            .unwrap_err();
        assert!(matches!(error, error::Error::DrainDatanodeAbort { .. }));

        env.node_scheduling_manager
            .mark_unschedulable(NodeSchedulingRole::Datanode, 3)
            .await
            .unwrap();
        ctx.persistent_ctx.target_node_id = Some(3);
        let error = select_target(&mut ctx, leader_region(region_id, 1))
            .await
            .unwrap_err();
        assert!(matches!(error, error::Error::DrainDatanodeAbort { .. }));
    }
}
