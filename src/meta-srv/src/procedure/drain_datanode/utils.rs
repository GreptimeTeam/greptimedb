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

use common_meta::DatanodeId;
use common_meta::affinity::AffinityRequirements;
use common_meta::key::TableMetadataManagerRef;
use common_meta::key::table_route::TableRouteValue;
use common_meta::peer::Peer;
use common_meta::rpc::router::RegionRoute;
use common_time::util::current_time_millis;
use snafu::ResultExt;
use store_api::region_engine::RegionRole;
use store_api::storage::RegionId;

use crate::error::{self, Result};
use crate::key::NodeSchedulingRole;
use crate::procedure::drain_datanode::Context;
use crate::procedure::region_migration::utils as migration_utils;
use crate::selector::{SelectionAffinity, SelectorOptionsBuilder, common};

/// Returns the datanode's current role in the region.
pub(super) fn region_role(route: &RegionRoute, node_id: DatanodeId) -> Option<RegionRole> {
    if route
        .leader_peer
        .as_ref()
        .is_some_and(|peer| peer.id == node_id)
    {
        route.leader_region_role()
    } else {
        migration_utils::is_follower_peer(route, node_id).then_some(RegionRole::Follower)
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
pub(super) async fn region_to_drain(
    ctx: &mut Context,
    region_id: RegionId,
) -> Result<Option<RegionRoute>> {
    let route = get_region_route(&ctx.table_metadata_manager, region_id).await?;
    Ok(route.filter(|route| {
        region_role(route, ctx.persistent_ctx.node_id)
            .is_some_and(|role| ctx.region_migration_manager.supports_region_role(role))
    }))
}

/// Returns an error if the drain exceeded its deadline.
pub(crate) fn ensure_drain_deadline(ctx: &Context) -> Result<()> {
    if current_time_millis() < ctx.persistent_ctx.deadline_ms {
        return Ok(());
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

/// Resolves the explicit destination if it can receive this region.
pub(crate) async fn select_pinned_target(
    ctx: &mut Context,
    target: DatanodeId,
    route: &RegionRoute,
) -> Result<Peer> {
    let peer = common::active_schedulable_datanodes(&ctx.selector_ctx, None)
        .await?
        .into_iter()
        .map(|datanode| datanode.peer)
        .find(|peer| peer.id == target && !migration_utils::datanode_hosts_region(route, peer.id));
    peer.ok_or_else(|| no_migration_target(ctx.persistent_ctx.node_id, &[route.region.id]))
}

/// Inputs shared by automatic selections in a dispatch round.
pub(crate) struct AutomaticSelectionInputs {
    affinity: Option<AffinityRequirements>,
    unavailable_node_ids: HashSet<DatanodeId>,
}

impl AutomaticSelectionInputs {
    /// Loads affinity and the node exclusions shared by the dispatch round.
    pub(crate) async fn load(ctx: &mut Context) -> Result<Self> {
        let source = ctx.persistent_ctx.node_id;
        let affinity =
            common::resolve_migration_affinity(ctx.affinity_resolver.as_deref(), source).await?;
        let mut unavailable_node_ids = ctx
            .node_scheduling_manager
            .list_unschedulable_node_ids(NodeSchedulingRole::Datanode)
            .await?;
        unavailable_node_ids.insert(source);
        Ok(Self {
            affinity,
            unavailable_node_ids,
        })
    }
}

/// Selects together regions in a scan group that have the same existing peers.
pub(crate) async fn select_automatic_targets(
    ctx: &mut Context,
    inputs: &AutomaticSelectionInputs,
    routes: Vec<RegionRoute>,
) -> Result<Vec<(RegionId, Peer)>> {
    let mut groups = BTreeMap::<BTreeSet<_>, Vec<_>>::new();
    for route in routes {
        // Hosts already excluded for the whole round do not distinguish selection groups.
        let host_ids = route
            .leader_peer
            .iter()
            .chain(&route.follower_peers)
            .map(|peer| peer.id)
            .filter(|id| !inputs.unavailable_node_ids.contains(id))
            .collect();
        groups.entry(host_ids).or_default().push(route.region.id);
    }

    let mut targets = Vec::new();
    for (host_ids, regions) in groups {
        let mut exclude_peer_ids = inputs.unavailable_node_ids.clone();
        exclude_peer_ids.extend(host_ids);
        let options = SelectorOptionsBuilder::new(SelectionAffinity::from_requirements(
            inputs.affinity.as_ref(),
        ))
        .min_required_items(regions.len())
        .allow_duplication(true)
        .exclude_peer_ids(exclude_peer_ids)
        .build();
        let peers = match ctx.selector.select(&ctx.selector_ctx, options).await {
            Ok(peers) => peers,
            Err(error::Error::NoEnoughAvailableNode { .. }) => Vec::new(),
            Err(error) => {
                ctx.handle_migration_error(error, &regions)?;
                continue;
            }
        };
        if peers.len() < regions.len() {
            let unplaced = &regions[peers.len()..];
            let error = no_migration_target(ctx.persistent_ctx.node_id, unplaced);
            ctx.handle_migration_error(error, unplaced)?;
        }
        targets.extend(regions.into_iter().zip(peers));
    }
    Ok(targets)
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

    use common_meta::peer::Peer;
    use common_meta::rpc::router::RegionRoute;
    use store_api::storage::RegionId;

    use crate::error;
    use crate::key::NodeSchedulingRole;
    use crate::metasrv::SelectorContext;
    use crate::procedure::drain_datanode::test_util::{
        TestEnv, follower_region, leader_region, new_persistent_context,
    };
    use crate::procedure::drain_datanode::{Context, DrainDatanodeStrategy, utils};
    use crate::selector::{Selector, SelectorOptions};

    async fn select_target(ctx: &mut Context, route: RegionRoute) -> error::Result<Peer> {
        if let Some(target) = ctx.persistent_ctx.target_node_id {
            return utils::select_pinned_target(ctx, target, &route).await;
        }
        let inputs = utils::AutomaticSelectionInputs::load(ctx).await?;
        let mut targets = utils::select_automatic_targets(ctx, &inputs, vec![route]).await?;
        assert_eq!(targets.len(), 1);
        Ok(targets.remove(0).1)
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
