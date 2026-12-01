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

use common_meta::DatanodeId;
use common_meta::key::TableMetadataManagerRef;
use common_meta::key::table_route::TableRouteValue;
use common_meta::peer::Peer;
use common_meta::rpc::router::RegionRoute;
use common_time::util::current_time_millis;
use snafu::ResultExt;
use store_api::region_engine::RegionRole;
use store_api::storage::RegionId;

use crate::error::{self, Result};
use crate::metasrv::SelectorContext;
use crate::procedure::drain_datanode::Context;
use crate::procedure::region_migration::utils as migration_utils;
use crate::selector::common;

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

/// Selects the pinned or lowest-ID schedulable datanode that does not host the region.
pub(crate) async fn select_migration_target(
    selector_ctx: &SelectorContext,
    node_id: DatanodeId,
    target_node_id: Option<DatanodeId>,
    route: &RegionRoute,
) -> Result<Peer> {
    let target = common::active_schedulable_datanodes(selector_ctx, None)
        .await?
        .into_iter()
        .map(|datanode| datanode.peer)
        .filter(|peer| target_node_id.is_none_or(|target| peer.id == target))
        .filter(|peer| !migration_utils::datanode_hosts_region(route, peer.id))
        .min_by_key(|peer| peer.id);

    match target {
        Some(peer) => Ok(peer),
        None => error::DrainDatanodeAbortSnafu {
            node_id,
            failed_regions: vec![route.region.id],
        }
        .fail(),
    }
}

#[cfg(test)]
mod tests {
    use store_api::storage::RegionId;

    use crate::error;
    use crate::key::NodeSchedulingRole;
    use crate::procedure::drain_datanode::test_util::{
        TestEnv, follower_region, leader_region, new_persistent_context,
    };
    use crate::procedure::drain_datanode::{DrainDatanodeStrategy, utils};

    #[tokio::test]
    async fn test_select_migration_target() {
        let env = TestEnv::new().await;
        let region_id = RegionId::new(1024, 1);

        let mut ctx = env.context(new_persistent_context(
            None,
            DrainDatanodeStrategy::FailFast,
        ));
        let peer = utils::select_migration_target(
            &ctx.selector_ctx,
            ctx.persistent_ctx.node_id,
            ctx.persistent_ctx.target_node_id,
            &leader_region(region_id, 1),
        )
        .await
        .unwrap();
        assert_eq!(2, peer.id);

        // The existing followers and the drained datanode are excluded.
        let peer = utils::select_migration_target(
            &ctx.selector_ctx,
            ctx.persistent_ctx.node_id,
            ctx.persistent_ctx.target_node_id,
            &follower_region(region_id, 1, 2),
        )
        .await
        .unwrap();
        assert_eq!(3, peer.id);
        assert_eq!("dn3:3001", peer.addr);

        // A pinned target is resolved to the active peer, so it carries its address.
        ctx.persistent_ctx.target_node_id = Some(2);
        let peer = utils::select_migration_target(
            &ctx.selector_ctx,
            ctx.persistent_ctx.node_id,
            ctx.persistent_ctx.target_node_id,
            &leader_region(region_id, 1),
        )
        .await
        .unwrap();
        assert_eq!(2, peer.id);
        assert_eq!("dn2:3001", peer.addr);

        // A target that is already a follower, the drained datanode itself or an
        // unschedulable datanode is rejected.
        ctx.persistent_ctx.target_node_id = Some(2);
        let error = utils::select_migration_target(
            &ctx.selector_ctx,
            ctx.persistent_ctx.node_id,
            ctx.persistent_ctx.target_node_id,
            &follower_region(region_id, 1, 2),
        )
        .await
        .unwrap_err();
        assert!(matches!(error, error::Error::DrainDatanodeAbort { .. }));

        ctx.persistent_ctx.target_node_id = Some(1);
        let error = utils::select_migration_target(
            &ctx.selector_ctx,
            ctx.persistent_ctx.node_id,
            ctx.persistent_ctx.target_node_id,
            &leader_region(region_id, 1),
        )
        .await
        .unwrap_err();
        assert!(matches!(error, error::Error::DrainDatanodeAbort { .. }));

        env.node_scheduling_manager
            .mark_unschedulable(NodeSchedulingRole::Datanode, 3)
            .await
            .unwrap();
        ctx.persistent_ctx.target_node_id = Some(3);
        let error = utils::select_migration_target(
            &ctx.selector_ctx,
            ctx.persistent_ctx.node_id,
            ctx.persistent_ctx.target_node_id,
            &leader_region(region_id, 1),
        )
        .await
        .unwrap_err();
        assert!(matches!(error, error::Error::DrainDatanodeAbort { .. }));
    }
}
