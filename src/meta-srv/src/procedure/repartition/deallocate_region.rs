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

use std::any::Any;
use std::collections::{HashMap, HashSet};
use std::time::Duration;

use common_meta::ddl::drop_table::executor::DropTableExecutor;
use common_meta::distributed_time_constants::{
    META_LEASE_SECS, default_distributed_time_constants,
};
use common_meta::kv_backend::KvBackendRef;
use common_meta::lock_key::TableLock;
use common_meta::node_manager::NodeManagerRef;
use common_meta::region_registry::LeaderRegionRegistryRef;
use common_meta::rpc::router::RegionRoute;
use common_procedure::{Context as ProcedureContext, Status};
use common_telemetry::{info, warn};
use common_time::util::current_time_millis;
use serde::{Deserialize, Serialize};
use snafu::ResultExt;
use store_api::storage::{RegionId, TableId};
use table::table_name::TableName;
use table::table_reference::TableReference;
use tokio::time::Instant;

use crate::discovery::utils::{build_active_filter, find_datanode_lease_value};
use crate::error::{self, Result};
use crate::procedure::repartition::group::region_routes;
use crate::procedure::repartition::repartition_end::RepartitionEnd;
use crate::procedure::repartition::{Context, State};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DeallocateRegion;

#[async_trait::async_trait]
#[typetag::serde]
impl State for DeallocateRegion {
    async fn next(
        &mut self,
        ctx: &mut Context,
        procedure_ctx: &ProcedureContext,
    ) -> Result<(Box<dyn State>, Status)> {
        let timer = Instant::now();
        let region_to_deallocate = ctx
            .persistent_ctx
            .plans
            .iter()
            .map(|p| p.pending_deallocate_region_ids.len())
            .sum::<usize>();
        if region_to_deallocate == 0 {
            ctx.update_deallocate_region_elapsed(timer.elapsed());
            return Ok((Box::new(RepartitionEnd), Status::executing(false)));
        }

        let table_id = ctx.persistent_ctx.table_id;
        let pending_deallocate_region_ids = ctx
            .persistent_ctx
            .plans
            .iter()
            .flat_map(|p| p.pending_deallocate_region_ids.iter())
            .cloned()
            .collect::<HashSet<_>>();
        let dealloc_count = pending_deallocate_region_ids.len();
        info!(
            "Deallocating regions for repartition, table_id: {}, count: {}, regions: {:?}",
            table_id, dealloc_count, pending_deallocate_region_ids
        );

        let table_lock = TableLock::Write(table_id).into();
        let _guard = procedure_ctx.provider.acquire_lock(&table_lock).await;
        Self::deallocate(ctx, &pending_deallocate_region_ids).await?;

        ctx.update_deallocate_region_elapsed(timer.elapsed());
        Ok((Box::new(RepartitionEnd), Status::executing(true)))
    }

    fn as_any(&self) -> &dyn Any {
        self
    }
}

impl DeallocateRegion {
    /// Drops `region_ids` and removes their routes, skipping the drop of those on datanodes
    /// whose lease expired. The caller holds the table lock.
    pub(crate) async fn deallocate(ctx: &Context, region_ids: &HashSet<RegionId>) -> Result<()> {
        let table_id = ctx.persistent_ctx.table_id;
        let table_route_value = ctx.get_table_route_value().await?;
        let deallocating_regions = {
            let region_routes = region_routes(table_id, &table_route_value)?;
            Self::filter_deallocatable_region_routes(table_id, region_routes, region_ids)
        };

        let table_ref = TableReference::full(
            &ctx.persistent_ctx.catalog_name,
            &ctx.persistent_ctx.schema_name,
            &ctx.persistent_ctx.table_name,
        );
        // Memory guards are not required here,
        // because the table metadata still contains routes for the deallocating regions.
        if let Err(err) = Self::deallocate_regions(
            &ctx.node_manager,
            &ctx.leader_region_registry,
            table_ref.into(),
            table_id,
            &deallocating_regions,
        )
        .await
        {
            // The context is created after this metasrv became leader and reset its in-memory
            // store, so its age bounds how long this metasrv has been leader. On step-down the
            // store is reset before the runners are aborted, so a running step may briefly see
            // no leases with an old context. It may then skip dropping a live retired source,
            // which only leaves its files behind: the source rejects all writes and its data
            // was handed to the targets.
            let (reachable, unreachable) = Self::split_by_datanode_lease(
                &ctx.in_memory,
                deallocating_regions,
                ctx.start_time.elapsed(),
            )
            .await?;
            if unreachable.is_empty() {
                return Err(err);
            }
            // A retiring source on a datanode whose lease expired can never be dropped there,
            // and keeping its staging route would block failover forever. Its data was handed
            // to the targets, it rejects all writes, and without a route it never gets a lease
            // again, so the datanode closes it once it comes back.
            warn!(
                err;
                "Skip dropping regions on datanodes whose lease expired, removing their routes, table_id: {}, regions: {:?}",
                table_id,
                unreachable.iter().map(|r| r.region.id).collect::<Vec<_>>()
            );
            Self::deallocate_regions(
                &ctx.node_manager,
                &ctx.leader_region_registry,
                table_ref.into(),
                table_id,
                &reachable,
            )
            .await?;
        }

        // Safety: the table route must be physical, so we can safely unwrap the region routes.
        let region_routes = table_route_value.region_routes().unwrap();
        let new_region_routes = Self::generate_region_routes(region_routes, region_ids);
        ctx.update_table_route(&table_route_value, new_region_routes, HashMap::new())
            .await?;
        ctx.invalidate_table_cache().await?;
        Ok(())
    }

    pub(crate) async fn deallocate_regions(
        node_manager: &NodeManagerRef,
        leader_region_registry: &LeaderRegionRegistryRef,
        table: TableName,
        table_id: TableId,
        region_routes: &[RegionRoute],
    ) -> Result<()> {
        let executor = DropTableExecutor::new(table, table_id, false);
        // Note: Consider adding an option to forcefully drop the physical region,
        // which would involve dropping all logical regions associated with that physical region.
        executor
            .on_drop_regions(
                node_manager,
                leader_region_registry,
                region_routes,
                false,
                true,
                true,
            )
            .await
            .context(error::DeallocateRegionsSnafu { table_id })?;

        Ok(())
    }

    /// Splits `region_routes` into those whose leader datanode may still be alive and those
    /// whose leader datanode lease has expired.
    async fn split_by_datanode_lease(
        in_memory: &KvBackendRef,
        region_routes: Vec<RegionRoute>,
        leader_tenure: Duration,
    ) -> Result<(Vec<RegionRoute>, Vec<RegionRoute>)> {
        // The datanode lease is as long as the region lease, and it is stamped when metasrv
        // receives a heartbeat, before the region lease handler grants leases in reply. The
        // datanode counts a granted lease from when it sent that heartbeat, so once the
        // datanode lease expires, every region lease the datanode holds has expired too.
        let datanode_lease = default_distributed_time_constants().datanode_lease;
        let is_alive = build_active_filter(datanode_lease);
        // The lease is missing when the datanode has not sent a heartbeat since the in-memory
        // store was reset on leader change. The previous leader may have granted region leases
        // until its own leader lease ran out, so a missing lease only counts as expired once
        // this metasrv has been leader for longer than both leases.
        let missing_lease_expired =
            leader_tenure > datanode_lease + Duration::from_secs(META_LEASE_SECS);
        let now = current_time_millis();
        let mut expired_by_peer = HashMap::new();
        let mut reachable = Vec::with_capacity(region_routes.len());
        let mut unreachable = Vec::new();
        for route in region_routes {
            let Some(peer_id) = route.leader_peer.as_ref().map(|p| p.id) else {
                reachable.push(route);
                continue;
            };
            let lease_expired = match expired_by_peer.get(&peer_id) {
                Some(lease_expired) => *lease_expired,
                None => {
                    let lease_expired = find_datanode_lease_value(in_memory, peer_id)
                        .await?
                        .map_or(missing_lease_expired, |lease| !is_alive(now, &lease));
                    expired_by_peer.insert(peer_id, lease_expired);
                    lease_expired
                }
            };
            if lease_expired {
                unreachable.push(route);
            } else {
                reachable.push(route);
            }
        }
        Ok((reachable, unreachable))
    }

    pub(crate) fn filter_deallocatable_region_routes(
        table_id: TableId,
        region_routes: &[RegionRoute],
        pending_deallocate_region_ids: &HashSet<RegionId>,
    ) -> Vec<RegionRoute> {
        let region_routes_map = region_routes
            .iter()
            .map(|r| (r.region.id, r.clone()))
            .collect::<HashMap<_, _>>();
        pending_deallocate_region_ids
            .iter()
            .filter_map(|region_id| match region_routes_map.get(region_id) {
                Some(region_route) => Some(region_route.clone()),
                None => {
                    warn!(
                        "Region {} not found during deallocate regions for table {:?}",
                        region_id, table_id
                    );
                    None
                }
            })
            .collect::<Vec<_>>()
    }

    pub(crate) fn generate_region_routes(
        region_routes: &[RegionRoute],
        pending_deallocate_region_ids: &HashSet<RegionId>,
    ) -> Vec<RegionRoute> {
        // Safety: the table route must be physical, so we can safely unwrap the region routes.
        region_routes
            .iter()
            .filter(|r| !pending_deallocate_region_ids.contains(&r.region.id))
            .cloned()
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashSet;
    use std::sync::Arc;
    use std::time::{Duration, Instant};

    use api::region::RegionResponse;
    use api::v1::meta::DatanodeWorkloads;
    use api::v1::meta::heartbeat_request::NodeWorkloads;
    use api::v1::region::RegionRequest;
    use api::v1::region::region_request::Body;
    use common_meta::ddl::test_util::datanode_handler::{
        DatanodeWatcher, RetryErrorDatanodeHandler,
    };
    use common_meta::distributed_time_constants::{
        META_LEASE_SECS, default_distributed_time_constants,
    };
    use common_meta::peer::Peer;
    use common_meta::rpc::router::{Region, RegionRoute};
    use common_meta::rpc::store::PutRequest;
    use common_meta::test_util::MockDatanodeManager;
    use store_api::storage::{RegionId, TableId};
    use tokio::sync::mpsc;

    use crate::error::Error;
    use crate::key::{DatanodeLeaseKey, LeaseValue};
    use crate::procedure::repartition::deallocate_region::DeallocateRegion;
    use crate::procedure::repartition::plan::RepartitionPlanEntry;
    use crate::procedure::repartition::test_util::{
        TestingEnv, current_parent_region_routes, new_parent_context,
    };
    use crate::procedure::repartition::{Context, State};

    fn test_region_routes(table_id: TableId) -> Vec<RegionRoute> {
        vec![
            RegionRoute {
                region: Region {
                    id: RegionId::new(table_id, 1),
                    ..Default::default()
                },
                leader_peer: Some(Peer::empty(1)),
                ..Default::default()
            },
            RegionRoute {
                region: Region {
                    id: RegionId::new(table_id, 2),
                    ..Default::default()
                },
                leader_peer: Some(Peer::empty(2)),
                ..Default::default()
            },
        ]
    }

    #[test]
    fn test_filter_deallocatable_region_routes() {
        let table_id = 1024;
        let region_routes = test_region_routes(table_id);
        let pending_deallocate_region_ids = HashSet::from([RegionId::new(table_id, 1)]);
        let deallocatable_region_routes = DeallocateRegion::filter_deallocatable_region_routes(
            table_id,
            &region_routes,
            &pending_deallocate_region_ids,
        );
        assert_eq!(deallocatable_region_routes.len(), 1);
        assert_eq!(
            deallocatable_region_routes[0].region.id,
            RegionId::new(table_id, 1)
        );
    }

    #[test]
    fn test_generate_region_routes() {
        let table_id = 1024;
        let region_routes = test_region_routes(table_id);
        let pending_deallocate_region_ids = HashSet::from([RegionId::new(table_id, 1)]);
        let new_region_routes = DeallocateRegion::generate_region_routes(
            &region_routes,
            &pending_deallocate_region_ids,
        );
        assert_eq!(new_region_routes.len(), 1);
        assert_eq!(new_region_routes[0].region.id, RegionId::new(table_id, 2));
    }

    #[tokio::test]
    async fn test_next_drops_retired_regions_with_partial_drop() {
        let env = TestingEnv::new();
        let table_id = 1024;
        env.create_physical_table_metadata(table_id, test_region_routes(table_id))
            .await;

        let (tx, mut rx) = mpsc::channel(8);
        let node_manager = Arc::new(MockDatanodeManager::new(DatanodeWatcher::new(tx)));
        let mut ctx = new_parent_context(&env, node_manager, table_id);
        ctx.persistent_ctx.plans = vec![RepartitionPlanEntry {
            group_id: uuid::Uuid::new_v4(),
            source_regions: vec![],
            target_regions: vec![],
            allocated_region_ids: vec![],
            pending_deallocate_region_ids: vec![RegionId::new(table_id, 1)],
            transition_map: vec![],
            original_target_routes: vec![],
        }];

        DeallocateRegion
            .next(&mut ctx, &TestingEnv::procedure_context())
            .await
            .unwrap();

        // The datanode drops a retired region that its lease left a follower only for a
        // partial drop.
        let (peer, request) = rx.try_recv().unwrap();
        assert_eq!(peer.id, 1);
        let Some(Body::Drop(drop)) = request.body else {
            panic!("expected a drop request, got {:?}", request.body);
        };
        assert_eq!(drop.region_id, RegionId::new(table_id, 1).as_u64());
        assert!(drop.partial_drop);
        assert!(rx.try_recv().is_err());
    }

    #[tokio::test]
    async fn test_next_retryable_when_deallocate_regions_retry_later() {
        let env = TestingEnv::new();
        let table_id = 1024;
        let original_routes = test_region_routes(table_id);

        env.create_physical_table_metadata(table_id, original_routes.clone())
            .await;

        let node_manager = Arc::new(MockDatanodeManager::new(RetryErrorDatanodeHandler));
        let mut ctx = new_parent_context(&env, node_manager, table_id);
        ctx.persistent_ctx.plans = vec![RepartitionPlanEntry {
            group_id: uuid::Uuid::new_v4(),
            source_regions: vec![],
            target_regions: vec![],
            allocated_region_ids: vec![],
            pending_deallocate_region_ids: vec![RegionId::new(table_id, 1)],
            transition_map: vec![],
            original_target_routes: vec![],
        }];

        let mut state = DeallocateRegion;

        let err = state
            .next(&mut ctx, &TestingEnv::procedure_context())
            .await
            .unwrap_err();

        assert!(matches!(err, Error::DeallocateRegions { .. }));
        assert!(err.is_retryable());
        assert_eq!(current_parent_region_routes(&ctx).await, original_routes);
    }

    /// Returns a context where regions 1 (led by datanode 1, which fails every request) and
    /// 2 (led by datanode 2, followed by datanode 3) are pending deallocation, and the route
    /// of region 3, which is kept.
    async fn new_context_with_unreachable_datanode(
        env: &TestingEnv,
        table_id: TableId,
        tx: mpsc::Sender<(Peer, RegionRequest)>,
    ) -> (Context, RegionRoute) {
        let mut region_routes = test_region_routes(table_id);
        region_routes[1].follower_peers = vec![Peer::empty(3)];
        let kept_route = RegionRoute {
            region: Region {
                id: RegionId::new(table_id, 3),
                ..Default::default()
            },
            leader_peer: Some(Peer::empty(2)),
            ..Default::default()
        };
        region_routes.push(kept_route.clone());
        env.create_physical_table_metadata(table_id, region_routes)
            .await;

        let node_manager = Arc::new(MockDatanodeManager::new(
            DatanodeWatcher::new(tx).with_handler(|peer, _| {
                if peer.id == 1 {
                    return common_meta::error::UnexpectedSnafu {
                        err_msg: "datanode unreachable",
                    }
                    .fail();
                }
                Ok(RegionResponse::new(0))
            }),
        ));
        let mut ctx = new_parent_context(env, node_manager, table_id);
        ctx.persistent_ctx.plans = vec![RepartitionPlanEntry {
            group_id: uuid::Uuid::new_v4(),
            source_regions: vec![],
            target_regions: vec![],
            allocated_region_ids: vec![],
            pending_deallocate_region_ids: vec![
                RegionId::new(table_id, 1),
                RegionId::new(table_id, 2),
            ],
            transition_map: vec![],
            original_target_routes: vec![],
        }];
        (ctx, kept_route)
    }

    #[tokio::test]
    async fn test_next_removes_routes_of_regions_on_lease_expired_datanodes() {
        let env = TestingEnv::new();
        let table_id = 1024;
        let (tx, mut rx) = mpsc::channel(8);
        let (mut ctx, kept_route) = new_context_with_unreachable_datanode(&env, table_id, tx).await;
        let expired_lease = LeaseValue {
            timestamp_millis: 0,
            node_addr: String::new(),
            workloads: NodeWorkloads::Datanode(DatanodeWorkloads { types: vec![] }),
        };
        ctx.in_memory
            .put(PutRequest {
                key: DatanodeLeaseKey { node_id: 1 }.try_into().unwrap(),
                value: expired_lease.try_into().unwrap(),
                prev_kv: false,
            })
            .await
            .unwrap();

        DeallocateRegion
            .next(&mut ctx, &TestingEnv::procedure_context())
            .await
            .unwrap();

        assert_eq!(current_parent_region_routes(&ctx).await, vec![kept_route]);
        // The failed drop returns before closing followers, so only the retry of the
        // reachable regions closes the follower of region 2.
        let mut closed_on_peer_3 = false;
        while let Ok((peer, request)) = rx.try_recv() {
            if let Some(Body::Close(close)) = request.body {
                closed_on_peer_3 |=
                    peer.id == 3 && close.region_id == RegionId::new(table_id, 2).as_u64();
            }
        }
        assert!(closed_on_peer_3);
    }

    #[tokio::test]
    async fn test_next_keeps_error_on_missing_lease_until_leader_tenure_exceeds_leases() {
        let env = TestingEnv::new();
        let table_id = 1024;
        let (tx, _rx) = mpsc::channel(8);
        let (mut ctx, _) = new_context_with_unreachable_datanode(&env, table_id, tx).await;
        let original_routes = current_parent_region_routes(&ctx).await;

        let err = DeallocateRegion
            .next(&mut ctx, &TestingEnv::procedure_context())
            .await
            .unwrap_err();
        assert!(matches!(err, Error::DeallocateRegions { .. }));
        assert_eq!(current_parent_region_routes(&ctx).await, original_routes);

        ctx.start_time = Instant::now()
            .checked_sub(
                default_distributed_time_constants().datanode_lease
                    + Duration::from_secs(META_LEASE_SECS + 1),
            )
            .unwrap();
        DeallocateRegion
            .next(&mut ctx, &TestingEnv::procedure_context())
            .await
            .unwrap();
        assert_eq!(
            current_parent_region_routes(&ctx).await,
            original_routes[2..].to_vec()
        );
    }
}
