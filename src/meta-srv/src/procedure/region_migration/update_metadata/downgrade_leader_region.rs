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

use common_error::ext::BoxedError;
use common_meta::lock_key::TableLock;
use common_meta::rpc::router::LeaderState;
use common_procedure::ContextProviderRef;
use common_telemetry::{error, info};
use snafu::ResultExt;

use crate::error::{self, Result};
use crate::procedure::region_migration::Context;
use crate::procedure::region_migration::update_metadata::UpdateMetadata;

impl UpdateMetadata {
    /// Downgrades the leader region.
    ///
    /// Abort(non-retry):
    /// - TableRoute is not found.
    ///
    /// Retry:
    /// - Failed to update [TableRouteValue](common_meta::key::table_route::TableRouteValue).
    /// - Failed to retrieve the metadata of table.
    ///
    /// About the failure of updating the [TableRouteValue](common_meta::key::table_route::TableRouteValue):
    ///
    /// - There may be another [RegionMigrationProcedure](crate::procedure::region_migration::RegionMigrationProcedure)
    ///   that is executed concurrently for **other region**.
    ///   It will only update **other region** info. Therefore, It's safe to retry after failure.
    ///
    /// - There is no other DDL procedure executed concurrently for the current table.
    pub async fn downgrade_leader_region(
        &self,
        ctx: &mut Context,
        ctx_provider: &ContextProviderRef,
    ) -> Result<()> {
        let table_metadata_manager = ctx.table_metadata_manager.clone();
        let from_peer_id = ctx.persistent_ctx.from_peer.id;
        let table_regions = ctx.persistent_ctx.table_regions();

        for (table_id, regions) in table_regions {
            let table_lock = TableLock::Write(table_id).into();
            let _guard = ctx_provider.acquire_lock(&table_lock).await;

            let current_table_route_value = ctx.get_table_route_value(table_id).await?;
            let owner_terms = table_metadata_manager
                .update_leader_region_status(table_id, &current_table_route_value, |route| {
                    if regions.contains(&route.region.id)
                        && route
                            .leader_peer
                            .as_ref()
                            .is_some_and(|leader_peer| leader_peer.id == from_peer_id)
                    {
                        Some(Some(LeaderState::Downgrading))
                    } else {
                        None
                    }
                })
                .await
                .context(error::TableMetadataManagerSnafu)
                .inspect_err(|err| error!(err; "Failed to update the table route during the downgrading leader region, regions: {regions:?}, from_peer_id: {from_peer_id}"))
                .map_err(BoxedError::new)
                .with_context(|_| error::RetryLaterWithSourceSnafu {
                    reason: format!(
                        "Failed to update the table route during the downgrading leader region, regions: {regions:?}, from_peer_id: {from_peer_id}"
                    ),
                })?;
            info!(
                "Downgrading leader region table route success, table_id: {table_id}, regions: {regions:?}, from_peer_id: {from_peer_id}, owner_terms: {owner_terms:?}"
            );
            ctx.volatile_ctx.owner_terms.extend(owner_terms);
        }

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::assert_matches;
    use std::collections::HashMap;
    use std::pin::pin;
    use std::sync::Arc;

    use api::v1::region::{RegionRequest, region_request};
    use common_meta::ddl::drop_table::{DropTableProcedure, DropTableState};
    use common_meta::ddl::test_util::datanode_handler::DatanodeWatcher;
    use common_meta::key::test_utils::new_test_table_info;
    use common_meta::peer::Peer;
    use common_meta::rpc::ddl::DropTableTask;
    use common_meta::rpc::router::{Region, RegionOwnership, RegionRoute};
    use common_meta::test_util::{MockDatanodeManager, new_ddl_context_with_kv_backend};
    use common_procedure::Procedure;
    use common_procedure_test::MockContextProvider;
    use futures::poll;
    use store_api::storage::RegionId;

    use crate::error::Error;
    use crate::procedure::region_migration::downgrade_leader_region::DowngradeLeaderRegion;
    use crate::procedure::region_migration::test_util::{self, TestingEnv, new_procedure_context};
    use crate::procedure::region_migration::update_metadata::UpdateMetadata;
    use crate::procedure::region_migration::{ContextFactory, PersistentContext, State};

    fn new_persistent_context() -> PersistentContext {
        test_util::new_persistent_context(1, 2, RegionId::new(1024, 1))
    }

    #[test]
    fn test_state_serialization() {
        let state = UpdateMetadata::Downgrade;
        let expected = r#"{"UpdateMetadata":"Downgrade"}"#;
        assert_eq!(expected, serde_json::to_string(&state).unwrap());
    }

    #[tokio::test]
    async fn test_table_route_is_not_found_error() {
        let state = UpdateMetadata::Downgrade;
        let env = TestingEnv::new();
        let persistent_context = new_persistent_context();
        let mut ctx = env.context_factory().new_context(persistent_context);
        let provider = Arc::new(MockContextProvider::new(HashMap::new())) as _;

        let err = state
            .downgrade_leader_region(&mut ctx, &provider)
            .await
            .unwrap_err();

        assert_matches!(err, Error::TableRouteNotFound { .. });

        assert!(!err.is_retryable());
    }

    #[tokio::test]
    async fn test_only_downgrade_from_peer() {
        let mut state = Box::new(UpdateMetadata::Downgrade);
        let persistent_context = new_persistent_context();

        let env = TestingEnv::new();
        let mut ctx = env.context_factory().new_context(persistent_context);
        let table_id = ctx.persistent_ctx.region_ids[0].table_id();

        let table_info = new_test_table_info(1024);
        let region_routes = vec![RegionRoute {
            region: Region::new_test(RegionId::new(1024, 1)),
            leader_peer: Some(Peer::empty(1024)),
            ..Default::default()
        }];

        env.create_physical_table_metadata(table_info, region_routes)
            .await;

        let table_metadata_manager = env.table_metadata_manager();

        let procedure_ctx = new_procedure_context();
        let (next, _) = state.next(&mut ctx, &procedure_ctx).await.unwrap();

        let _ = next
            .as_any()
            .downcast_ref::<DowngradeLeaderRegion>()
            .unwrap();

        let latest_table_route = table_metadata_manager
            .table_route_manager()
            .table_route_storage()
            .get(table_id)
            .await
            .unwrap()
            .unwrap();

        // It should remain unchanged.
        assert_eq!(latest_table_route.version().unwrap(), 0);
        assert!(!latest_table_route.region_routes().unwrap()[0].is_leader_downgrading());
    }

    #[tokio::test]
    async fn test_next_downgrade_leader_region_state() {
        let mut state = Box::new(UpdateMetadata::Downgrade);
        let persistent_context = new_persistent_context();
        let from_peer = persistent_context.from_peer.clone();

        let env = TestingEnv::new();
        let mut ctx = env.context_factory().new_context(persistent_context);
        let table_id = ctx.persistent_ctx.region_ids[0].table_id();

        let table_info = new_test_table_info(1024);
        let ownership = RegionOwnership {
            owner_term: 1 << 60,
            leader_start_term: 5,
        };
        // The second region is not migrated.
        let region_routes = [1, 2]
            .map(|region_number| RegionRoute {
                region: Region::new_test(RegionId::new(1024, region_number)),
                leader_peer: Some(from_peer.clone()),
                ownership: Some(ownership),
                ..Default::default()
            })
            .to_vec();

        env.create_physical_table_metadata(table_info, region_routes.clone())
            .await;

        let table_metadata_manager = env.table_metadata_manager();

        let procedure_ctx = new_procedure_context();
        let (next, _) = state.next(&mut ctx, &procedure_ctx).await.unwrap();

        let _ = next
            .as_any()
            .downcast_ref::<DowngradeLeaderRegion>()
            .unwrap();

        let latest_table_route = table_metadata_manager
            .table_route_manager()
            .table_route_storage()
            .get(table_id)
            .await
            .unwrap()
            .unwrap();

        let latest_region_routes = latest_table_route.region_routes().unwrap();
        assert!(latest_region_routes[0].is_leader_downgrading());
        assert_eq!(
            latest_region_routes[0].ownership,
            Some(RegionOwnership {
                owner_term: ownership.owner_term + 1,
                ..ownership
            })
        );
        assert_eq!(latest_region_routes[1], region_routes[1]);

        // Another migration target gets its own term, although the leader is already downgrading.
        ctx.persistent_ctx.to_peer = Peer::empty(3);
        UpdateMetadata::Downgrade
            .next(&mut ctx, &procedure_ctx)
            .await
            .unwrap();
        let latest_table_route = table_metadata_manager
            .table_route_manager()
            .table_route_storage()
            .get(table_id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            latest_table_route.region_routes().unwrap()[0].ownership,
            Some(RegionOwnership {
                owner_term: ownership.owner_term + 2,
                ..ownership
            })
        );
    }

    #[tokio::test]
    async fn test_downgrade_waits_for_running_drop_of_logical_table() {
        let env = TestingEnv::new();
        let mut ctx = env.context_factory().new_context(new_persistent_context());
        let region_routes = vec![RegionRoute {
            region: Region::new_test(RegionId::new(1024, 1)),
            leader_peer: Some(Peer::empty(1)),
            ..Default::default()
        }];
        env.create_physical_table_metadata(new_test_table_info(1024), region_routes.clone())
            .await;
        let is_downgrading = async || {
            let storage = env.table_metadata_manager().table_route_manager();
            let (_, route) = storage.get_physical_table_route(1024).await.unwrap();
            route.region_routes[0].is_leader_downgrading()
        };

        // The channel is full, so the datanode does not answer until the test receives.
        let (tx, mut rx) = tokio::sync::mpsc::channel(1);
        tx.try_send((Peer::default(), RegionRequest::default()))
            .unwrap();
        let node_manager = Arc::new(MockDatanodeManager::new(DatanodeWatcher::new(tx)));
        let ddl_context = new_ddl_context_with_kv_backend(node_manager, env.kv_backend());
        let task = DropTableTask {
            catalog: "greptime".to_string(),
            schema: "public".to_string(),
            table: "logical".to_string(),
            table_id: 1025,
            drop_if_exists: false,
        };
        let mut drop_table = DropTableProcedure::new(task, ddl_context);
        drop_table.data.state = DropTableState::DatanodeDropRegions;
        drop_table.data.physical_table_id = Some(1024);
        drop_table.data.physical_region_routes = region_routes;

        let procedure_ctx = new_procedure_context();
        let mut drop_regions = pin!(drop_table.execute(&procedure_ctx));
        assert!(poll!(&mut drop_regions).is_pending());
        let state = UpdateMetadata::Downgrade;
        let mut downgrade = pin!(state.downgrade_leader_region(&mut ctx, &procedure_ctx.provider));
        assert!(poll!(&mut downgrade).is_pending());
        assert!(!is_downgrading().await);

        rx.recv().await.unwrap();
        drop_regions.await.unwrap();
        let (peer, request) = rx.recv().await.unwrap();
        assert_eq!(peer.id, 1);
        assert_matches!(request.body, Some(region_request::Body::Drop(_)));
        downgrade.await.unwrap();
        assert!(is_downgrading().await);
    }
}
