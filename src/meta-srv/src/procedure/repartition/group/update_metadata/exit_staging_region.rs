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

use std::collections::HashMap;

use common_error::ext::BoxedError;
use common_meta::ddl::drop_table::executor::DropTableExecutor;
use common_meta::rpc::router::RegionRoute;
use common_telemetry::{error, info, warn};
use snafu::{OptionExt, ResultExt};
use store_api::storage::RegionId;
use table::table_name::TableName;

use crate::error::{self, Result};
use crate::procedure::repartition::group::update_metadata::UpdateMetadata;
use crate::procedure::repartition::group::{Context, GroupId, region_routes};
use crate::procedure::repartition::plan::{SourceRegionDescriptor, TargetRegionDescriptor};
use crate::procedure::repartition::utils::update_table_route;

impl UpdateMetadata {
    /// Clears the staging mark of the group's routes and removes the routes of
    /// `retiring_region_ids`. A retiring route that is already gone was removed by an earlier run
    /// of this step.
    pub(crate) fn exit_staging_region_routes(
        group_id: GroupId,
        sources: &[SourceRegionDescriptor],
        targets: &[TargetRegionDescriptor],
        retiring_region_ids: &[RegionId],
        current_region_routes: &[RegionRoute],
    ) -> Result<Vec<RegionRoute>> {
        let mut region_routes = current_region_routes.to_vec();
        region_routes.retain(|route| !retiring_region_ids.contains(&route.region.id));
        let mut region_routes_map = region_routes
            .iter_mut()
            .map(|route| (route.region.id, route))
            .collect::<HashMap<_, _>>();

        for target in targets {
            let region_route = region_routes_map.get_mut(&target.region_id).context(
                error::RepartitionTargetRegionMissingSnafu {
                    group_id,
                    region_id: target.region_id,
                },
            )?;
            region_route.clear_leader_staging();
        }

        for source in sources {
            let region_id = source.region_id();
            if retiring_region_ids.contains(&region_id) {
                continue;
            }
            let region_route = region_routes_map.get_mut(&region_id).context(
                error::RepartitionSourceRegionMissingSnafu {
                    group_id,
                    region_id,
                },
            )?;
            region_route.clear_leader_staging();
        }

        Ok(region_routes)
    }

    /// Exits the staging regions and retires the sources pending deallocation.
    ///
    /// A retiring source stays staging and rejects writes until its route is removed here, in
    /// the same update that ends staging of the other regions: a retiring source with a route
    /// outside staging could get a Leader lease and accept writes before it is dropped. The
    /// region mapping is recorded first, since global GC finds the retired regions only through
    /// it. The update is the group's commit point, so the drop after it is best effort: a
    /// retired region without a route gets no lease, and its datanode closes it.
    ///
    /// Abort:
    /// - Table route is not physical.
    /// - Target region not found.
    /// - Source region not found.
    /// - Failed to update the table route.
    /// - Central region datanode table value not found.
    pub(crate) async fn exit_staging_regions(&self, ctx: &mut Context) -> Result<()> {
        let table_id = ctx.persistent_ctx.table_id;
        let group_id = ctx.persistent_ctx.group_id;
        let retiring_region_ids = ctx.persistent_ctx.pending_deallocate_region_ids.clone();
        ctx.update_table_repart_mapping().await?;

        let current_table_route_value = ctx.get_table_route_value().await?;
        let region_routes = region_routes(table_id, current_table_route_value.get_inner_ref())?;
        let new_region_routes = Self::exit_staging_region_routes(
            group_id,
            &ctx.persistent_ctx.sources,
            &ctx.persistent_ctx.targets,
            &retiring_region_ids,
            region_routes,
        )?;

        info!(
            "Exit staging regions for repartition, table_id: {}, group_id: {}, sources: {}, targets: {}, retired: {:?}",
            table_id,
            group_id,
            ctx.persistent_ctx.sources.len(),
            ctx.persistent_ctx.targets.len(),
            retiring_region_ids
        );

        let result = if retiring_region_ids.is_empty() {
            ctx.update_table_route(&current_table_route_value, new_region_routes)
                .await
        } else {
            update_table_route(
                &ctx.table_metadata_manager,
                table_id,
                &current_table_route_value,
                new_region_routes,
                HashMap::new(),
            )
            .await
        };
        if let Err(err) = result {
            error!(err; "Failed to update the table route during the updating metadata for repartition: {table_id}, group_id: {group_id}");
            return Err(BoxedError::new(err)).context(error::RetryLaterWithSourceSnafu {
                reason: format!(
                    "Failed to update the table route during the updating metadata for repartition: {table_id}, group_id: {group_id}"
                ),
            });
        };
        ctx.leader_region_registry
            .batch_delete(retiring_region_ids.iter().copied());

        // The prepared routes still name the datanodes when a rerun of this step finds the
        // retiring routes already removed.
        let retiring_routes = ctx
            .persistent_ctx
            .group_prepare_result
            .as_ref()
            .map(|prepared| {
                prepared
                    .source_routes
                    .iter()
                    .filter(|route| retiring_region_ids.contains(&route.region.id))
                    .cloned()
                    .collect::<Vec<_>>()
            })
            .unwrap_or_default();
        if !retiring_routes.is_empty() {
            Self::drop_retiring_regions(ctx, &retiring_routes).await;
        }

        Ok(())
    }

    async fn drop_retiring_regions(ctx: &Context, retiring_routes: &[RegionRoute]) {
        let table_id = ctx.persistent_ctx.table_id;
        let table = TableName {
            catalog_name: ctx.persistent_ctx.catalog_name.clone(),
            schema_name: ctx.persistent_ctx.schema_name.clone(),
            table_name: ctx.persistent_ctx.table_name.clone().unwrap_or_default(),
        };
        let executor = DropTableExecutor::new(table, table_id, false);
        if let Err(err) = executor
            .on_drop_regions(
                &ctx.node_manager,
                &ctx.leader_region_registry,
                retiring_routes,
                false,
                true,
                true,
            )
            .await
        {
            warn!(err; "Failed to drop retired regions of repartition group {}, table_id: {}; their datanodes close them once their routes are removed", ctx.persistent_ctx.group_id, table_id);
        }
    }
}

#[cfg(test)]
mod tests {
    use std::assert_matches;
    use std::collections::HashMap;
    use std::sync::Arc;

    use api::v1::region::region_request::Body;
    use common_meta::ddl::test_util::datanode_handler::DatanodeWatcher;
    use common_meta::error;
    use common_meta::peer::Peer;
    use common_meta::region_registry::{LeaderRegion, LeaderRegionManifestInfo};
    use common_meta::rpc::router::{LeaderState, Region, RegionRoute};
    use common_meta::test_util::MockDatanodeManager;
    use store_api::storage::RegionId;
    use tokio::sync::mpsc;
    use uuid::Uuid;

    use crate::procedure::repartition::group::GroupPrepareResult;
    use crate::procedure::repartition::group::update_metadata::UpdateMetadata;
    use crate::procedure::repartition::plan::{SourceRegionDescriptor, TargetRegionDescriptor};
    use crate::procedure::repartition::test_util::{
        TestingEnv, new_persistent_context, range_expr, test_region_route,
    };

    #[test]
    fn test_exit_staging_region_routes_keep_reject_all_writes() {
        let group_id = Uuid::new_v4();
        let table_id = 1024;
        let source_region = SourceRegionDescriptor::partitioned(
            RegionId::new(table_id, 1),
            range_expr("x", 0, 100),
        );
        let source_region_id = source_region.region_id();
        let target_region = TargetRegionDescriptor {
            region_id: RegionId::new(table_id, 2),
            partition_expr: range_expr("x", 0, 50),
        };
        let mut source_route = RegionRoute {
            region: Region {
                id: source_region_id,
                partition_expr: range_expr("x", 0, 100).as_json_str().unwrap(),
                ..Default::default()
            },
            leader_peer: Some(Peer::empty(1)),
            leader_state: Some(LeaderState::Staging),
            ..Default::default()
        };
        source_route.set_ignore_all_writes();

        let mut target_route = RegionRoute {
            region: Region {
                id: target_region.region_id,
                partition_expr: range_expr("x", 0, 50).as_json_str().unwrap(),
                ..Default::default()
            },
            leader_peer: Some(Peer::empty(1)),
            leader_state: Some(LeaderState::Staging),
            ..Default::default()
        };
        target_route.set_ignore_all_writes();

        let new_region_routes = UpdateMetadata::exit_staging_region_routes(
            group_id,
            &[source_region],
            &[target_region],
            &[],
            &[source_route, target_route],
        )
        .unwrap();

        assert!(!new_region_routes[0].is_leader_staging());
        assert!(new_region_routes[0].is_ignore_all_writes());
        assert!(!new_region_routes[1].is_leader_staging());
        assert!(new_region_routes[1].is_ignore_all_writes());
    }

    #[test]
    fn test_exit_staging_region_routes_with_reused_default_source_region() {
        let group_id = Uuid::new_v4();
        let table_id = 1024;
        let default_region_id = RegionId::new(table_id, 1);
        let source_region = SourceRegionDescriptor::Default {
            region_id: default_region_id,
        };
        let target_region = TargetRegionDescriptor {
            region_id: default_region_id,
            partition_expr: range_expr("x", 0, 50),
        };
        let target_expr = target_region.partition_expr.as_json_str().unwrap();
        let region_route = RegionRoute {
            region: Region {
                id: default_region_id,
                partition_expr: target_expr.clone(),
                ..Default::default()
            },
            leader_peer: Some(Peer::empty(1)),
            leader_state: Some(LeaderState::Staging),
            ..Default::default()
        };

        let new_region_routes = UpdateMetadata::exit_staging_region_routes(
            group_id,
            &[source_region],
            &[target_region],
            &[],
            &[region_route],
        )
        .unwrap();

        assert!(!new_region_routes[0].is_leader_staging());
        assert_eq!(new_region_routes[0].region.partition_expr, target_expr);
    }

    #[test]
    fn test_exit_staging_region_routes_remove_retiring_sources() {
        let group_id = Uuid::new_v4();
        let table_id = 1024;
        let kept_id = RegionId::new(table_id, 1);
        let retiring_id = RegionId::new(table_id, 2);
        let route = |region_id, start, end| {
            let mut route = RegionRoute {
                region: Region {
                    id: region_id,
                    partition_expr: range_expr("x", start, end).as_json_str().unwrap(),
                    ..Default::default()
                },
                leader_peer: Some(Peer::empty(1)),
                leader_state: Some(LeaderState::Staging),
                ..Default::default()
            };
            if region_id == retiring_id {
                route.set_ignore_all_writes();
            }
            route
        };
        let sources = [
            SourceRegionDescriptor::partitioned(kept_id, range_expr("x", 0, 50)),
            SourceRegionDescriptor::partitioned(retiring_id, range_expr("x", 50, 100)),
        ];
        let targets = [TargetRegionDescriptor {
            region_id: kept_id,
            partition_expr: range_expr("x", 0, 100),
        }];

        let new_region_routes = UpdateMetadata::exit_staging_region_routes(
            group_id,
            &sources,
            &targets,
            &[retiring_id],
            &[route(kept_id, 0, 100), route(retiring_id, 50, 100)],
        )
        .unwrap();
        assert_eq!(new_region_routes.len(), 1);
        assert_eq!(new_region_routes[0].region.id, kept_id);
        assert!(!new_region_routes[0].is_leader_staging());

        // A rerun after the route update finds the retiring route gone.
        let rerun = UpdateMetadata::exit_staging_region_routes(
            group_id,
            &sources,
            &targets,
            &[retiring_id],
            &new_region_routes,
        )
        .unwrap();
        assert_eq!(rerun, new_region_routes);
    }

    #[tokio::test]
    async fn test_exit_staging_regions_retires_sources_even_if_the_drop_fails() {
        let env = TestingEnv::new();
        let table_id = 1024;
        let kept_id = RegionId::new(table_id, 3);
        let retiring_id = RegionId::new(table_id, 4);
        let json = |start, end| range_expr("x", start, end).as_json_str().unwrap();
        let mut merged = test_region_route(kept_id, &json(0, 100));
        merged.set_leader_staging();
        let mut retiring = test_region_route(retiring_id, &json(50, 100));
        retiring.set_leader_staging();
        retiring.set_ignore_all_writes();
        env.create_physical_table_metadata(table_id, vec![merged.clone(), retiring.clone()])
            .await;
        let mut persistent_ctx = new_persistent_context(
            table_id,
            vec![
                SourceRegionDescriptor::partitioned(kept_id, range_expr("x", 0, 50)),
                SourceRegionDescriptor::partitioned(retiring_id, range_expr("x", 50, 100)),
            ],
            vec![TargetRegionDescriptor {
                region_id: kept_id,
                partition_expr: range_expr("x", 0, 100),
            }],
        );
        persistent_ctx.region_mapping = HashMap::from([(retiring_id, vec![kept_id])]);
        persistent_ctx.pending_deallocate_region_ids = vec![retiring_id];
        persistent_ctx.group_prepare_result = Some(GroupPrepareResult {
            source_routes: vec![merged.clone(), retiring],
            target_routes: vec![merged],
            central_region: kept_id,
            central_region_datanode: Peer::empty(1),
        });
        let (tx, mut rx) = mpsc::channel(8);
        let node_manager = Arc::new(MockDatanodeManager::new(
            DatanodeWatcher::new(tx).with_handler(|_, _| {
                error::UnexpectedSnafu {
                    err_msg: "mock error",
                }
                .fail()
            }),
        ));
        let mut ctx = env.create_context_with_node_manager(persistent_ctx, node_manager);
        let leader_region = LeaderRegion {
            datanode_id: 1,
            manifest: LeaderRegionManifestInfo::Mito {
                manifest_version: 1,
                flushed_entry_id: 0,
                topic_latest_entry_id: 0,
            },
            has_pending_tails: false,
        };
        ctx.leader_region_registry
            .batch_put(vec![(retiring_id, leader_region)]);

        UpdateMetadata::ExitStaging
            .exit_staging_regions(&mut ctx)
            .await
            .unwrap();

        let (peer, request) = rx.try_recv().unwrap();
        assert_eq!(peer.id, 1);
        assert_matches!(request.body, Some(Body::Drop(drop)) if drop.region_id == retiring_id.as_u64() && drop.partial_drop);
        let route_value = ctx.get_table_route_value().await.unwrap();
        let routes = route_value.region_routes().unwrap();
        assert_eq!(routes.len(), 1);
        assert_eq!(routes[0].region.id, kept_id);
        assert!(!routes[0].is_leader_staging());
        let mapping = ctx
            .table_metadata_manager
            .table_repart_manager()
            .get(table_id)
            .await
            .unwrap()
            .unwrap();
        assert!(mapping.src_to_dst[&retiring_id].contains(&kept_id));
        assert!(
            ctx.leader_region_registry
                .batch_get([retiring_id].into_iter())
                .is_empty()
        );
    }
}
