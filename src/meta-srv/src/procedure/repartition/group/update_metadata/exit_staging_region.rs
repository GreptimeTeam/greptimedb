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
use common_meta::key::DeserializedValueWithBytes;
use common_meta::key::table_route::TableRouteValue;
use common_meta::rpc::router::RegionRoute;
use common_telemetry::{error, info, warn};
use snafu::{OptionExt, ResultExt};
use store_api::storage::RegionId;
use table::table_name::TableName;

use crate::error::{self, Result};
use crate::procedure::repartition::deallocate_region::DeallocateRegion;
use crate::procedure::repartition::group::update_metadata::UpdateMetadata;
use crate::procedure::repartition::group::{Context, GroupId, region_routes};
use crate::procedure::repartition::plan::{SourceRegionDescriptor, TargetRegionDescriptor};
use crate::procedure::repartition::utils::{
    build_split_metadata_txn, is_private_split_committed, prepare_table_route_update,
    update_split_metadata, update_table_route,
};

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

    /// Exits the staging regions and removes the routes of the sources pending deallocation in
    /// one route update, the group's commit point. Global GC needs the region mapping by
    /// the time a source disappears from the routes. Returns the routes of the
    /// retired regions, which the caller drops on a best-effort basis.
    ///
    /// Abort:
    /// - Table route is not physical.
    /// - Target region not found.
    /// - Source region not found.
    /// - Central region datanode table value not found.
    /// - The route holds only some of the targets of a private split, or changed after the source
    ///   became staging without publishing all of them.
    ///
    /// Retry:
    /// - Failed to update the table route. If a private split only lost the reply, the next attempt
    ///   finds its targets in the route.
    pub(crate) async fn exit_staging_regions(&self, ctx: &mut Context) -> Result<Vec<RegionRoute>> {
        let table_id = ctx.persistent_ctx.table_id;
        let group_id = ctx.persistent_ctx.group_id;
        let retiring_region_ids = &ctx.persistent_ctx.pending_deallocate_region_ids;
        if ctx.persistent_ctx.is_private_split() {
            let current = ctx.get_table_route_value().await?;
            return Self::publish_private_split(ctx, &current).await;
        }

        ctx.update_table_repart_mapping().await?;
        let current_table_route_value = ctx.get_table_route_value().await?;
        let region_routes = region_routes(table_id, current_table_route_value.get_inner_ref())?;
        let new_region_routes = Self::exit_staging_region_routes(
            group_id,
            &ctx.persistent_ctx.sources,
            &ctx.persistent_ctx.targets,
            retiring_region_ids,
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

        // Safety: prepare result is set in [RepartitionStart] state. It still names the
        // datanodes when a rerun of this step finds the retiring routes already removed.
        let prepare_result = ctx.persistent_ctx.group_prepare_result.as_ref().unwrap();
        Ok(prepare_result
            .source_routes
            .iter()
            .filter(|route| retiring_region_ids.contains(&route.region.id))
            .cloned()
            .collect())
    }

    /// Replaces the fenced source with its targets and records the source for GC in one CAS.
    async fn publish_private_split(
        ctx: &Context,
        current: &DeserializedValueWithBytes<TableRouteValue>,
    ) -> Result<Vec<RegionRoute>> {
        let table_id = ctx.persistent_ctx.table_id;
        let prepared =
            ctx.persistent_ctx
                .group_prepare_result
                .as_ref()
                .context(error::UnexpectedSnafu {
                    violated: "Missing prepared private split routes",
                })?;
        let source = prepared.central_region;
        let routes = region_routes(table_id, current)?;
        // A previous CAS may have succeeded even though its response was lost.
        if is_private_split_committed(routes, source, &prepared.target_routes)? {
            return Ok(prepared.source_routes.clone());
        }

        let split = ctx
            .volatile_ctx
            .private_split
            .as_ref()
            .context(error::UnexpectedSnafu {
                violated: "Missing private split preparation",
            })?;
        // Any update after the source became staging, such as a rollback, raised the version.
        split.check_version(current, true)?;

        let targets = prepared.target_routes.iter().cloned().map(|mut route| {
            route.clear_leader_staging();
            route
        });
        let published = routes
            .iter()
            .filter(|r| r.region.id != source)
            .cloned()
            .chain(targets)
            .collect::<Vec<_>>();

        let manager = &ctx.table_metadata_manager;
        let (region_info, wal_options) = prepare_table_route_update(
            manager,
            table_id,
            current,
            &published,
            split.wal_options.clone(),
        )
        .await?;
        let options = region_info.region_options.clone();
        let (route_txn, _) = manager
            .build_update_table_route_txn(
                table_id,
                region_info,
                current,
                published,
                &options,
                &wal_options,
            )
            .context(error::TableMetadataManagerSnafu)?;

        let target_ids: Vec<_> = prepared.target_routes.iter().map(|r| r.region.id).collect();
        let txn =
            build_split_metadata_txn(manager, table_id, route_txn, source, &target_ids).await?;
        // Include the lock wait and all metadata reads in the cutover budget.
        ctx.next_operation_timeout()
            .context(error::ExceededDeadlineSnafu {
                operation: "Commit private split",
            })?;
        update_split_metadata(manager, table_id, txn).await?;
        Ok(prepared.source_routes.clone())
    }

    /// Returns the drop of the regions retired by the group. A region the drop misses has no
    /// route, so it gets no lease and its datanode closes it; GC reclaims its files.
    pub(crate) fn drop_retired_regions(
        ctx: &Context,
        retired_routes: Vec<RegionRoute>,
    ) -> impl Future<Output = ()> + Send + 'static {
        let node_manager = ctx.node_manager.clone();
        let leader_region_registry = ctx.leader_region_registry.clone();
        let table_id = ctx.persistent_ctx.table_id;
        let group_id = ctx.persistent_ctx.group_id;
        let table = TableName {
            catalog_name: ctx.persistent_ctx.catalog_name.clone(),
            schema_name: ctx.persistent_ctx.schema_name.clone(),
            table_name: ctx.persistent_ctx.table_name.clone().unwrap_or_default(),
        };
        async move {
            if let Err(err) = DeallocateRegion::deallocate_regions(
                &node_manager,
                &leader_region_registry,
                table,
                table_id,
                &retired_routes,
            )
            .await
            {
                warn!(err; "Failed to drop the regions retired by repartition group {}, table_id: {}", group_id, table_id);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::assert_matches;
    use std::collections::{BTreeMap, BTreeSet, HashMap};
    use std::sync::Arc;
    use std::time::Duration;

    use api::v1::region::region_request::Body;
    use common_meta::ddl::test_util::datanode_handler::DatanodeWatcher;
    use common_meta::error;
    use common_meta::key::datanode_table::DatanodeTableKey;
    use common_meta::peer::Peer;
    use common_meta::rpc::router::{LeaderState, Region, RegionOwnership, RegionRoute};
    use common_meta::test_util::MockDatanodeManager;
    use common_meta::wal_provider::RegionWalOptions;
    use common_wal::options::WalOptions;
    use store_api::storage::RegionId;
    use tokio::sync::mpsc;
    use uuid::Uuid;

    use crate::procedure::repartition::group::repartition_start::RepartitionStart;
    use crate::procedure::repartition::group::update_metadata::UpdateMetadata;
    use crate::procedure::repartition::group::{Context, GroupPrepareResult, State};
    use crate::procedure::repartition::plan::{SourceRegionDescriptor, TargetRegionDescriptor};
    use crate::procedure::repartition::test_util::{
        TestingEnv, new_persistent_context, new_private_split, range_expr, test_region_route,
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

    #[tokio::test]
    async fn test_exit_staging_regions_retires_sources_even_if_the_drop_fails() {
        let env = TestingEnv::new();
        let table_id = 1024;
        let kept_id = RegionId::new(table_id, 3);
        let retiring_id = RegionId::new(table_id, 4);
        let json = |start, end| range_expr("x", start, end).as_json_str().unwrap();
        let mut merged = test_region_route(kept_id, &json(0, 100));
        merged.set_leader_staging();
        let ownership = Some(RegionOwnership {
            owner_term: 6,
            leader_start_term: 5,
        });
        merged.ownership = ownership;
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

        let retired = UpdateMetadata::ExitStaging
            .exit_staging_regions(&mut ctx)
            .await
            .unwrap();
        UpdateMetadata::drop_retired_regions(&ctx, retired).await;

        let (peer, request) = rx.try_recv().unwrap();
        assert_eq!(peer.id, 1);
        assert_matches!(request.body, Some(Body::Drop(drop)) if drop.region_id == retiring_id.as_u64() && drop.partial_drop);
        let route_value = ctx.get_table_route_value().await.unwrap();
        let routes = route_value.region_routes().unwrap();
        assert_eq!(routes.len(), 1);
        assert_eq!(routes[0].region.id, kept_id);
        assert!(!routes[0].is_leader_staging());
        assert_eq!(routes[0].ownership, ownership);
        let mapping = ctx
            .table_metadata_manager
            .table_repart_manager()
            .get(table_id)
            .await
            .unwrap()
            .unwrap();
        assert!(mapping.src_to_dst[&retiring_id].contains(&kept_id));
    }

    const TABLE_ID: u32 = 1024;

    /// Returns the context of a split whose new regions exist and whose source is staging.
    async fn staged_private_split(env: &TestingEnv) -> Context {
        let (persistent_ctx, split) = new_private_split(env, TABLE_ID).await;
        let mut ctx = env.create_context(persistent_ctx);
        ctx.volatile_ctx.private_split = Some(Box::new(split));
        RepartitionStart
            .next(&mut ctx, &TestingEnv::procedure_context())
            .await
            .unwrap();
        UpdateMetadata::ApplyStaging
            .apply_staging_regions(&mut ctx)
            .await
            .unwrap();
        ctx
    }

    async fn region_mapping(ctx: &Context) -> Option<BTreeMap<RegionId, BTreeSet<RegionId>>> {
        ctx.table_metadata_manager
            .table_repart_manager()
            .get(TABLE_ID)
            .await
            .unwrap()
            .map(|value| value.src_to_dst)
    }

    /// Returns the regions and the WAL options that each datanode of the split is assigned.
    async fn assigned_regions(ctx: &Context) -> Vec<Option<(Vec<u32>, RegionWalOptions)>> {
        let mut assigned = vec![];
        for datanode in [1, 12, 14] {
            let value = ctx
                .table_metadata_manager
                .datanode_table_manager()
                .get(&DatanodeTableKey::new(datanode, TABLE_ID))
                .await
                .unwrap();
            assigned.push(value.map(|value| (value.regions, value.region_info.region_wal_options)));
        }
        assigned
    }

    #[tokio::test]
    async fn test_private_split_publishes_every_target_once() {
        let env = TestingEnv::new();
        let mut ctx = staged_private_split(&env).await;
        let staged = ctx.get_table_route_value().await.unwrap();
        let mut expected = staged.region_routes().unwrap()[1..].to_vec();
        let prepared = ctx.persistent_ctx.group_prepare_result.as_ref().unwrap();
        expected.extend(prepared.target_routes.clone());
        for route in &mut expected {
            route.clear_leader_staging();
        }
        // The source is a target of an earlier split, which GC still has to clean up.
        let [earlier, source] = [0, 1].map(|number| RegionId::new(TABLE_ID, number));
        ctx.table_metadata_manager
            .table_repart_manager()
            .update_mappings(TABLE_ID, &HashMap::from([(earlier, vec![source])]))
            .await
            .unwrap();
        let retired = UpdateMetadata::ExitStaging
            .exit_staging_regions(&mut ctx)
            .await
            .unwrap();
        let retired_ids: Vec<_> = retired.iter().map(|r| r.region.id).collect();
        assert_eq!(retired_ids, [source]);

        let published = ctx.get_table_route_value().await.unwrap();
        assert_eq!(published.region_routes().unwrap(), &expected);
        // Every datanode gets the WAL options of the whole table, without the retired source.
        let wal_options = HashMap::from([2, 3, 4, 7].map(|n| (n, WalOptions::RaftEngine)));
        assert_eq!(
            assigned_regions(&ctx).await,
            [vec![2], vec![3], vec![4, 7]].map(|regions| Some((regions, wal_options.clone())))
        );
        let targets = [2, 3, 4].map(|number| RegionId::new(TABLE_ID, number));
        assert_eq!(
            region_mapping(&ctx).await.unwrap(),
            BTreeMap::from([
                (earlier, BTreeSet::from([source])),
                (source, BTreeSet::from(targets)),
            ])
        );

        // The reply of the committed transaction was lost, and the split has run out of time since.
        ctx.persistent_ctx.timeout = Duration::ZERO;
        let replayed = UpdateMetadata::ExitStaging
            .exit_staging_regions(&mut ctx)
            .await
            .unwrap();
        assert_eq!(replayed, retired);
        let current = ctx.get_table_route_value().await.unwrap();
        assert_eq!(current.get_raw_bytes(), published.get_raw_bytes());
    }

    #[tokio::test]
    async fn test_private_split_does_not_publish_after_its_deadline() {
        let env = TestingEnv::new();
        let mut ctx = staged_private_split(&env).await;
        let staged = ctx.get_table_route_value().await.unwrap();
        ctx.persistent_ctx.timeout = Duration::ZERO;
        ctx.start_time -= Duration::from_millis(1);
        let err = UpdateMetadata::ExitStaging
            .exit_staging_regions(&mut ctx)
            .await
            .unwrap_err();
        assert_matches!(err, crate::error::Error::ExceededDeadline { .. });
        let current = ctx.get_table_route_value().await.unwrap();
        assert_eq!(current.get_raw_bytes(), staged.get_raw_bytes());
        assert!(region_mapping(&ctx).await.is_none());
    }

    #[tokio::test]
    async fn test_private_split_does_not_publish_over_a_rollback() {
        let env = TestingEnv::new();
        let mut ctx = staged_private_split(&env).await;
        let staged = ctx.get_table_route_value().await.unwrap();
        let assigned = assigned_regions(&ctx).await;
        // The parent rolls the split back while its commit is on the way, and the next
        // repartition of the table makes the source staging again.
        let mut current = staged.get_raw_bytes();
        for state in [None, Some(LeaderState::Staging)] {
            let route = ctx.get_table_route_value().await.unwrap();
            ctx.table_metadata_manager
                .update_leader_region_status(TABLE_ID, &route, |_| Some(state))
                .await
                .unwrap();
            let updated = ctx.get_table_route_value().await.unwrap().get_raw_bytes();
            assert_ne!(updated, current);
            current = updated;

            let err = UpdateMetadata::publish_private_split(&ctx, &staged)
                .await
                .unwrap_err();
            assert!(err.is_retryable());
            let err = UpdateMetadata::ExitStaging
                .exit_staging_regions(&mut ctx)
                .await
                .unwrap_err();
            assert!(!err.is_retryable());
            let route = ctx.get_table_route_value().await.unwrap();
            assert_eq!(route.get_raw_bytes(), current);
        }
        assert!(region_mapping(&ctx).await.is_none());
        assert_eq!(assigned_regions(&ctx).await, assigned);
    }
}
