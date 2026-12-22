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
use snafu::{OptionExt, ResultExt, ensure};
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
    /// - Failed to update the table route.
    /// - Central region datanode table value not found.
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

    /// Replaces the fenced source with both targets and records the source for GC in one CAS.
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
        // A rollback advances the version even if the source was not yet staged.
        split.check_version(current, true)?;
        ensure!(
            routes
                .iter()
                .any(|r| r.region.id == source && r.is_leader_staging()),
            error::UnexpectedSnafu {
                violated: format!("Private split source {source} is not staged"),
            }
        );

        let mut published = Vec::with_capacity(routes.len() + 1);
        published.extend(routes.iter().filter(|r| r.region.id != source).cloned());
        published.extend(prepared.target_routes.iter().cloned().map(|mut route| {
            route.clear_leader_staging();
            route
        }));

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

        let txn = build_split_metadata_txn(manager, table_id, route_txn, |mapping| {
            mapping
                .src_to_dst
                .entry(source)
                .or_default()
                .extend(prepared.target_routes.iter().map(|route| route.region.id));
        })
        .await?;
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
    use common_error::mock::MockError;
    use common_error::status_code::StatusCode;
    use common_meta::ddl::test_util::datanode_handler::DatanodeWatcher;
    use common_meta::error;
    use common_meta::key::datanode_table::DatanodeTableKey;
    use common_meta::node_manager::NodeManagerRef;
    use common_meta::peer::Peer;
    use common_meta::rpc::router::{LeaderState, Region, RegionRoute};
    use common_meta::test_util::MockDatanodeManager;
    use common_procedure::{Error as ProcedureError, Procedure, ProcedureId, ProcedureState};
    use common_wal::options::{WAL_OPTIONS_KEY, WalOptions};
    use store_api::storage::RegionId;
    use tokio::sync::mpsc;
    use uuid::Uuid;

    use crate::procedure::repartition::dispatch::Dispatch;
    use crate::procedure::repartition::group::update_metadata::UpdateMetadata;
    use crate::procedure::repartition::group::{Context, GroupPrepareResult, PrivateSplit};
    use crate::procedure::repartition::plan::{
        RepartitionPlanEntry, SourceRegionDescriptor, TargetRegionDescriptor,
    };
    use crate::procedure::repartition::repartition_end::RepartitionEnd;
    use crate::procedure::repartition::test_util::{
        TestingEnv, assert_parent_state, current_parent_region_routes, extract_subprocedure_ids,
        new_parent_context, new_persistent_context, range_expr, test_region_route,
    };
    use crate::procedure::repartition::{Context as ParentContext, RepartitionProcedure};
    use crate::procedure::test_util::{procedure_context_with_receivers, procedure_state_receiver};

    const TABLE_ID: u32 = 1024;

    fn id(number: u32) -> RegionId {
        RegionId::new(TABLE_ID, number)
    }

    /// Stops at the route snapshot a child would use after both delta imports.
    async fn staged_private_split(
        env: &TestingEnv,
        nodes: NodeManagerRef,
    ) -> (RepartitionProcedure, Context, ProcedureId) {
        let expr = range_expr("x", 0, 100);
        let source = test_region_route(id(1), &expr.as_json_str().unwrap());
        env.create_physical_table_metadata(TABLE_ID, vec![source.clone()])
            .await;
        let mut parent = new_parent_context(env, nodes, TABLE_ID);
        let current = parent.get_table_route_value().await.unwrap();
        parent.reserve_region_numbers(&current, 2).await.unwrap();
        let reserved = parent.get_table_route_value().await.unwrap();
        let mut group = new_persistent_context(
            TABLE_ID,
            vec![SourceRegionDescriptor::partitioned(id(1), expr)],
            vec![
                TargetRegionDescriptor {
                    region_id: id(2),
                    partition_expr: range_expr("x", 0, 50),
                },
                TargetRegionDescriptor {
                    region_id: id(3),
                    partition_expr: range_expr("x", 50, 100),
                },
            ],
        );
        let target_routes = group
            .targets
            .iter()
            .zip([11, 12])
            .map(|(target, peer)| {
                let mut route = test_region_route(
                    target.region_id,
                    &target.partition_expr.as_json_str().unwrap(),
                );
                route.leader_peer = Some(Peer::empty(peer));
                route.set_leader_staging();
                route
            })
            .collect::<Vec<_>>();
        group.allocated_region_ids = vec![id(2), id(3)];
        group
            .region_mapping
            .insert(id(1), group.allocated_region_ids.clone());
        group.pending_deallocate_region_ids = vec![id(1)];
        group.group_prepare_result = Some(GroupPrepareResult {
            source_routes: vec![source],
            target_routes: target_routes.clone(),
            central_region: id(1),
            central_region_datanode: Peer::empty(1),
        });
        parent.persistent_ctx.plans.push(RepartitionPlanEntry {
            group_id: group.group_id,
            source_regions: group.sources.clone(),
            target_regions: group.targets.clone(),
            allocated_region_ids: group.allocated_region_ids.clone(),
            pending_deallocate_region_ids: group.pending_deallocate_region_ids.clone(),
            transition_map: vec![vec![0, 1]],
            original_target_routes: vec![],
        });
        let split = PrivateSplit {
            original_version: reserved.version().unwrap(),
            table_info: parent.get_table_info_value().await.unwrap().table_info,
            target_routes,
            wal_options: HashMap::from([(2, WalOptions::RaftEngine), (3, WalOptions::RaftEngine)]),
        };
        let (state, status) =
            Dispatch::private_split(&mut parent, &TestingEnv::procedure_context(), split.clone())
                .unwrap();
        assert!(status.need_persist());
        let child = extract_subprocedure_ids(status)[0];
        let mut group = env.create_context(group);
        group.volatile_ctx.private_split = Some(Box::new(split));
        UpdateMetadata::ApplyStaging
            .apply_staging_regions(&mut group)
            .await
            .unwrap();
        (
            RepartitionProcedure {
                state,
                context: parent,
            },
            group,
            child,
        )
    }

    #[tokio::test]
    async fn test_private_split_reopens_published_targets_after_lost_reply_and_recovery() {
        let env = TestingEnv::new();
        let (tx, mut rx) = mpsc::channel(8);
        let nodes = Arc::new(MockDatanodeManager::new(DatanodeWatcher::new(tx)));
        let (mut parent, mut group, child) = staged_private_split(&env, nodes.clone()).await;
        let checkpoint = parent.dump().unwrap();
        let recover = || {
            RepartitionProcedure::from_json(&checkpoint, |persistent_ctx| ParentContext {
                persistent_ctx,
                ..new_parent_context(&env, nodes.clone(), TABLE_ID)
            })
            .unwrap()
        };

        // Either a child retry or a parent recovery can be first to notice the CAS.
        let retired = UpdateMetadata::ExitStaging
            .exit_staging_regions(&mut group)
            .await
            .unwrap();
        assert_eq!(
            retired.iter().map(|r| r.region.id).collect::<Vec<_>>(),
            [id(1)]
        );
        // A lost response must not turn a committed split into a timeout.
        group.persistent_ctx.timeout = Duration::ZERO;
        let replay = UpdateMetadata::ExitStaging
            .exit_staging_regions(&mut group)
            .await
            .unwrap();
        assert_eq!(replay, retired);
        let routes = current_parent_region_routes(&parent.context).await;
        assert!(routes.iter().all(|r| !r.is_leader_staging()));
        let mapping = env
            .table_metadata_manager
            .table_repart_manager()
            .get(TABLE_ID)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            mapping.src_to_dst,
            BTreeMap::from([(id(1), BTreeSet::from([id(2), id(3)]))])
        );

        let failed = ProcedureState::failed(Arc::new(ProcedureError::external(MockError::new(
            StatusCode::Internal,
        ))));
        let lost_reply = procedure_context_with_receivers(HashMap::from([(
            child,
            procedure_state_receiver(failed),
        )]));
        parent.execute(&lost_reply).await.unwrap();
        assert_parent_state::<RepartitionEnd>(&parent);
        let mut check_opens = |left_peer| {
            let mut opened = BTreeMap::new();
            for _ in 0..2 {
                let (peer, request) = rx.try_recv().unwrap();
                let Some(Body::Open(open)) = request.body else {
                    panic!("published targets must be opened, never created or dropped")
                };
                let wal: WalOptions = serde_json::from_str(&open.options[WAL_OPTIONS_KEY]).unwrap();
                assert_eq!(wal, WalOptions::RaftEngine);
                opened.insert(RegionId::from_u64(open.region_id), peer.id);
            }
            assert_eq!(opened, BTreeMap::from([(id(2), left_peer), (id(3), 12)]));
            assert!(rx.try_recv().is_err());
        };
        check_opens(11);

        // A replay uses the current assignment, not the saved private placement.
        let current = parent.context.get_table_route_value().await.unwrap();
        let mut moved = routes;
        moved[0].leader_peer = Some(Peer::empty(13));
        parent
            .context
            .update_table_route(&current, moved.clone(), HashMap::new())
            .await
            .unwrap();
        let mut recovered = recover();
        recovered
            .execute(&TestingEnv::procedure_context())
            .await
            .unwrap();
        assert_parent_state::<RepartitionEnd>(&recovered);
        check_opens(13);
        // Rollback itself may have been persisted before the CAS reply arrived.
        recover()
            .rollback(&TestingEnv::procedure_context())
            .await
            .unwrap();
        check_opens(13);
        assert_eq!(current_parent_region_routes(&parent.context).await, moved);
    }

    #[tokio::test]
    async fn test_private_split_propagates_child_failure_before_cutover() {
        let env = TestingEnv::new();
        let (mut parent, _, child) =
            staged_private_split(&env, Arc::new(MockDatanodeManager::new(()))).await;
        let failure = common_procedure::error::UnexpectedSnafu {
            err_msg: "base manifest was rejected",
        }
        .build();
        let ctx = procedure_context_with_receivers(HashMap::from([(
            child,
            procedure_state_receiver(ProcedureState::failed(Arc::new(failure))),
        )]));

        let err = parent
            .state
            .next(&mut parent.context, &ctx)
            .await
            .unwrap_err();
        assert!(!err.is_retryable());
        assert!(err.to_string().contains("base manifest was rejected"));
    }

    #[tokio::test]
    async fn test_private_split_open_failure_does_not_skip_the_other_peer_or_drop_targets() {
        let env = TestingEnv::new();
        let (tx, mut rx) = mpsc::channel(8);
        let nodes = Arc::new(MockDatanodeManager::new(
            DatanodeWatcher::new(tx).with_handler(|peer, _| {
                if peer.id == 11 {
                    return error::UnexpectedSnafu {
                        err_msg: "peer unavailable",
                    }
                    .fail();
                }
                Ok(api::region::RegionResponse::new(0))
            }),
        ));
        let (mut parent, mut group, child) = staged_private_split(&env, nodes).await;
        UpdateMetadata::ExitStaging
            .exit_staging_regions(&mut group)
            .await
            .unwrap();
        let published = current_parent_region_routes(&parent.context).await;
        let ctx = procedure_context_with_receivers(HashMap::from([(
            child,
            procedure_state_receiver(ProcedureState::Done { output: None }),
        )]));
        parent.execute(&ctx).await.unwrap_err();
        parent.rollback(&ctx).await.unwrap_err();
        for _ in 0..2 {
            let mut peers = BTreeSet::new();
            for _ in 0..2 {
                let (peer, request) = rx.try_recv().unwrap();
                assert_matches!(request.body, Some(Body::Open(_)));
                peers.insert(peer.id);
            }
            assert_eq!(peers, BTreeSet::from([11, 12]));
        }
        assert_eq!(
            current_parent_region_routes(&parent.context).await,
            published
        );
    }

    #[tokio::test]
    async fn test_private_split_rollback_refuses_partial_publication() {
        let env = TestingEnv::new();
        let (tx, mut rx) = mpsc::channel(8);
        let nodes = Arc::new(MockDatanodeManager::new(DatanodeWatcher::new(tx)));
        let (mut parent, group, _) = staged_private_split(&env, nodes).await;
        let staged = group.get_table_route_value().await.unwrap();
        let mut routes = staged.region_routes().unwrap().clone();
        let prepared = group.persistent_ctx.group_prepare_result.as_ref().unwrap();
        routes.push(prepared.target_routes[0].clone());
        parent
            .context
            .update_table_route(
                &staged,
                routes.clone(),
                HashMap::from([(2, WalOptions::RaftEngine)]),
            )
            .await
            .unwrap();
        parent
            .rollback(&TestingEnv::procedure_context())
            .await
            .unwrap_err();
        assert_eq!(current_parent_region_routes(&parent.context).await, routes);
        assert!(
            env.table_metadata_manager
                .table_repart_manager()
                .get(TABLE_ID)
                .await
                .unwrap()
                .is_none()
        );
        assert!(rx.try_recv().is_err());
    }

    #[tokio::test]
    async fn test_private_split_expired_before_publication_keeps_the_staged_source() {
        let env = TestingEnv::new();
        let (_, mut group, _) =
            staged_private_split(&env, Arc::new(MockDatanodeManager::new(()))).await;
        let staged = group.get_table_route_value().await.unwrap();
        group.persistent_ctx.timeout = Duration::ZERO;
        group.start_time -= Duration::from_millis(1);
        let err = UpdateMetadata::ExitStaging
            .exit_staging_regions(&mut group)
            .await
            .unwrap_err();
        assert_matches!(err, crate::error::Error::ExceededDeadline { .. });
        let current = group.get_table_route_value().await.unwrap();
        assert_eq!(current.get_inner_ref(), staged.get_inner_ref());
        assert!(
            env.table_metadata_manager
                .table_repart_manager()
                .get(TABLE_ID)
                .await
                .unwrap()
                .is_none()
        );
    }

    #[tokio::test]
    async fn test_private_split_rollback_tracks_offline_targets_and_fences_late_commit() {
        let env = TestingEnv::new();
        let (tx, mut rx) = mpsc::channel(8);
        let nodes = Arc::new(MockDatanodeManager::new(
            DatanodeWatcher::new(tx).with_handler(|_, _| {
                error::UnexpectedSnafu {
                    err_msg: "target offline",
                }
                .fail()
            }),
        ));
        let (parent, group, _) = staged_private_split(&env, nodes.clone()).await;
        let stale = group.get_table_route_value().await.unwrap();
        let mappings = env.table_metadata_manager.table_repart_manager();
        mappings
            .update_mappings(
                TABLE_ID,
                &HashMap::from([(id(0), vec![id(1)]), (id(1), vec![id(1)])]),
            )
            .await
            .unwrap();
        let mut recovered =
            RepartitionProcedure::from_json(&parent.dump().unwrap(), |persistent_ctx| {
                ParentContext {
                    persistent_ctx,
                    ..new_parent_context(&env, nodes, TABLE_ID)
                }
            })
            .unwrap();
        let ctx = TestingEnv::procedure_context();
        assert!(!recovered.execute(&ctx).await.unwrap_err().is_retry_later());
        // A replay must also succeed even when neither target can be reached.
        for _ in 0..2 {
            recovered.rollback(&ctx).await.unwrap();
            let mut dropped = BTreeMap::new();
            while let Ok((peer, request)) = rx.try_recv() {
                let Some(Body::Drop(drop)) = request.body else {
                    panic!("rollback must only drop unpublished targets")
                };
                dropped.insert(RegionId::from_u64(drop.region_id), peer.id);
            }
            assert_eq!(dropped, BTreeMap::from([(id(2), 11), (id(3), 12)]));
        }
        let restored = group.get_table_route_value().await.unwrap();
        assert!(restored.version().unwrap() > stale.version().unwrap());
        assert_eq!(restored.max_region_number().unwrap(), 3);
        assert_eq!(
            restored.region_routes().unwrap(),
            &group
                .persistent_ctx
                .group_prepare_result
                .as_ref()
                .unwrap()
                .source_routes
        );
        let expected = BTreeMap::from([
            (id(0), BTreeSet::from([id(1)])),
            (id(1), BTreeSet::from([id(1)])),
            (id(2), BTreeSet::new()),
            (id(3), BTreeSet::new()),
        ]);
        assert_eq!(
            mappings.get(TABLE_ID).await.unwrap().unwrap().src_to_dst,
            expected
        );

        // Race a stale route CAS against the *new* mapping. Neither the mapping
        // nor the datanode assignments may change when its route compare fails.
        let err = UpdateMetadata::publish_private_split(&group, &stale)
            .await
            .unwrap_err();
        assert!(err.is_retryable());
        assert_eq!(
            mappings.get(TABLE_ID).await.unwrap().unwrap().src_to_dst,
            expected
        );
        assert_eq!(
            group.get_table_route_value().await.unwrap().get_raw_bytes(),
            restored.get_raw_bytes()
        );
        for peer in [11, 12] {
            assert!(
                env.table_metadata_manager
                    .datanode_table_manager()
                    .get(&DatanodeTableKey::new(peer, TABLE_ID))
                    .await
                    .unwrap()
                    .is_none()
            );
        }
    }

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
        let mapping = ctx
            .table_metadata_manager
            .table_repart_manager()
            .get(table_id)
            .await
            .unwrap()
            .unwrap();
        assert!(mapping.src_to_dst[&retiring_id].contains(&kept_id));
    }
}
