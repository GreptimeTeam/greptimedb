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

use common_meta::rpc::router::RegionRoute;
use common_procedure::{Context as ProcedureContext, Status};
use common_telemetry::{debug, info};
use serde::{Deserialize, Serialize};
use snafu::{OptionExt, ensure};

use crate::error::{self, Result};
use crate::procedure::repartition::allocate_region::AllocateRegion;
use crate::procedure::repartition::group::repartition_end::RepartitionEnd;
use crate::procedure::repartition::group::sync_region::SyncRegion;
use crate::procedure::repartition::group::update_metadata::UpdateMetadata;
use crate::procedure::repartition::group::utils::validate_merge_sources;
use crate::procedure::repartition::group::{
    Context, GroupId, GroupPrepareResult, State, region_routes,
};
use crate::procedure::repartition::plan::{SourceRegionDescriptor, TargetRegionDescriptor};
use crate::procedure::repartition::utils::is_group_committed;

#[derive(Debug, Serialize, Deserialize)]
pub struct RepartitionStart;

/// Ensures that the partition expression of the source region route matches the source descriptor.
fn ensure_source_region_route_expr_match(
    region_route: &RegionRoute,
    source: &SourceRegionDescriptor,
) -> Result<RegionRoute> {
    let actual = region_route.region.partition_expr();
    let expected = source.route_expr_for_rollback()?;
    ensure!(
        actual == expected,
        error::PartitionExprMismatchSnafu {
            region_id: region_route.region.id,
            expected,
            actual,
        }
    );
    Ok(region_route.clone())
}

impl RepartitionStart {
    /// Ensures that both source and target regions are present in the region routes.
    ///
    /// Both source and target regions must be present in the region routes (target regions should be allocated before repartitioning).
    fn ensure_route_present(
        group_id: GroupId,
        region_routes: &[RegionRoute],
        sources: &[SourceRegionDescriptor],
        targets: &[TargetRegionDescriptor],
    ) -> Result<GroupPrepareResult> {
        ensure!(
            !sources.is_empty(),
            error::UnexpectedSnafu {
                violated: "Sources are empty"
            }
        );

        let region_routes_map = region_routes
            .iter()
            .map(|r| (r.region.id, r))
            .collect::<HashMap<_, _>>();
        let source_region_routes = sources
            .iter()
            .map(|s| {
                region_routes_map
                    .get(&s.region_id())
                    .context(error::RepartitionSourceRegionMissingSnafu {
                        group_id,
                        region_id: s.region_id(),
                    })
                    .and_then(|r| ensure_source_region_route_expr_match(r, s))
            })
            .collect::<Result<Vec<_>>>()?;
        let target_region_routes = targets
            .iter()
            .map(|t| {
                region_routes_map
                    .get(&t.region_id)
                    .context(error::RepartitionTargetRegionMissingSnafu {
                        group_id,
                        region_id: t.region_id,
                    })
                    .map(|r| (*r).clone())
            })
            .collect::<Result<Vec<_>>>()?;
        for target_region_route in &target_region_routes {
            ensure!(
                target_region_route.leader_peer.is_some(),
                error::UnexpectedSnafu {
                    violated: format!(
                        "Leader peer is not set for region: {}",
                        target_region_route.region.id
                    ),
                }
            );
        }
        let central_region = sources[0].region_id();
        let central_region_datanode = source_region_routes[0]
            .leader_peer
            .as_ref()
            .context(error::UnexpectedSnafu {
                violated: format!(
                    "Leader peer is not set for central region: {}",
                    central_region
                ),
            })?
            .clone();

        Ok(GroupPrepareResult {
            source_routes: source_region_routes,
            target_routes: target_region_routes,
            central_region,
            central_region_datanode,
        })
    }
}

#[async_trait::async_trait]
#[typetag::serde]
impl State for RepartitionStart {
    /// Captures the group prepare result.
    ///
    /// Retry:
    /// - Failed to get the table route.
    ///
    /// Abort
    /// - Table route not found.
    /// - Table route is not physical.
    /// - Failed to ensure the route is present.
    /// - Failed to capture the group prepare result.
    async fn next(
        &mut self,
        ctx: &mut Context,
        _procedure_ctx: &ProcedureContext,
    ) -> Result<(Box<dyn State>, Status)> {
        if ctx.persistent_ctx.group_prepare_result.is_some() {
            // Refuse a merge whose sources still hold another region's files while the old
            // routes are still the published ones.
            validate_merge_sources(ctx).await?;
            return Ok((
                Box::new(UpdateMetadata::ApplyStaging),
                Status::executing(true),
            ));
        }
        let table_id = ctx.persistent_ctx.table_id;
        let group_id = ctx.persistent_ctx.group_id;
        let table_route_value = ctx.get_table_route_value().await?.into_inner();
        let region_routes = region_routes(table_id, &table_route_value)?;
        // ExitStaging records everything before its route update, so a committed group has
        // nothing left to do; checking the old expressions below would fail it and make the
        // parent roll it back after its retired sources are gone. A private split is dispatched
        // only once, before it committed anything.
        let private = ctx.persistent_ctx.is_private_split();
        if !private
            && is_group_committed(
                region_routes,
                &ctx.persistent_ctx.pending_deallocate_region_ids,
            )
        {
            info!(
                "Repartition group {} already finished before it was dispatched again, table_id: {}",
                group_id, table_id
            );
            return Ok((Box::new(RepartitionEnd), Status::executing(false)));
        }
        let mut group_prepare_result = Self::ensure_route_present(
            group_id,
            region_routes,
            &ctx.persistent_ctx.sources,
            if private {
                &[]
            } else {
                &ctx.persistent_ctx.targets
            },
        )?;
        if private {
            let split =
                ctx.volatile_ctx
                    .private_split
                    .as_mut()
                    .context(error::UnexpectedSnafu {
                        violated: "Cannot redispatch a partially applied private split",
                    })?;
            split.check_version(&table_route_value, false)?;
            // The commit replaces the source with the placed regions, so a target without a
            // placement would lose its rows.
            let targets = &ctx.persistent_ctx.targets;
            let placed: HashSet<_> = split.target_routes.iter().map(|r| r.region.id).collect();
            ensure!(
                split.target_routes.len() == targets.len()
                    && targets
                        .iter()
                        .all(|target| placed.contains(&target.region_id)),
                error::UnexpectedSnafu {
                    violated: "Private split requires a placement for every target",
                }
            );
            ensure!(
                group_prepare_result.source_routes[0].leader_state.is_none()
                    && !region_routes.iter().any(|r| placed.contains(&r.region.id)),
                error::UnexpectedSnafu {
                    violated: "Private split requires a writable source and fresh targets",
                }
            );
            AllocateRegion::allocate_regions(
                &ctx.node_manager,
                &split.table_info,
                &split.target_routes,
                &split.wal_options,
                true,
            )
            .await?;
            group_prepare_result.target_routes = std::mem::take(&mut split.target_routes);
        }
        ctx.persistent_ctx.group_prepare_result = Some(group_prepare_result);
        debug!(
            "Repartition group {}: captured {} sources, {} targets",
            group_id,
            ctx.persistent_ctx.sources.len(),
            ctx.persistent_ctx.targets.len()
        );

        if ctx.persistent_ctx.sync_region {
            let prepare_result = ctx.persistent_ctx.group_prepare_result.as_ref().unwrap();
            let allocated_region_ids: HashSet<_> = ctx
                .persistent_ctx
                .allocated_region_ids
                .iter()
                .copied()
                .collect();
            let region_routes: Vec<_> = prepare_result
                .target_routes
                .iter()
                .filter(|route| allocated_region_ids.contains(&route.region.id))
                .cloned()
                .collect();
            if !region_routes.is_empty() {
                return Ok((
                    Box::new(SyncRegion { region_routes }),
                    Status::executing(true),
                ));
            }
        }

        // The last edge into `UpdateMetadata::ApplyStaging`: the routes are still the old ones
        // here, so a refusal cannot strand an acknowledged write on an unpublished route.
        validate_merge_sources(ctx).await?;
        Ok((
            Box::new(UpdateMetadata::ApplyStaging),
            Status::executing(true),
        ))
    }

    fn as_any(&self) -> &dyn Any {
        self
    }
}

#[cfg(test)]
mod tests {
    use std::assert_matches;
    use std::collections::HashMap;
    use std::sync::Arc;

    use common_meta::ddl::test_util::datanode_handler::DatanodeWatcher;
    use common_meta::peer::Peer;
    use common_meta::rpc::router::{LeaderState, Region, RegionRoute};
    use common_meta::test_util::MockDatanodeManager;
    use common_wal::options::WalOptions;
    use store_api::storage::RegionId;
    use uuid::Uuid;

    use crate::error::Error;
    use crate::procedure::repartition::group::State;
    use crate::procedure::repartition::group::repartition_end::RepartitionEnd;
    use crate::procedure::repartition::group::repartition_start::RepartitionStart;
    use crate::procedure::repartition::plan::{SourceRegionDescriptor, TargetRegionDescriptor};
    use crate::procedure::repartition::test_util::{
        TestingEnv, new_persistent_context, new_private_split, range_expr, test_region_route,
    };
    use crate::procedure::repartition::utils::{is_group_committed, update_table_route};

    #[test]
    fn test_ensure_route_present_missing_source_region() {
        let source_region =
            SourceRegionDescriptor::partitioned(RegionId::new(1024, 1), range_expr("x", 0, 100));
        let target_region = TargetRegionDescriptor {
            region_id: RegionId::new(1024, 2),
            partition_expr: range_expr("x", 0, 10),
        };
        let region_routes = vec![RegionRoute {
            region: Region {
                id: RegionId::new(1024, 2),
                ..Default::default()
            },
            leader_peer: Some(Peer::empty(1)),
            ..Default::default()
        }];
        let err = RepartitionStart::ensure_route_present(
            Uuid::new_v4(),
            &region_routes,
            &[source_region],
            &[target_region],
        )
        .unwrap_err();
        assert_matches!(err, Error::RepartitionSourceRegionMissing { .. });
    }

    #[test]
    fn test_ensure_route_present_partition_expr_mismatch() {
        let source_region =
            SourceRegionDescriptor::partitioned(RegionId::new(1024, 1), range_expr("x", 0, 100));
        let target_region = TargetRegionDescriptor {
            region_id: RegionId::new(1024, 2),
            partition_expr: range_expr("x", 0, 10),
        };
        let region_routes = vec![RegionRoute {
            region: Region {
                id: RegionId::new(1024, 1),
                partition_expr: range_expr("x", 0, 5).as_json_str().unwrap(),
                ..Default::default()
            },
            leader_peer: Some(Peer::empty(1)),
            ..Default::default()
        }];
        let err = RepartitionStart::ensure_route_present(
            Uuid::new_v4(),
            &region_routes,
            &[source_region],
            &[target_region],
        )
        .unwrap_err();
        assert_matches!(err, Error::PartitionExprMismatch { .. });
    }

    #[test]
    fn test_ensure_route_present_default_source_matches_empty_partition_expr() {
        let source_region = SourceRegionDescriptor::Default {
            region_id: RegionId::new(1024, 1),
        };
        let target_region = TargetRegionDescriptor {
            region_id: RegionId::new(1024, 1),
            partition_expr: range_expr("x", 0, 10),
        };
        let region_routes = vec![RegionRoute {
            region: Region {
                id: RegionId::new(1024, 1),
                partition_expr: String::new(),
                ..Default::default()
            },
            leader_peer: Some(Peer::empty(1)),
            ..Default::default()
        }];

        let result = RepartitionStart::ensure_route_present(
            Uuid::new_v4(),
            &region_routes,
            &[source_region],
            &[target_region],
        );

        assert!(result.is_ok());
    }

    #[test]
    fn test_ensure_route_present_default_source_rejects_non_empty_partition_expr() {
        let source_region = SourceRegionDescriptor::Default {
            region_id: RegionId::new(1024, 1),
        };
        let target_region = TargetRegionDescriptor {
            region_id: RegionId::new(1024, 1),
            partition_expr: range_expr("x", 0, 10),
        };
        let region_routes = vec![RegionRoute {
            region: Region {
                id: RegionId::new(1024, 1),
                partition_expr: range_expr("x", 0, 100).as_json_str().unwrap(),
                ..Default::default()
            },
            leader_peer: Some(Peer::empty(1)),
            ..Default::default()
        }];

        let err = RepartitionStart::ensure_route_present(
            Uuid::new_v4(),
            &region_routes,
            &[source_region],
            &[target_region],
        )
        .unwrap_err();

        assert_matches!(err, Error::PartitionExprMismatch { .. });
    }

    #[test]
    fn test_ensure_route_present_missing_target_region() {
        let source_region =
            SourceRegionDescriptor::partitioned(RegionId::new(1024, 1), range_expr("x", 0, 100));
        let target_region = TargetRegionDescriptor {
            region_id: RegionId::new(1024, 2),
            partition_expr: range_expr("x", 0, 10),
        };
        let region_routes = vec![RegionRoute {
            region: Region {
                id: RegionId::new(1024, 1),
                partition_expr: range_expr("x", 0, 100).as_json_str().unwrap(),
                ..Default::default()
            },
            leader_peer: Some(Peer::empty(1)),
            ..Default::default()
        }];
        let err = RepartitionStart::ensure_route_present(
            Uuid::new_v4(),
            &region_routes,
            &[source_region],
            &[target_region],
        )
        .unwrap_err();
        assert_matches!(err, Error::RepartitionTargetRegionMissing { .. });
    }

    #[test]
    fn test_ensure_route_present_legacy_partition_expr_source() {
        let source_region =
            SourceRegionDescriptor::partitioned(RegionId::new(1024, 1), range_expr("x", 0, 100));
        let target_region = TargetRegionDescriptor {
            region_id: RegionId::new(1024, 2),
            partition_expr: range_expr("x", 0, 10),
        };
        let legacy_partition_expr = range_expr("x", 0, 100).as_json_str().unwrap();
        let legacy_region_json = serde_json::json!({
            "id": RegionId::new(1024, 1).as_u64(),
            "name": "",
            "partition": {
                "column_list": ["x"],
                "value_list": [legacy_partition_expr]
            },
            "partition_expr": "",
            "attrs": {}
        });

        let region_routes = vec![
            RegionRoute {
                region: serde_json::from_value(legacy_region_json).unwrap(),
                leader_peer: Some(Peer::empty(1)),
                ..Default::default()
            },
            RegionRoute {
                region: Region {
                    id: RegionId::new(1024, 2),
                    ..Default::default()
                },
                leader_peer: Some(Peer::empty(1)),
                ..Default::default()
            },
        ];

        let result = RepartitionStart::ensure_route_present(
            Uuid::new_v4(),
            &region_routes,
            &[source_region],
            &[target_region],
        );
        assert!(result.is_ok());
    }

    #[tokio::test]
    async fn test_next_ends_a_group_that_finished_before_it_was_dispatched_again() {
        let env = TestingEnv::new();
        let table_id = 1024;
        let json = |start, end| range_expr("x", start, end).as_json_str().unwrap();
        let sources = vec![
            SourceRegionDescriptor::partitioned(RegionId::new(table_id, 3), range_expr("x", 0, 50)),
            SourceRegionDescriptor::partitioned(
                RegionId::new(table_id, 4),
                range_expr("x", 50, 100),
            ),
        ];
        let targets = vec![TargetRegionDescriptor {
            region_id: RegionId::new(table_id, 3),
            partition_expr: range_expr("x", 0, 100),
        }];
        // A migration ended staging on the merged route after ApplyStaging; the group has not
        // committed while the retiring source is still routed.
        let merged = test_region_route(RegionId::new(table_id, 3), &json(0, 100));
        let mut retiring = test_region_route(RegionId::new(table_id, 4), &json(50, 100));
        retiring.set_leader_staging();
        let retiring_region_ids = [RegionId::new(table_id, 4)];
        assert!(!is_group_committed(
            &[merged.clone(), retiring],
            &retiring_region_ids
        ));

        env.create_physical_table_metadata(table_id, vec![merged])
            .await;
        let mut persistent_ctx = new_persistent_context(table_id, sources, targets);
        persistent_ctx.pending_deallocate_region_ids = retiring_region_ids.to_vec();
        let mut ctx = env.create_context(persistent_ctx);

        let (state, _) = RepartitionStart
            .next(&mut ctx, &TestingEnv::procedure_context())
            .await
            .unwrap();

        assert!(state.as_any().is::<RepartitionEnd>());
    }

    #[tokio::test]
    async fn test_private_split_does_not_create_targets_for_a_changed_route() {
        let env = TestingEnv::new();
        let (persistent_ctx, split) = new_private_split(&env, 1024).await;
        let (tx, mut requests) = tokio::sync::mpsc::channel(8);
        let node_manager = Arc::new(MockDatanodeManager::new(DatanodeWatcher::new(tx)));
        let mut ctx = env.create_context_with_node_manager(persistent_ctx, node_manager);
        let placed_at = split.original_version;
        ctx.volatile_ctx.private_split = Some(Box::new(split));

        // First the source is not writable, then it is again but the placement is outdated.
        for (state, version) in [
            (Some(LeaderState::Staging), placed_at + 1),
            (Some(LeaderState::Downgrading), placed_at + 2),
            (None, placed_at),
        ] {
            let current = ctx.get_table_route_value().await.unwrap();
            ctx.table_metadata_manager
                .update_leader_region_status(1024, &current, |_| Some(state))
                .await
                .unwrap();
            let split = ctx.volatile_ctx.private_split.as_mut().unwrap();
            split.original_version = version;
            RepartitionStart
                .next(&mut ctx, &TestingEnv::procedure_context())
                .await
                .unwrap_err();
        }

        // One target is in the route, first beside the source and then without it.
        let source = ctx.get_table_route_value().await.unwrap();
        let source = source.region_routes().unwrap()[0].clone();
        let split = ctx.volatile_ctx.private_split.as_ref().unwrap();
        let target = split.target_routes[0].clone();
        for (routes, version) in [
            (vec![source, target.clone()], placed_at + 4),
            (vec![target], placed_at + 5),
        ] {
            let current = ctx.get_table_route_value().await.unwrap();
            let new_options = HashMap::from([(2, WalOptions::RaftEngine)]);
            let new_options = if routes.len() == 2 {
                new_options
            } else {
                HashMap::new()
            };
            update_table_route(
                &ctx.table_metadata_manager,
                1024,
                &current,
                routes,
                new_options,
            )
            .await
            .unwrap();
            let split = ctx.volatile_ctx.private_split.as_mut().unwrap();
            split.original_version = version;
            RepartitionStart
                .next(&mut ctx, &TestingEnv::procedure_context())
                .await
                .unwrap_err();
        }
        assert!(requests.try_recv().is_err());
    }

    #[tokio::test]
    async fn test_private_split_requires_a_placement_for_every_target() {
        let env = TestingEnv::new();
        let (persistent_ctx, split) = new_private_split(&env, 1024).await;
        let (tx, mut requests) = tokio::sync::mpsc::channel(8);
        let node_manager = Arc::new(MockDatanodeManager::new(DatanodeWatcher::new(tx)));
        let mut ctx = env.create_context_with_node_manager(persistent_ctx, node_manager);

        let mut missing = split.clone();
        missing.target_routes.pop();
        let mut other = split.clone();
        other.target_routes[2].region.id = RegionId::new(1024, 5);
        let mut extra = split.clone();
        extra.target_routes.push(other.target_routes[2].clone());
        for placement in [missing, other, extra] {
            ctx.volatile_ctx.private_split = Some(Box::new(placement));
            RepartitionStart
                .next(&mut ctx, &TestingEnv::procedure_context())
                .await
                .unwrap_err();
        }
        assert!(requests.try_recv().is_err());
    }
}
