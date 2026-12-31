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
use common_meta::rpc::router::{LeaderState, RegionRoute};
use common_telemetry::{error, info};
use snafu::{OptionExt, ResultExt};

use crate::error::{self, Result};
use crate::procedure::repartition::group::update_metadata::UpdateMetadata;
use crate::procedure::repartition::group::{Context, GroupId, region_routes};
use crate::procedure::repartition::plan::{SourceRegionDescriptor, TargetRegionDescriptor};

impl UpdateMetadata {
    /// Applies the new partition expressions for staging regions.
    ///
    /// Abort:
    /// - Target region not found.
    /// - Source region not found.
    pub(crate) fn apply_staging_region_routes(
        group_id: GroupId,
        sources: &[SourceRegionDescriptor],
        targets: &[TargetRegionDescriptor],
        pending_deallocate_region_ids: &[store_api::storage::RegionId],
        current_region_routes: &[RegionRoute],
    ) -> Result<Vec<RegionRoute>> {
        let mut region_routes = current_region_routes.to_vec();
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
            // Set the new partition expression for the target region route.
            region_route.region.partition_expr = target
                .partition_expr
                .as_json_str()
                .context(error::SerializePartitionExprSnafu)?;
            // Set leader staging state and write route policy for the target region route.
            region_route.set_leader_staging();
            region_route.clear_ignore_all_writes();
        }

        for source in sources {
            let region_id = source.region_id();
            let region_route = region_routes_map.get_mut(&region_id).context(
                error::RepartitionSourceRegionMissingSnafu {
                    group_id,
                    region_id,
                },
            )?;
            // Set leader staging state for the source region route.
            region_route.set_leader_staging();
            if pending_deallocate_region_ids.contains(&region_id) {
                // When a region is pending deallocation, it should ignore all writes.
                region_route.set_ignore_all_writes();
            }
        }

        Ok(region_routes)
    }

    /// Applies the new partition expressions for staging regions.
    ///
    /// Abort:
    /// - Table route is not physical.
    /// - Target region not found.
    /// - Source region not found.
    /// - Central region datanode table value not found.
    /// - The route of a private split changed before its source became staging.
    ///
    /// Retry:
    /// - Failed to update the table route.
    pub(crate) async fn apply_staging_regions(&self, ctx: &mut Context) -> Result<()> {
        let table_id = ctx.persistent_ctx.table_id;
        let group_id = ctx.persistent_ctx.group_id;
        let current_table_route_value = ctx.get_table_route_value().await?;
        let region_routes = region_routes(table_id, current_table_route_value.get_inner_ref())?;
        if ctx.persistent_ctx.is_private_split() {
            let split =
                ctx.volatile_ctx
                    .private_split
                    .as_ref()
                    .context(error::UnexpectedSnafu {
                        violated: "Private split lost its preparation",
                    })?;
            let source = ctx.persistent_ctx.sources[0].region_id();
            // An earlier attempt may have updated the route without getting the reply.
            let staged = region_routes
                .iter()
                .any(|r| r.region.id == source && r.is_leader_staging());
            split.check_version(&current_table_route_value, staged)?;
            // Only change the lease role. The source still owns its original
            // partition for reads and writes throughout Prepare.
            return ctx
                .table_metadata_manager
                .update_leader_region_status(table_id, &current_table_route_value, |route| {
                    (route.region.id == source).then_some(Some(LeaderState::Staging))
                })
                .await
                .map_err(BoxedError::new)
                .with_context(|_| error::RetryLaterWithSourceSnafu {
                    reason: format!("Failed to mark the source of a split as staging: {source}"),
                });
        }
        let new_region_routes = Self::apply_staging_region_routes(
            group_id,
            &ctx.persistent_ctx.sources,
            &ctx.persistent_ctx.targets,
            &ctx.persistent_ctx.pending_deallocate_region_ids,
            region_routes,
        )?;

        let source_count = ctx.persistent_ctx.sources.len();
        let target_count = ctx.persistent_ctx.targets.len();
        info!(
            "Apply staging regions for repartition, table_id: {}, group_id: {}, sources: {}, targets: {}",
            table_id, group_id, source_count, target_count
        );

        if let Err(err) = ctx
            .update_table_route(&current_table_route_value, new_region_routes)
            .await
        {
            error!(err; "Failed to update the table route during the updating metadata for repartition: {table_id}, group_id: {group_id}");
            return Err(BoxedError::new(err)).context(error::RetryLaterWithSourceSnafu {
                reason: format!(
                    "Failed to update the table route during the updating metadata for repartition: {table_id}, group_id: {group_id}"
                ),
            });
        };

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use common_meta::peer::Peer;
    use common_meta::rpc::router::{LeaderState, Region, RegionOwnership, RegionRoute};
    use store_api::storage::RegionId;
    use uuid::Uuid;

    use crate::procedure::repartition::group::update_metadata::UpdateMetadata;
    use crate::procedure::repartition::plan::{SourceRegionDescriptor, TargetRegionDescriptor};
    use crate::procedure::repartition::test_util::{TestingEnv, new_private_split, range_expr};

    #[tokio::test]
    async fn test_private_split_stages_its_source_once() {
        let env = TestingEnv::new();
        let (persistent_ctx, split) = new_private_split(&env, 1024).await;
        let mut ctx = env.create_context(persistent_ctx);
        ctx.volatile_ctx.private_split = Some(Box::new(split));
        let stage = UpdateMetadata::ApplyStaging;
        stage.apply_staging_regions(&mut ctx).await.unwrap();
        let staged = ctx.get_table_route_value().await.unwrap();
        assert!(staged.region_routes().unwrap()[0].is_leader_staging());

        // The reply of the update was lost.
        stage.apply_staging_regions(&mut ctx).await.unwrap();
        let current = ctx.get_table_route_value().await.unwrap();
        assert_eq!(current.get_raw_bytes(), staged.get_raw_bytes());

        // The split was rolled back, and later the source became staging for another one.
        for state in [None, Some(LeaderState::Staging)] {
            let current = ctx.get_table_route_value().await.unwrap();
            ctx.table_metadata_manager
                .update_leader_region_status(1024, &current, |_| Some(state))
                .await
                .unwrap();
            stage.apply_staging_regions(&mut ctx).await.unwrap_err();
        }
    }

    #[test]
    fn test_generate_region_routes() {
        let group_id = Uuid::new_v4();
        let table_id = 1024;
        let ownership = RegionOwnership {
            owner_term: 1 << 60,
            leader_start_term: 5,
        };
        let target_expr = range_expr("x", 0, 10);
        let mut region_routes = vec![
            RegionRoute {
                region: Region {
                    id: RegionId::new(table_id, 1),
                    partition_expr: range_expr("x", 0, 100).as_json_str().unwrap(),
                    ..Default::default()
                },
                leader_peer: Some(Peer::empty(1)),
                leader_state: Some(LeaderState::Downgrading),
                ownership: Some(ownership),
                ..Default::default()
            },
            RegionRoute {
                region: Region {
                    id: RegionId::new(table_id, 2),
                    partition_expr: target_expr.as_json_str().unwrap(),
                    ..Default::default()
                },
                leader_peer: Some(Peer::empty(1)),
                ownership: Some(ownership),
                ..Default::default()
            },
            RegionRoute {
                region: Region {
                    id: RegionId::new(table_id, 3),
                    partition_expr: String::new(),
                    ..Default::default()
                },
                leader_peer: Some(Peer::empty(1)),
                ..Default::default()
            },
        ];
        region_routes[1].set_ignore_all_writes();
        let source_region = SourceRegionDescriptor::partitioned(
            RegionId::new(table_id, 1),
            range_expr("x", 0, 100),
        );
        let target_region = TargetRegionDescriptor {
            region_id: RegionId::new(table_id, 2),
            partition_expr: target_expr,
        };

        let new_region_routes = UpdateMetadata::apply_staging_region_routes(
            group_id,
            &[source_region],
            &[target_region],
            &[],
            &region_routes,
        )
        .unwrap();
        assert!(new_region_routes[0].is_leader_staging());
        assert_eq!(
            new_region_routes[0].region.partition_expr,
            range_expr("x", 0, 100).as_json_str().unwrap()
        );
        assert_eq!(
            new_region_routes[1].region.partition_expr,
            range_expr("x", 0, 10).as_json_str().unwrap()
        );
        assert!(new_region_routes[1].is_leader_staging());
        assert!(!new_region_routes[1].is_ignore_all_writes());
        assert!(!new_region_routes[2].is_leader_staging());
        assert_eq!(
            new_region_routes[0].ownership,
            Some(RegionOwnership {
                owner_term: ownership.owner_term + 1,
                ..ownership
            })
        );
        assert_eq!(new_region_routes[1].ownership, Some(ownership));
    }

    #[test]
    fn test_generate_region_routes_with_reused_default_source_region() {
        let group_id = Uuid::new_v4();
        let table_id = 1024;
        let default_region_id = RegionId::new(table_id, 1);
        let region_routes = vec![
            RegionRoute {
                region: Region {
                    id: default_region_id,
                    partition_expr: String::new(),
                    ..Default::default()
                },
                leader_peer: Some(Peer::empty(1)),
                ..Default::default()
            },
            RegionRoute {
                region: Region {
                    id: RegionId::new(table_id, 2),
                    partition_expr: String::new(),
                    ..Default::default()
                },
                leader_peer: Some(Peer::empty(1)),
                ..Default::default()
            },
        ];
        let source_region = SourceRegionDescriptor::Default {
            region_id: default_region_id,
        };
        let reused_target_expr = range_expr("x", 0, 10);
        let target_regions = vec![
            TargetRegionDescriptor {
                region_id: default_region_id,
                partition_expr: reused_target_expr.clone(),
            },
            TargetRegionDescriptor {
                region_id: RegionId::new(table_id, 2),
                partition_expr: range_expr("x", 10, 20),
            },
        ];

        let new_region_routes = UpdateMetadata::apply_staging_region_routes(
            group_id,
            &[source_region],
            &target_regions,
            &[],
            &region_routes,
        )
        .unwrap();

        assert_eq!(
            new_region_routes[0].region.partition_expr,
            reused_target_expr.as_json_str().unwrap()
        );
        assert!(new_region_routes[0].is_leader_staging());
        assert!(!new_region_routes[0].is_ignore_all_writes());
        assert_eq!(
            new_region_routes[1].region.partition_expr,
            range_expr("x", 10, 20).as_json_str().unwrap()
        );
        assert!(new_region_routes[1].is_leader_staging());
    }

    #[test]
    fn test_generate_region_routes_mark_pending_deallocate_reject_all_writes() {
        let group_id = Uuid::new_v4();
        let table_id = 1024;
        let pending_deallocate_region_id = RegionId::new(table_id, 1);
        let region_routes = vec![
            RegionRoute {
                region: Region {
                    id: pending_deallocate_region_id,
                    partition_expr: range_expr("x", 0, 100).as_json_str().unwrap(),
                    ..Default::default()
                },
                leader_peer: Some(Peer::empty(1)),
                ..Default::default()
            },
            RegionRoute {
                region: Region {
                    id: RegionId::new(table_id, 2),
                    partition_expr: String::new(),
                    ..Default::default()
                },
                leader_peer: Some(Peer::empty(1)),
                ..Default::default()
            },
        ];
        let source_region = SourceRegionDescriptor::partitioned(
            pending_deallocate_region_id,
            range_expr("x", 0, 100),
        );
        let target_region = TargetRegionDescriptor {
            region_id: RegionId::new(table_id, 2),
            partition_expr: range_expr("x", 0, 10),
        };

        let new_region_routes = UpdateMetadata::apply_staging_region_routes(
            group_id,
            &[source_region],
            &[target_region],
            &[pending_deallocate_region_id],
            &region_routes,
        )
        .unwrap();

        assert!(new_region_routes[0].is_leader_staging());
        assert!(new_region_routes[0].is_ignore_all_writes());
        assert!(new_region_routes[1].is_leader_staging());
        assert!(!new_region_routes[1].is_ignore_all_writes());
    }
}
