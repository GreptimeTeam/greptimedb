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

use std::collections::{HashMap, HashSet};
use std::time::{Duration, Instant};

use common_error::ext::BoxedError;
use common_meta::ddl::utils::get_region_wal_options;
use common_meta::key::datanode_table::RegionInfo;
use common_meta::key::table_route::TableRouteValue;
use common_meta::key::{DeserializedValueWithBytes, TableMetadataManagerRef};
use common_meta::kv_backend::txn::Txn;
use common_meta::rpc::router::RegionRoute;
use common_meta::wal_provider::RegionWalOptions;
use common_telemetry::info;
use snafu::{OptionExt, ResultExt, ensure};
use store_api::storage::{RegionId, RegionNumber, TableId};

use crate::error::{self, Result};
use crate::procedure::repartition::group::GroupId;
use crate::procedure::repartition::plan::SourceRegionDescriptor;
pub use crate::procedure::utils::get_datanode_table_value;

/// Repartition allows a zero budget at the exact deadline.
pub(crate) fn remaining_timeout(start: Instant, timeout: Duration) -> Option<Duration> {
    timeout.checked_sub(start.elapsed())
}

/// Replaces the region routes of `table_id` with `new_region_routes`, keeping the WAL options
/// of the regions that remain and adding `new_region_wal_options`. Unlike the group's route
/// update, it may remove regions: their datanode table entries and topic mappings go too.
pub async fn update_table_route(
    table_metadata_manager: &TableMetadataManagerRef,
    table_id: TableId,
    current_table_route_value: &DeserializedValueWithBytes<TableRouteValue>,
    new_region_routes: Vec<RegionRoute>,
    new_region_wal_options: RegionWalOptions,
) -> Result<()> {
    let (region_info, wal_options) = prepare_table_route_update(
        table_metadata_manager,
        table_id,
        current_table_route_value,
        &new_region_routes,
        new_region_wal_options,
    )
    .await?;
    let region_options = region_info.region_options.clone();
    table_metadata_manager
        .update_table_route(
            table_id,
            region_info,
            current_table_route_value,
            new_region_routes,
            &region_options,
            &wal_options,
        )
        .await
        .context(error::TableMetadataManagerSnafu)
}

/// Collects the storage and WAL options for the post-repartition routes.
pub(crate) async fn prepare_table_route_update(
    table_metadata_manager: &TableMetadataManagerRef,
    table_id: TableId,
    current_table_route_value: &TableRouteValue,
    new_region_routes: &[RegionRoute],
    new_region_wal_options: RegionWalOptions,
) -> Result<(RegionInfo, RegionWalOptions)> {
    if new_region_routes.is_empty() {
        return error::UnexpectedSnafu {
            violated: format!("new_region_routes is empty for table: {}", table_id),
        }
        .fail();
    }
    // Read storage options from an existing assignment. New leaders may not have
    // a datanode-table entry until this transaction creates it.
    let current_routes = current_table_route_value
        .region_routes()
        .context(error::TableMetadataManagerSnafu)?;
    let first_leader = new_region_routes[0]
        .leader_peer
        .as_ref()
        .context(error::NoLeaderSnafu)?;
    let datanode_id = {
        let mut assigned = current_routes
            .iter()
            .flat_map(|route| route.leader_peer.iter().chain(&route.follower_peers));
        assigned
            .clone()
            .find(|peer| peer.id == first_leader.id)
            .or_else(|| assigned.next())
            .context(error::NoLeaderSnafu)?
            .id
    };
    let datanode_table_value =
        get_datanode_table_value(table_metadata_manager, table_id, datanode_id).await?;

    let mut region_wal_options =
        get_region_wal_options(table_metadata_manager, current_table_route_value, table_id)
            .await
            .context(error::TableMetadataManagerSnafu)?;
    // Legacy regions without a persisted WAL option use RaftEngine. Only
    // existing routes get this default; allocated regions must supply one.
    for route in current_routes {
        region_wal_options
            .entry(route.region.id.region_number())
            .or_default();
    }

    // Merge and validate the new region wal options.
    let validated_region_wal_options = merge_and_validate_region_wal_options(
        &region_wal_options,
        new_region_wal_options,
        new_region_routes,
        table_id,
    )?;
    info!(
        "Updating table route for table: {}, new region routes: {:?}",
        table_id, new_region_routes
    );
    Ok((
        datanode_table_value.region_info,
        validated_region_wal_options,
    ))
}

/// Adds the record that GC needs to find the retired `source` to `route_txn`. The transaction
/// writes nothing if the route or the repartition mapping changed after it was read.
pub(crate) async fn build_split_metadata_txn(
    manager: &TableMetadataManagerRef,
    table_id: TableId,
    route_txn: Txn,
    source: RegionId,
    targets: &[RegionId],
) -> Result<Txn> {
    let mappings = manager.table_repart_manager();
    let mut current = mappings
        .get_with_raw_bytes(table_id)
        .await
        .context(error::TableMetadataManagerSnafu)?;
    // The CAS compares the original bytes, so we can reuse the decoded map.
    let mut next = current
        .as_deref_mut()
        .map(std::mem::take)
        .unwrap_or_default();
    next.update_mappings(source, targets);
    let mapping_txn = match &current {
        Some(current) => {
            mappings
                .build_update_txn(table_id, current, &next)
                .context(error::TableMetadataManagerSnafu)?
                .0
        }
        None => {
            mappings
                .build_create_txn(table_id, &next)
                .context(error::TableMetadataManagerSnafu)?
                .0
        }
    };
    let txn = route_txn.merge(mapping_txn);
    let max_ops = manager
        .max_txn_ops()
        .context(error::TableMetadataManagerSnafu)?;
    ensure!(
        txn.max_operations() <= max_ops,
        error::InvalidArgumentsSnafu {
            err_msg: format!(
                "Split of table {table_id} requires {} transaction operations, limit: {max_ops}",
                txn.max_operations()
            ),
        }
    );
    Ok(txn)
}

/// Commits a transaction of [build_split_metadata_txn]. An error does not tell whether it was
/// applied, because the reply may be lost. Every error is retryable, so that the caller reads the
/// route again.
pub(crate) async fn update_split_metadata(
    manager: &TableMetadataManagerRef,
    table_id: TableId,
    txn: Txn,
) -> Result<()> {
    let response = manager
        .kv_backend()
        .txn(txn)
        .await
        .context(error::TableMetadataManagerSnafu)
        .map_err(BoxedError::new)
        .with_context(|_| error::RetryLaterWithSourceSnafu {
            reason: format!("Failed to commit the split of table {table_id}"),
        })?;
    ensure!(
        response.succeeded,
        error::RetryLaterSnafu {
            reason: format!("Route or repartition mapping changed for table {table_id}"),
        }
    );
    Ok(())
}

/// Merges and validates region WAL options for repartition.
///
/// This function:
/// 1. Validates that new WAL options don't overwrite existing ones
/// 2. Merges existing `region_wal_options` with new `new_region_wal_options`
/// 3. Filters out WAL options for regions that are not in `new_region_routes`
/// 4. Validates that every region in `new_region_routes` has a corresponding WAL option
///
/// # Arguments
/// * `region_wal_options` - Existing region WAL options from datanode table
/// * `new_region_wal_options` - New region WAL options to merge (should only contain newly allocated regions)
/// * `new_region_routes` - The new region routes after repartition
/// * `table_id` - Table ID for error reporting
///
/// # Returns
/// Returns the merged and filtered WAL options, ensuring all regions have options.
///
/// # Errors
/// Returns an error if:
/// - New WAL options try to overwrite existing ones for the same region
/// - Any region in `new_region_routes` is missing a WAL option
pub fn merge_and_validate_region_wal_options(
    region_wal_options: &RegionWalOptions,
    mut new_region_wal_options: RegionWalOptions,
    new_region_routes: &[RegionRoute],
    table_id: TableId,
) -> Result<RegionWalOptions> {
    // Doesn't allow overwriting existing WAL options.
    for region_number in new_region_wal_options.keys() {
        if region_wal_options.contains_key(region_number) {
            return error::UnexpectedSnafu {
                violated: format!(
                    "Overwriting existing WAL option for region: {}",
                    RegionId::new(table_id, *region_number)
                ),
            }
            .fail();
        }
    }

    new_region_wal_options.extend(region_wal_options.clone());

    // Extract region numbers from new routes
    let region_numbers: HashSet<RegionNumber> = new_region_routes
        .iter()
        .map(|r| r.region.id.region_number())
        .collect();

    // Filter out WAL options for regions that are not in new_region_routes
    new_region_wal_options.retain(|k, _| region_numbers.contains(k));

    // Validate that every region has a WAL option
    ensure!(
        region_numbers.len() == new_region_wal_options.len(),
        error::UnexpectedSnafu {
            violated: format!(
                "Mismatch between number of region_numbers ({}) and new_region_wal_options ({}) for table: {}",
                region_numbers.len(),
                new_region_wal_options.len(),
                table_id
            ),
        }
    );

    Ok(new_region_wal_options)
}

/// Returns whether an ordinary repartition group committed, which only a merge leaves evidence
/// of: its ExitStaging removes the routes of the retiring sources, and nothing else removes them
/// while the parent runs. Expressions and staging flags can't tell: after a restart releases
/// the group's locks, a migration can end staging on a route that ApplyStaging updated.
/// [`is_private_split_committed`] checks a private split.
pub(crate) fn is_group_committed(
    region_routes: &[RegionRoute],
    retiring_region_ids: &[RegionId],
) -> bool {
    !retiring_region_ids.is_empty()
        && retiring_region_ids
            .iter()
            .all(|region_id| !region_routes.iter().any(|r| r.region.id == *region_id))
}

/// The CAS replaces the source with all `targets`, of which a split has at least two. Anything
/// else is unsafe to clean up.
pub(crate) fn is_private_split_committed(
    routes: &[RegionRoute],
    source: RegionId,
    targets: &[RegionRoute],
) -> Result<bool> {
    let mut missing: HashSet<_> = targets.iter().map(|t| t.region.id).collect();
    let mut has_source = false;
    for route in routes {
        has_source |= route.region.id == source;
        missing.remove(&route.region.id);
    }
    match (has_source, missing.len()) {
        (true, count) if count == targets.len() => Ok(false),
        (false, 0) => Ok(true),
        _ => error::UnexpectedSnafu {
            violated: format!(
                "Ambiguous split routes for source {source}, targets: {:?}",
                targets.iter().map(|t| t.region.id).collect::<Vec<_>>()
            ),
        }
        .fail(),
    }
}

/// Restores group staging metadata in-place for parent repartition rollback.
///
/// This helper lives in repartition utilities instead of the group subprocedure
/// because parent repartition owns crash recovery and rollback selection.
///
/// The function mutates `region_routes` in place to avoid rebuilding the route
/// vector for each selected plan. It restores:
/// - source-region leader staging flags,
/// - merge-source `ignore_all_writes` markers for pending-deallocate sources,
/// - target-region partition expressions,
/// - target-region write-route policies,
/// - target-region leader staging flags.
///
/// `original_target_routes` contains only pre-existing target routes.
/// Newly allocated targets are removed by parent rollback instead of being
/// restored here.
pub fn rollback_group_metadata_routes(
    group_id: GroupId,
    source_regions: &[SourceRegionDescriptor],
    original_target_routes: &[RegionRoute],
    allocated_region_ids: &[RegionId],
    pending_deallocate_region_ids: &[RegionId],
    region_routes_map: &mut HashMap<RegionId, &mut RegionRoute>,
) -> Result<()> {
    for source in source_regions {
        let region_id = source.region_id();
        let region_route = region_routes_map.get_mut(&region_id).context(
            error::RepartitionSourceRegionMissingSnafu {
                group_id,
                region_id,
            },
        )?;
        region_route.clear_leader_staging();
        region_route.region.partition_expr = source.route_expr_for_rollback()?;
        if pending_deallocate_region_ids.contains(&region_id) {
            region_route.clear_ignore_all_writes();
        }
    }

    for target in original_target_routes {
        let Some(region_route) = region_routes_map.get_mut(&target.region.id) else {
            // Ignores newly allocated region routes that do not exist in the current region routes.
            // They may have already been deleted (to ensure idempotency).
            if allocated_region_ids.contains(&target.region.id) {
                continue;
            }

            return error::RepartitionTargetRegionMissingSnafu {
                group_id,
                region_id: target.region.id,
            }
            .fail();
        };
        region_route.region.partition_expr = target.region.partition_expr.clone();
        region_route.write_route_policy = target.write_route_policy;
        region_route.clear_leader_staging();
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use std::assert_matches;
    use std::collections::HashSet;
    use std::sync::Arc;

    use common_meta::key::datanode_table::DatanodeTableKey;
    use common_meta::key::{MetadataKey, MetadataValue, TableMetadataManager};
    use common_meta::kv_backend::test_util::MockKvBackendBuilder;
    use common_meta::kv_backend::txn::TxnOp;
    use common_meta::peer::Peer;
    use common_meta::rpc::router::{LeaderState, Region, RegionOwnership, RegionRoute};
    use common_meta::rpc::store::{PutRequest, RangeResponse};
    use common_wal::options::{KafkaWalOptions, WalOptions};
    use store_api::storage::RegionId;
    use uuid::Uuid;

    use super::*;
    use crate::procedure::repartition::group::update_metadata::UpdateMetadata;
    use crate::procedure::repartition::plan::{SourceRegionDescriptor, TargetRegionDescriptor};
    use crate::procedure::repartition::test_util::{
        TestingEnv, new_private_split, range_expr, test_region_route,
    };

    /// Helper function to create a Kafka WAL option from a topic name.
    fn kafka_wal_option(topic: &str) -> WalOptions {
        WalOptions::Kafka(KafkaWalOptions::new(topic.to_string()))
    }

    fn new_region_route(region_id: u64, datanode_id: u64) -> RegionRoute {
        RegionRoute {
            region: Region {
                id: RegionId::from_u64(region_id),
                ..Default::default()
            },
            leader_peer: Some(Peer::empty(datanode_id)),
            follower_peers: vec![],
            leader_state: None,
            leader_down_since: None,
            write_route_policy: None,
            ..Default::default()
        }
    }

    fn new_staged_region_route(
        region_id: RegionId,
        partition_expr: &str,
        leader_state: Option<LeaderState>,
        ignore_all_writes: bool,
    ) -> RegionRoute {
        let mut route = RegionRoute {
            region: Region {
                id: region_id,
                partition_expr: partition_expr.to_string(),
                ..Default::default()
            },
            leader_peer: Some(Peer::empty(1)),
            leader_state,
            ..Default::default()
        };

        if ignore_all_writes {
            route.set_ignore_all_writes();
        }

        route
    }

    fn original_target_routes(
        region_routes: &[RegionRoute],
        targets: &[TargetRegionDescriptor],
    ) -> Vec<RegionRoute> {
        let target_ids = targets
            .iter()
            .map(|target| target.region_id)
            .collect::<HashSet<_>>();
        region_routes
            .iter()
            .filter(|route| target_ids.contains(&route.region.id))
            .cloned()
            .collect()
    }

    #[test]
    fn test_merge_and_validate_region_wal_options_success() {
        let table_id = 1;
        let existing_wal_options: RegionWalOptions = vec![
            (1, kafka_wal_option("topic_1")),
            (2, kafka_wal_option("topic_2")),
        ]
        .into_iter()
        .collect();
        let new_wal_options: RegionWalOptions =
            vec![(3, kafka_wal_option("topic_3"))].into_iter().collect();
        let new_region_routes = vec![
            new_region_route(1, 1),
            new_region_route(2, 2),
            new_region_route(3, 3),
        ];
        let result = merge_and_validate_region_wal_options(
            &existing_wal_options,
            new_wal_options,
            &new_region_routes,
            table_id,
        )
        .unwrap();

        // Should have all three regions
        assert_eq!(result.len(), 3);
        assert!(result.contains_key(&1));
        assert!(result.contains_key(&2));
        assert!(result.contains_key(&3));
        // Existing options should be preserved
        assert_eq!(result.get(&1).unwrap(), &kafka_wal_option("topic_1"));
        assert_eq!(result.get(&2).unwrap(), &kafka_wal_option("topic_2"));
        // New option should be present
        assert_eq!(result.get(&3).unwrap(), &kafka_wal_option("topic_3"));
    }

    #[test]
    fn test_merge_and_validate_region_wal_options_new_overrides_existing() {
        let table_id = 1;
        let existing_wal_options: RegionWalOptions = vec![(1, kafka_wal_option("topic_1_old"))]
            .into_iter()
            .collect();
        let new_wal_options: RegionWalOptions = vec![(1, kafka_wal_option("topic_1_new"))]
            .into_iter()
            .collect();
        let new_region_routes = vec![new_region_route(1, 1)];
        merge_and_validate_region_wal_options(
            &existing_wal_options,
            new_wal_options,
            &new_region_routes,
            table_id,
        )
        .unwrap_err();
    }

    #[test]
    fn test_merge_and_validate_region_wal_options_filters_removed_regions() {
        let table_id = 1;
        let existing_wal_options: RegionWalOptions = vec![
            (1, kafka_wal_option("topic_1")),
            (2, kafka_wal_option("topic_2")),
            (3, kafka_wal_option("topic_3")),
        ]
        .into_iter()
        .collect();
        let new_wal_options = HashMap::new();
        // Only regions 1 and 2 are in new routes (region 3 removed)
        let new_region_routes = vec![new_region_route(1, 1), new_region_route(2, 2)];
        let result = merge_and_validate_region_wal_options(
            &existing_wal_options,
            new_wal_options,
            &new_region_routes,
            table_id,
        )
        .unwrap();

        // Should only have regions 1 and 2 (region 3 filtered out)
        assert_eq!(result.len(), 2);
        assert!(result.contains_key(&1));
        assert!(result.contains_key(&2));
        assert!(!result.contains_key(&3));
    }

    #[test]
    fn test_merge_and_validate_region_wal_options_missing_option() {
        let table_id = 1;
        let existing_wal_options: RegionWalOptions =
            vec![(1, kafka_wal_option("topic_1"))].into_iter().collect();
        let new_wal_options = HashMap::new();
        // Region 2 is in routes but has no WAL option
        let new_region_routes = vec![new_region_route(1, 1), new_region_route(2, 2)];
        let result = merge_and_validate_region_wal_options(
            &existing_wal_options,
            new_wal_options,
            &new_region_routes,
            table_id,
        );
        // Should fail validation
        assert!(result.is_err());
        let error_msg = result.unwrap_err().to_string();
        assert!(error_msg.contains("Mismatch"));
        assert!(error_msg.contains(&table_id.to_string()));
    }

    #[test]
    fn test_private_split_commit_replaces_the_source_with_every_target() {
        let route = |number| test_region_route(RegionId::new(1024, number), "");
        let source = RegionId::new(1024, 1);
        let targets = [route(2), route(3), route(4)];
        let committed = |visible: &[u32]| {
            let routes = visible.iter().map(|n| route(*n)).collect::<Vec<_>>();
            is_private_split_committed(&routes, source, &targets)
        };
        assert!(!committed(&[1, 5]).unwrap());
        assert!(committed(&[2, 3, 4, 5]).unwrap());
        for partial in [&[2, 3][..], &[2, 2, 3], &[1, 2, 3, 4], &[1, 4], &[5]] {
            committed(partial).unwrap_err();
        }
    }

    #[tokio::test]
    async fn test_split_metadata_txn_requires_an_unchanged_mapping() {
        let env = TestingEnv::new();
        let (group, split) = new_private_split(&env, 1024).await;
        let manager = &env.table_metadata_manager;
        let route_storage = manager.table_route_manager().table_route_storage();
        let mappings = manager.table_repart_manager();
        let assignments = || async {
            let mut assignments = vec![];
            for datanode in [1, 12, 14] {
                let key = DatanodeTableKey::new(datanode, 1024);
                let value = manager.datanode_table_manager().get(&key).await;
                assignments.push(value.unwrap());
            }
            assignments
        };
        let assigned = assignments().await;
        let current = route_storage.get_with_raw_bytes(1024).await.unwrap();
        let current = current.unwrap();
        let (info, wal_options) = prepare_table_route_update(
            manager,
            1024,
            &current,
            &split.target_routes,
            split.wal_options.clone(),
        )
        .await
        .unwrap();
        let source = RegionId::new(1024, 1);

        // The first round creates the mapping, the second one updates it.
        for other in [8, 9] {
            let (route_txn, _) = manager
                .build_update_table_route_txn(
                    1024,
                    info.clone(),
                    &current,
                    split.target_routes.clone(),
                    &info.region_options,
                    &wal_options,
                )
                .unwrap();
            let targets = &group.allocated_region_ids;
            let txn = build_split_metadata_txn(manager, 1024, route_txn, source, targets)
                .await
                .unwrap();
            let other = HashMap::from([(RegionId::new(1024, other), vec![source])]);
            mappings.update_mappings(1024, &other).await.unwrap();
            let expected = mappings.get(1024).await.unwrap();

            let err = update_split_metadata(manager, 1024, txn).await.unwrap_err();
            assert!(err.is_retryable());
            assert_eq!(mappings.get(1024).await.unwrap(), expected);
            assert_eq!(assignments().await, assigned);
            let route = route_storage.get_with_raw_bytes(1024).await.unwrap();
            assert_eq!(route.unwrap().get_raw_bytes(), current.get_raw_bytes());
        }
    }

    #[tokio::test]
    async fn test_split_metadata_txn_fits_the_operation_limit() {
        let [source, target] = [1, 2].map(|number| RegionId::new(1024, number));
        for (limit, fits) in [(3, true), (2, false)] {
            let kv = MockKvBackendBuilder::default()
                .range_fn(Arc::new(|_| {
                    Ok(RangeResponse {
                        kvs: vec![],
                        more: false,
                    })
                }))
                .max_txn_ops(limit)
                .build()
                .unwrap();
            let manager = Arc::new(TableMetadataManager::new(Arc::new(kv)));
            // The mapping adds the third operation.
            let puts = [1, 2].map(|key| TxnOp::Put(vec![key], vec![]));
            let route_txn = Txn::new().and_then(puts);
            let txn = build_split_metadata_txn(&manager, 1024, route_txn, source, &[target]).await;
            if fits {
                assert_eq!(txn.unwrap().max_operations(), limit);
            } else {
                assert_matches!(txn.unwrap_err(), error::Error::InvalidArguments { .. });
            }
        }
    }

    #[tokio::test]
    async fn test_route_update_reads_the_assignment_of_the_first_new_leader() {
        let env = TestingEnv::new();
        let mut route = test_region_route(RegionId::new(1024, 1), "");
        route.follower_peers = vec![Peer::empty(2)];
        env.create_physical_table_metadata(1024, vec![route.clone()])
            .await;
        let manager = &env.table_metadata_manager;
        // Marks the assignment of the follower.
        let key = DatanodeTableKey::new(2, 1024);
        let assignments = manager.datanode_table_manager();
        let mut value = assignments.get(&key).await.unwrap().unwrap();
        let path = value.region_info.region_storage_path;
        value.region_info.region_storage_path = "follower".to_string();
        let put = PutRequest::new()
            .with_key(key.to_bytes())
            .with_value(value.try_as_raw_value().unwrap());
        manager.kv_backend().put(put).await.unwrap();

        let current = TableRouteValue::physical(vec![route.clone()]);
        for (leader, path) in [(2, "follower"), (3, path.as_str())] {
            route.leader_peer = Some(Peer::empty(leader));
            let (info, _) = prepare_table_route_update(
                manager,
                1024,
                &current,
                &[route.clone()],
                HashMap::new(),
            )
            .await
            .unwrap();
            assert_eq!(info.region_storage_path, path);
        }
    }

    #[test]
    fn test_rollback_group_metadata_routes_split_case() {
        let group_id = Uuid::new_v4();
        let table_id = 1024;
        let mut original_region_routes = vec![
            new_staged_region_route(
                RegionId::new(table_id, 1),
                &range_expr("x", 0, 100).as_json_str().unwrap(),
                None,
                false,
            ),
            new_staged_region_route(
                RegionId::new(table_id, 2),
                &range_expr("x", 100, 200).as_json_str().unwrap(),
                None,
                false,
            ),
            new_staged_region_route(RegionId::new(table_id, 3), "", None, false),
        ];
        for route in &mut original_region_routes {
            route.ownership = Some(RegionOwnership {
                owner_term: 6,
                leader_start_term: 5,
            });
        }
        let sources = vec![SourceRegionDescriptor::partitioned(
            RegionId::new(table_id, 1),
            range_expr("x", 0, 100),
        )];
        let targets = vec![
            TargetRegionDescriptor {
                region_id: RegionId::new(table_id, 1),
                partition_expr: range_expr("x", 0, 50),
            },
            TargetRegionDescriptor {
                region_id: RegionId::new(table_id, 3),
                partition_expr: range_expr("x", 50, 100),
            },
        ];
        let mut applied_region_routes = UpdateMetadata::apply_staging_region_routes(
            group_id,
            &sources,
            &targets,
            &[],
            &original_region_routes,
        )
        .unwrap();
        let target_routes = original_target_routes(&original_region_routes, &targets);
        // The term advances after the target routes were captured.
        let latest_ownership = Some(RegionOwnership {
            owner_term: 7,
            leader_start_term: 7,
        });
        applied_region_routes[0].ownership = latest_ownership;
        original_region_routes[0].ownership = latest_ownership;

        rollback_group_metadata_routes(
            group_id,
            &sources,
            &target_routes,
            &[],
            &[],
            &mut applied_region_routes
                .iter_mut()
                .map(|route| (route.region.id, route))
                .collect(),
        )
        .unwrap();

        assert_eq!(applied_region_routes, original_region_routes);
    }

    #[test]
    fn test_rollback_group_metadata_routes_default_source_restores_empty_expr() {
        let group_id = Uuid::new_v4();
        let table_id = 1024;
        let default_region_id = RegionId::new(table_id, 1);
        let allocated_region_id = RegionId::new(table_id, 2);
        let source_regions = vec![SourceRegionDescriptor::Default {
            region_id: default_region_id,
        }];
        let target_regions = vec![
            TargetRegionDescriptor {
                region_id: default_region_id,
                partition_expr: range_expr("x", 0, 50),
            },
            TargetRegionDescriptor {
                region_id: allocated_region_id,
                partition_expr: range_expr("x", 50, 100),
            },
        ];
        let current_region_routes = vec![
            new_staged_region_route(default_region_id, "", None, false),
            new_staged_region_route(allocated_region_id, "", None, false),
        ];
        let original_target_routes = vec![current_region_routes[0].clone()];
        let mut applied_region_routes = UpdateMetadata::apply_staging_region_routes(
            group_id,
            &source_regions,
            &target_regions,
            &[],
            &current_region_routes,
        )
        .unwrap();
        assert_eq!(
            applied_region_routes[0].region.partition_expr,
            range_expr("x", 0, 50).as_json_str().unwrap()
        );

        rollback_group_metadata_routes(
            group_id,
            &source_regions,
            &original_target_routes,
            &[allocated_region_id],
            &[],
            &mut applied_region_routes
                .iter_mut()
                .map(|route| (route.region.id, route))
                .collect(),
        )
        .unwrap();

        assert_eq!(applied_region_routes[0].region.partition_expr, "");
        assert!(!applied_region_routes[0].is_leader_staging());
    }

    #[test]
    fn test_rollback_group_metadata_routes_merge_case_is_idempotent() {
        let group_id = Uuid::new_v4();
        let table_id = 1024;
        let original_region_routes = vec![
            new_staged_region_route(
                RegionId::new(table_id, 1),
                &range_expr("x", 0, 100).as_json_str().unwrap(),
                None,
                false,
            ),
            new_staged_region_route(
                RegionId::new(table_id, 2),
                &range_expr("x", 100, 200).as_json_str().unwrap(),
                None,
                false,
            ),
            new_staged_region_route(
                RegionId::new(table_id, 3),
                &range_expr("x", 200, 300).as_json_str().unwrap(),
                None,
                false,
            ),
        ];
        let sources = vec![
            SourceRegionDescriptor::partitioned(
                RegionId::new(table_id, 1),
                range_expr("x", 0, 100),
            ),
            SourceRegionDescriptor::partitioned(
                RegionId::new(table_id, 2),
                range_expr("x", 100, 200),
            ),
        ];
        let targets = vec![TargetRegionDescriptor {
            region_id: RegionId::new(table_id, 1),
            partition_expr: range_expr("x", 0, 200),
        }];
        let target_routes = original_target_routes(&original_region_routes, &targets);
        let mut once = UpdateMetadata::apply_staging_region_routes(
            group_id,
            &sources,
            &targets,
            &[RegionId::new(table_id, 2)],
            &original_region_routes,
        )
        .unwrap();

        rollback_group_metadata_routes(
            group_id,
            &sources,
            &target_routes,
            &[],
            &[RegionId::new(table_id, 2)],
            &mut once
                .iter_mut()
                .map(|route| (route.region.id, route))
                .collect(),
        )
        .unwrap();
        let mut twice = once.clone();
        rollback_group_metadata_routes(
            group_id,
            &sources,
            &target_routes,
            &[],
            &[RegionId::new(table_id, 2)],
            &mut twice
                .iter_mut()
                .map(|route| (route.region.id, route))
                .collect(),
        )
        .unwrap();

        assert_eq!(once, original_region_routes);
        assert_eq!(once, twice);
    }
}
