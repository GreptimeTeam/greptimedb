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
use std::fmt::Display;
use std::time::Duration;

use common_meta::key::TableMetadataManagerRef;
use common_meta::peer::Peer;
use common_meta::rpc::router::RegionRoute;
use common_telemetry::warn;
use snafu::{OptionExt, ResultExt};
use store_api::storage::{RegionId, TableId};

use crate::error::{self, Result};
use crate::procedure::region_migration::{
    DEFAULT_REGION_MIGRATION_TIMEOUT, RegionMigrationProcedureTask, RegionMigrationTriggerReason,
};

/// A migration task describing how regions are intended to move between peers.
#[derive(Debug, Clone)]
pub struct RegionMigrationTaskBatch {
    /// Region ids involved in this migration.
    pub region_ids: Vec<RegionId>,
    /// Source peer where regions currently reside.
    pub from_peer: Peer,
    /// Destination peer to migrate regions to.
    pub to_peer: Peer,
    /// Timeout for migration.
    pub timeout: Duration,
    /// Reason why this migration was triggered.
    pub trigger_reason: RegionMigrationTriggerReason,
}

impl From<RegionMigrationProcedureTask> for RegionMigrationTaskBatch {
    fn from(task: RegionMigrationProcedureTask) -> Self {
        Self {
            region_ids: vec![task.region_id],
            from_peer: task.from_peer,
            to_peer: task.to_peer,
            timeout: task.timeout,
            trigger_reason: task.trigger_reason,
        }
    }
}

impl RegionMigrationTaskBatch {
    /// Returns the per-region tasks sharing this batch's peers and execution budget.
    pub fn tasks(&self) -> impl Iterator<Item = RegionMigrationProcedureTask> + '_ {
        self.region_ids.iter().copied().map(|region_id| {
            RegionMigrationProcedureTask::new(
                region_id,
                self.from_peer.clone(),
                self.to_peer.clone(),
                self.timeout,
                self.trigger_reason,
            )
        })
    }

    /// Constructs a [`RegionMigrationTaskBatch`] from a vector of region migration procedure tasks.
    ///
    /// Aggregates region IDs, determines source and destination peers, sets an appropriate timeout,
    /// and assigns the trigger reason for the migration batch.
    ///
    /// # Panic
    /// if the `tasks` are empty.
    pub fn from_tasks(tasks: Vec<(RegionMigrationProcedureTask, u32)>) -> Self {
        let max_count = tasks.iter().map(|(_, count)| *count).max().unwrap_or(1);
        let region_ids = tasks.iter().map(|(r, _)| r.region_id).collect::<Vec<_>>();
        let from_peer = tasks[0].0.from_peer.clone();
        let to_peer = tasks[0].0.to_peer.clone();
        let timeout = DEFAULT_REGION_MIGRATION_TIMEOUT * max_count;
        let trigger_reason = RegionMigrationTriggerReason::Failover;
        Self {
            region_ids,
            from_peer,
            to_peer,
            timeout,
            trigger_reason,
        }
    }
}

impl Display for RegionMigrationTaskBatch {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "RegionMigrationTask {{ region_ids: {:?}, from_peer: {:?}, to_peer: {:?}, timeout: {:?}, trigger_reason: {:?} }}",
            self.region_ids, self.from_peer, self.to_peer, self.timeout, self.trigger_reason
        )
    }
}

impl RegionMigrationTaskBatch {
    /// Returns the table regions map.
    ///
    /// The key is the table id, the value is the region ids of the table.
    pub(crate) fn table_regions(&self) -> HashMap<TableId, HashSet<RegionId>> {
        let mut table_regions = HashMap::new();
        for region_id in &self.region_ids {
            table_regions
                .entry(region_id.table_id())
                .or_insert_with(HashSet::new)
                .insert(*region_id);
        }
        table_regions
    }
}

/// Classifies regions during migration batch construction.
/// Route analysis fills metadata categories; the builder adds tracker-owned regions.
#[derive(Debug, Clone, Default, PartialEq)]
pub(crate) struct RegionMigrationAnalysis {
    /// Regions already owned by another migration, populated by the batch builder.
    pub(crate) migrating: Vec<RegionId>,
    /// Regions already migrated to the `to_peer`.
    pub(crate) migrated: Vec<RegionId>,
    /// Regions where the leader peer has changed.
    pub(crate) leader_changed: Vec<RegionId>,
    /// Regions where `to_peer` is already a follower (conflict).
    pub(crate) peer_conflict: Vec<RegionId>,
    /// Regions whose table is not found.
    pub(crate) table_not_found: Vec<RegionId>,
    /// Regions whose table exists but region route is not found (e.g., removed after repartition).
    pub(crate) region_not_found: Vec<RegionId>,
    /// Regions still pending migration.
    pub(crate) pending: Vec<RegionId>,
    /// `from_peer` as recorded in the route of a pending region.
    pub(crate) route_from_peer: Option<Peer>,
}

fn leader_peer(region_route: &RegionRoute) -> Result<&Peer> {
    region_route
        .leader_peer
        .as_ref()
        .with_context(|| error::UnexpectedSnafu {
            violated: format!(
                "Region route leader peer is not found in region({})",
                region_route.region.id
            ),
        })
}

/// Returns true if the region has already been migrated to `to_peer`.
fn has_migrated(region_route: &RegionRoute, to_peer_id: u64) -> Result<bool> {
    if region_route.is_leader_downgrading() {
        return Ok(false);
    }

    let leader_peer = leader_peer(region_route)?;
    Ok(leader_peer.id == to_peer_id)
}

/// Where a leader migration of one region stands against the region's current route.
pub(crate) enum LeaderMigrationState<'a> {
    /// The leader is already on `to_peer`.
    Migrated,
    /// The leader is on a peer other than `from_peer`.
    LeaderChanged { leader_id: u64 },
    /// `to_peer` is already a follower of the region.
    PeerConflict,
    /// The region can be migrated; `leader` is `from_peer` as recorded in the route.
    Pending { leader: &'a Peer },
}

/// Classifies a leader migration; shared by single-region and batch submissions.
pub(crate) fn classify_leader_migration(
    region_route: &RegionRoute,
    from_peer_id: u64,
    to_peer_id: u64,
) -> Result<LeaderMigrationState<'_>> {
    if has_migrated(region_route, to_peer_id)? {
        return Ok(LeaderMigrationState::Migrated);
    }
    let leader = leader_peer(region_route)?;
    if leader.id != from_peer_id {
        return Ok(LeaderMigrationState::LeaderChanged {
            leader_id: leader.id,
        });
    }
    if region_route.is_follower(to_peer_id) {
        return Ok(LeaderMigrationState::PeerConflict);
    }
    Ok(LeaderMigrationState::Pending { leader })
}

/// Replaces a `from_peer` without an address, such as a failover source missing from the
/// lease table after a metasrv leader switch, with the route's leader of the same id.
pub(crate) fn fill_from_peer_addr(from_peer: &mut Peer, route_leader: &Peer, regions: &[RegionId]) {
    if from_peer.addr.is_empty() {
        warn!(
            "The `from_peer` is unknown, use the leader peer({}) as the `from_peer`, regions: {:?}",
            route_leader, regions
        );
        *from_peer = route_leader.clone();
    }
}

/// Updates the verification result based on a single region route.
fn update_result_with_region_route(
    result: &mut RegionMigrationAnalysis,
    region_route: &RegionRoute,
    from_peer_id: u64,
    to_peer_id: u64,
) -> Result<()> {
    let region_id = region_route.region.id;
    match classify_leader_migration(region_route, from_peer_id, to_peer_id)? {
        LeaderMigrationState::Migrated => result.migrated.push(region_id),
        LeaderMigrationState::LeaderChanged { .. } => result.leader_changed.push(region_id),
        LeaderMigrationState::PeerConflict => result.peer_conflict.push(region_id),
        LeaderMigrationState::Pending { leader } => {
            result.pending.push(region_id);
            result.route_from_peer.get_or_insert_with(|| leader.clone());
        }
    }
    Ok(())
}

/// Analyzes the migration task and categorizes regions by their current state.
///
/// Returns a [`RegionMigrationAnalysis`] based on table routes.
/// The `migrating` category remains empty because this function does not access the tracker.
pub async fn analyze_region_migration_task(
    task: &RegionMigrationTaskBatch,
    table_metadata_manager: &TableMetadataManagerRef,
) -> Result<RegionMigrationAnalysis> {
    analyze_region_migration_task_with(task, table_metadata_manager, |result, route| {
        update_result_with_region_route(result, route, task.from_peer.id, task.to_peer.id)
    })
    .await
}

/// Classifies leader and follower migrations from the same table route snapshot.
pub(crate) async fn analyze_drain_migrations(
    task: &RegionMigrationTaskBatch,
    metadata: &TableMetadataManagerRef,
    include_followers: bool,
) -> Result<(RegionMigrationAnalysis, RegionMigrationAnalysis)> {
    let mut followers = RegionMigrationAnalysis::default();
    let leaders = analyze_region_migration_task_with(task, metadata, |leaders, route| {
        if include_followers && route.is_follower(task.from_peer.id) {
            if route.contains_peer(task.to_peer.id) {
                followers.peer_conflict.push(route.region.id);
            } else {
                followers.pending.push(route.region.id);
            }
            Ok(())
        } else {
            update_result_with_region_route(leaders, route, task.from_peer.id, task.to_peer.id)
        }
    })
    .await?;
    Ok((leaders, followers))
}

async fn analyze_region_migration_task_with(
    task: &RegionMigrationTaskBatch,
    table_metadata_manager: &TableMetadataManagerRef,
    mut classify: impl FnMut(&mut RegionMigrationAnalysis, &RegionRoute) -> Result<()>,
) -> Result<RegionMigrationAnalysis> {
    if task.to_peer.id == task.from_peer.id {
        return error::InvalidArgumentsSnafu {
            err_msg: format!(
                "The `from_peer_id`({}) can't equal `to_peer_id`({})",
                task.from_peer.id, task.to_peer.id
            ),
        }
        .fail();
    }
    let table_regions = task.table_regions();
    let table_ids = table_regions.keys().cloned().collect::<Vec<_>>();
    let mut result = RegionMigrationAnalysis::default();

    let table_routes = table_metadata_manager
        .table_route_manager()
        .table_route_storage()
        .batch_get_with_raw_bytes(&table_ids)
        .await
        .context(error::TableMetadataManagerSnafu)?;

    for (table_id, table_route) in table_ids.into_iter().zip(table_routes) {
        let region_ids = table_regions.get(&table_id).unwrap();
        let Some(table_route) = table_route else {
            result.table_not_found.extend(region_ids);
            continue;
        };
        // Throws error if the table route is not a physical table route.
        let region_routes = table_route.region_routes().with_context(|_| {
            error::UnexpectedLogicalRouteTableSnafu {
                err_msg: format!("TableRoute({table_id:?}) is a non-physical TableRouteValue."),
            }
        })?;

        let existing_region_ids = region_routes
            .iter()
            .map(|r| r.region.id)
            .collect::<HashSet<_>>();

        for region_route in region_routes
            .iter()
            .filter(|r| region_ids.contains(&r.region.id))
        {
            classify(&mut result, region_route)?;
        }

        for region_id in region_ids {
            if !existing_region_ids.contains(region_id) {
                result.region_not_found.push(*region_id);
            }
        }
    }

    Ok(result)
}

#[cfg(test)]
mod tests {

    use std::assert_matches;
    use std::sync::Arc;
    use std::time::Duration;

    use common_meta::key::TableMetadataManager;
    use common_meta::key::table_route::{
        LogicalTableRouteValue, PhysicalTableRouteValue, TableRouteValue,
    };
    use common_meta::kv_backend::TxnService;
    use common_meta::kv_backend::memory::MemoryKvBackend;
    use common_meta::peer::Peer;
    use common_meta::rpc::router::{Region, RegionRoute};
    use store_api::storage::RegionId;

    use crate::error::Error;
    use crate::procedure::region_migration::RegionMigrationTriggerReason;
    use crate::procedure::region_migration::utils::{
        RegionMigrationAnalysis, RegionMigrationTaskBatch, analyze_region_migration_task,
        update_result_with_region_route,
    };

    #[test]
    fn test_update_result_with_region_route() {
        // The region is already migrated to the to_peer.
        let mut result = RegionMigrationAnalysis::default();
        let region_id = RegionId::new(1, 1);
        let region_route = RegionRoute {
            region: Region::new_test(region_id),
            leader_peer: Some(Peer::empty(1)),
            follower_peers: vec![],
            leader_state: None,
            leader_down_since: None,
            write_route_policy: None,
            ..Default::default()
        };
        update_result_with_region_route(&mut result, &region_route, 2, 1).unwrap();
        assert_eq!(
            result,
            RegionMigrationAnalysis {
                migrated: vec![region_id],
                ..Default::default()
            }
        );

        // Test region leader changed.
        let mut result = RegionMigrationAnalysis::default();
        let region_id = RegionId::new(1, 1);
        let region_route = RegionRoute {
            region: Region::new_test(region_id),
            leader_peer: Some(Peer::empty(1)),
            follower_peers: vec![],
            leader_state: None,
            leader_down_since: None,
            write_route_policy: None,
            ..Default::default()
        };
        update_result_with_region_route(&mut result, &region_route, 2, 3).unwrap();
        assert_eq!(
            result,
            RegionMigrationAnalysis {
                leader_changed: vec![region_id],
                ..Default::default()
            }
        );

        // Test region peer conflict.
        let mut result = RegionMigrationAnalysis::default();
        let region_id = RegionId::new(1, 1);
        let region_route = RegionRoute {
            region: Region::new_test(region_id),
            leader_peer: Some(Peer::empty(1)),
            follower_peers: vec![Peer::empty(2)],
            leader_state: None,
            leader_down_since: None,
            write_route_policy: None,
            ..Default::default()
        };
        update_result_with_region_route(&mut result, &region_route, 1, 2).unwrap();
        assert_eq!(
            result,
            RegionMigrationAnalysis {
                peer_conflict: vec![region_id],
                ..Default::default()
            }
        );

        // Test normal case.
        let mut result = RegionMigrationAnalysis::default();
        let region_id = RegionId::new(1, 1);
        let region_route = RegionRoute {
            region: Region::new_test(region_id),
            leader_peer: Some(Peer::empty(1)),
            follower_peers: vec![],
            leader_state: None,
            leader_down_since: None,
            write_route_policy: None,
            ..Default::default()
        };
        update_result_with_region_route(&mut result, &region_route, 1, 3).unwrap();
        assert_eq!(
            result,
            RegionMigrationAnalysis {
                pending: vec![region_id],
                route_from_peer: Some(Peer::empty(1)),
                ..Default::default()
            }
        );

        // Test leader peer not set
        let mut result = RegionMigrationAnalysis::default();
        let region_id = RegionId::new(1, 1);
        let region_route = RegionRoute {
            region: Region::new_test(region_id),
            leader_peer: None,
            follower_peers: vec![],
            leader_state: None,
            leader_down_since: None,
            write_route_policy: None,
            ..Default::default()
        };
        let err = update_result_with_region_route(&mut result, &region_route, 1, 3).unwrap_err();
        assert_matches!(err, Error::Unexpected { .. });
    }

    #[tokio::test]
    async fn test_analyze_region_migration_task_invalid_task() {
        let task = &RegionMigrationTaskBatch {
            region_ids: vec![RegionId::new(1, 1)],
            from_peer: Peer::empty(1),
            to_peer: Peer::empty(1),
            timeout: Duration::from_millis(1000),
            trigger_reason: RegionMigrationTriggerReason::Manual,
        };
        let kv_backend = Arc::new(MemoryKvBackend::default());
        let table_metadata_manager = Arc::new(TableMetadataManager::new(kv_backend.clone()));
        let err = analyze_region_migration_task(task, &table_metadata_manager)
            .await
            .unwrap_err();
        assert_matches!(err, Error::InvalidArguments { .. });
    }

    #[tokio::test]
    async fn test_analyze_region_migration_table_not_found() {
        let task = &RegionMigrationTaskBatch {
            region_ids: vec![RegionId::new(1, 1)],
            from_peer: Peer::empty(1),
            to_peer: Peer::empty(2),
            timeout: Duration::from_millis(1000),
            trigger_reason: RegionMigrationTriggerReason::Manual,
        };
        let kv_backend = Arc::new(MemoryKvBackend::default());
        let table_metadata_manager = Arc::new(TableMetadataManager::new(kv_backend.clone()));
        let result = analyze_region_migration_task(task, &table_metadata_manager)
            .await
            .unwrap();
        assert_eq!(
            result,
            RegionMigrationAnalysis {
                table_not_found: vec![RegionId::new(1, 1)],
                ..Default::default()
            }
        );
    }

    #[tokio::test]
    async fn test_analyze_region_migration_unexpected_logical_table() {
        let kv_backend = Arc::new(MemoryKvBackend::default());
        let table_metadata_manager = Arc::new(TableMetadataManager::new(kv_backend.clone()));
        let (txn, _) = table_metadata_manager
            .table_route_manager()
            .table_route_storage()
            .build_create_txn(
                1024,
                &TableRouteValue::Logical(LogicalTableRouteValue::new(1024)),
            )
            .unwrap();
        kv_backend.txn(txn).await.unwrap();
        let task = &RegionMigrationTaskBatch {
            region_ids: vec![RegionId::new(1024, 1)],
            from_peer: Peer::empty(1),
            to_peer: Peer::empty(2),
            timeout: Duration::from_millis(1000),
            trigger_reason: RegionMigrationTriggerReason::Manual,
        };
        let err = analyze_region_migration_task(task, &table_metadata_manager)
            .await
            .unwrap_err();
        assert_matches!(err, Error::UnexpectedLogicalRouteTable { .. });
    }

    #[tokio::test]
    async fn test_analyze_region_migration_normal_case() {
        let kv_backend = Arc::new(MemoryKvBackend::default());
        let table_metadata_manager = Arc::new(TableMetadataManager::new(kv_backend.clone()));
        let (txn, _) = table_metadata_manager
            .table_route_manager()
            .table_route_storage()
            .build_create_txn(
                1024,
                &TableRouteValue::Physical(PhysicalTableRouteValue::new(vec![
                    // Already migrated to the to_peer.
                    RegionRoute {
                        region: Region::new_test(RegionId::new(1024, 1)),
                        leader_peer: Some(Peer::empty(2)),
                        follower_peers: vec![],
                        leader_state: None,
                        leader_down_since: None,
                        write_route_policy: None,
                        ..Default::default()
                    },
                    // Leader peer changed.
                    RegionRoute {
                        region: Region::new_test(RegionId::new(1024, 2)),
                        leader_peer: Some(Peer::empty(3)),
                        follower_peers: vec![],
                        leader_state: None,
                        leader_down_since: None,
                        write_route_policy: None,
                        ..Default::default()
                    },
                    // Peer conflict.
                    RegionRoute {
                        region: Region::new_test(RegionId::new(1024, 3)),
                        leader_peer: Some(Peer::empty(1)),
                        follower_peers: vec![Peer::empty(2)],
                        leader_state: None,
                        leader_down_since: None,
                        write_route_policy: None,
                        ..Default::default()
                    },
                    // Normal case.
                    RegionRoute {
                        region: Region::new_test(RegionId::new(1024, 4)),
                        leader_peer: Some(Peer::empty(1)),
                        follower_peers: vec![],
                        leader_state: None,
                        leader_down_since: None,
                        write_route_policy: None,
                        ..Default::default()
                    },
                ])),
            )
            .unwrap();

        kv_backend.txn(txn).await.unwrap();
        let task = &RegionMigrationTaskBatch {
            region_ids: vec![
                RegionId::new(1024, 1),
                RegionId::new(1024, 2),
                RegionId::new(1024, 3),
                RegionId::new(1024, 4),
                // Region of existing table but route removed (e.g., after repartition).
                RegionId::new(1024, 5),
                RegionId::new(1025, 1),
            ],
            from_peer: Peer::empty(1),
            to_peer: Peer::empty(2),
            timeout: Duration::from_millis(1000),
            trigger_reason: RegionMigrationTriggerReason::Manual,
        };
        let result = analyze_region_migration_task(task, &table_metadata_manager)
            .await
            .unwrap();
        assert_eq!(
            result,
            RegionMigrationAnalysis {
                pending: vec![RegionId::new(1024, 4)],
                migrated: vec![RegionId::new(1024, 1)],
                leader_changed: vec![RegionId::new(1024, 2)],
                peer_conflict: vec![RegionId::new(1024, 3)],
                region_not_found: vec![RegionId::new(1024, 5)],
                table_not_found: vec![RegionId::new(1025, 1)],
                migrating: vec![],
                route_from_peer: Some(Peer::empty(1)),
            }
        );
    }
}
