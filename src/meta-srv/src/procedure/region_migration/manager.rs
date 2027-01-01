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

use std::collections::hash_map::Entry;
use std::collections::{HashMap, HashSet};
use std::fmt::Display;
use std::sync::{Arc, RwLock};
use std::time::Duration;

use common_event_recorder::PersistentEventContext;
use common_meta::key::table_info::TableInfoValue;
use common_meta::key::table_route::TableRouteValue;
use common_meta::peer::Peer;
use common_meta::rpc::router::RegionRoute;
use common_procedure::{
    ProcedureContext, ProcedureId, ProcedureManagerRef, ProcedureWithId, watcher,
};
use common_telemetry::{error, info};
use serde::{Deserialize, Serialize};
use snafu::{OptionExt, ResultExt, ensure};
use store_api::region_engine::RegionRole;
use store_api::storage::RegionId;
use table::table_name::TableName;

use crate::error::{self, Result};
use crate::metrics::{METRIC_META_REGION_MIGRATION_DATANODES, METRIC_META_REGION_MIGRATION_FAIL};
use crate::procedure::ensure_procedure_manager_ready;
use crate::procedure::region_migration::utils::{
    self, LeaderMigrationState, RegionMigrationAnalysis, RegionMigrationTaskBatch,
    analyze_region_migration_task,
};
use crate::procedure::region_migration::{
    DefaultContextFactory, PersistentContext, RegionMigrationProcedure,
};

pub type RegionMigrationManagerRef = Arc<RegionMigrationManager>;

/// Manager of region migration procedure.
pub struct RegionMigrationManager {
    procedure_manager: ProcedureManagerRef,
    context_factory: DefaultContextFactory,
    tracker: RegionMigrationProcedureTracker,
    follower_migration_factory: Option<RegionFollowerMigrationProcedureFactoryRef>,
}

#[derive(Default, Clone)]
pub struct RegionMigrationProcedureTracker {
    running_procedures: Arc<RwLock<HashMap<RegionId, RegionMigrationProcedureTask>>>,
}

impl RegionMigrationProcedureTracker {
    /// Returns the [RegionMigrationProcedureGuard] if current region isn't migrating.
    pub fn insert_running_procedure(
        &self,
        task: &RegionMigrationProcedureTask,
    ) -> Option<RegionMigrationProcedureGuard> {
        let mut procedures = self.running_procedures.write().unwrap();
        match procedures.entry(task.region_id) {
            Entry::Occupied(_) => None,
            Entry::Vacant(v) => {
                v.insert(task.clone());
                Some(RegionMigrationProcedureGuard {
                    region_id: task.region_id,
                    running_procedures: self.running_procedures.clone(),
                })
            }
        }
    }

    /// Acquires all guards for a batch, releasing earlier guards if any region is busy.
    pub fn insert_running_batch(
        &self,
        task: &RegionMigrationTaskBatch,
    ) -> Result<Vec<RegionMigrationProcedureGuard>> {
        task.tasks()
            .map(|task| {
                self.insert_running_procedure(&task)
                    .context(error::MigrationRunningSnafu {
                        region_id: task.region_id,
                    })
            })
            .collect()
    }

    /// Returns true if it contains the specific region(`region_id`).
    pub(crate) fn contains(&self, region_id: RegionId) -> bool {
        self.running_procedures
            .read()
            .unwrap()
            .contains_key(&region_id)
    }
}

/// The guard of running [RegionMigrationProcedureTask].
pub struct RegionMigrationProcedureGuard {
    region_id: RegionId,
    running_procedures: Arc<RwLock<HashMap<RegionId, RegionMigrationProcedureTask>>>,
}

impl Drop for RegionMigrationProcedureGuard {
    fn drop(&mut self) {
        let exists = self
            .running_procedures
            .read()
            .unwrap()
            .contains_key(&self.region_id);
        if exists {
            self.running_procedures
                .write()
                .unwrap()
                .remove(&self.region_id);
        }
    }
}

/// A task of region migration procedure.
#[derive(Debug, Clone)]
pub struct RegionMigrationProcedureTask {
    /// The region to migrate.
    pub region_id: RegionId,
    /// The source datanode.
    pub from_peer: Peer,
    /// The destination datanode.
    pub to_peer: Peer,
    /// The migration execution timeout.
    pub timeout: Duration,
    /// The reason for this migration.
    pub trigger_reason: RegionMigrationTriggerReason,
}

/// Builds follower migrations that hold a guard per region through rollback.
/// Recovery loaders reacquire those guards before resuming.
#[async_trait::async_trait]
pub trait RegionFollowerMigrationProcedureFactory: Send + Sync {
    /// Builds a procedure without submitting it; the caller owns its scheduling.
    async fn build(
        &self,
        context: ProcedureContext,
        task: RegionMigrationTaskBatch,
        guards: Vec<RegionMigrationProcedureGuard>,
    ) -> Result<ProcedureWithId>;
}

pub type RegionFollowerMigrationProcedureFactoryRef =
    Arc<dyn RegionFollowerMigrationProcedureFactory>;

/// The reason why the region migration procedure is triggered.
#[derive(Default, Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, strum::Display)]
#[strum(serialize_all = "PascalCase")]
pub enum RegionMigrationTriggerReason {
    #[default]
    /// The region migration procedure is triggered by unknown reason.
    Unknown,
    /// The region migration procedure is triggered by administrator.
    Manual,
    /// The region migration procedure is triggered by auto rebalance.
    AutoRebalance,
    /// The region migration procedure is triggered by failover.
    Failover,
}

impl RegionMigrationProcedureTask {
    pub fn new(
        region_id: RegionId,
        from_peer: Peer,
        to_peer: Peer,
        timeout: Duration,
        trigger_reason: RegionMigrationTriggerReason,
    ) -> Self {
        Self {
            region_id,
            from_peer,
            to_peer,
            timeout,
            trigger_reason,
        }
    }
}

impl Display for RegionMigrationProcedureTask {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "region: {}, from_peer: {}, to_peer: {}, trigger_reason: {}",
            self.region_id, self.from_peer, self.to_peer, self.trigger_reason
        )
    }
}

/// The result of submitting a region migration task.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct SubmitRegionMigrationTaskResult {
    /// Regions already migrated to the `to_peer`.
    pub migrated: Vec<RegionId>,
    /// Regions where the leader peer has changed.
    pub leader_changed: Vec<RegionId>,
    /// Regions where `to_peer` is already a follower (conflict).
    pub peer_conflict: Vec<RegionId>,
    /// Regions whose table is not found.
    pub table_not_found: Vec<RegionId>,
    /// Regions whose table exists but region route is not found (e.g., removed after repartition).
    pub region_not_found: Vec<RegionId>,
    /// Regions still pending migration.
    pub migrating: Vec<RegionId>,
    /// Regions that have been submitted for migration.
    pub submitted: Vec<RegionId>,
    /// The procedure id of the region migration procedure.
    pub procedure_id: Option<ProcedureId>,
}

/// A constructed migration batch that has not been submitted.
pub(crate) struct BuiltMigrationBatch {
    pub(crate) source_role: RegionRole,
    /// Region classifications from tracker, route, and table-info checks.
    pub(crate) analysis: RegionMigrationAnalysis,
    /// The procedure owning guards for the pending regions, if any remain.
    pub(crate) procedure: Option<ProcedureWithId>,
}

pub(crate) struct PreparedMigrationBatch {
    pub(crate) analysis: RegionMigrationAnalysis,
    guards: Vec<RegionMigrationProcedureGuard>,
}

impl RegionMigrationManager {
    /// Returns new [`RegionMigrationManager`]
    pub(crate) fn new(
        procedure_manager: ProcedureManagerRef,
        context_factory: DefaultContextFactory,
    ) -> Self {
        Self {
            procedure_manager,
            context_factory,
            tracker: RegionMigrationProcedureTracker::default(),
            follower_migration_factory: None,
        }
    }

    /// Enables follower migration with the given factory.
    pub fn with_follower_migration_factory(
        mut self,
        factory: RegionFollowerMigrationProcedureFactoryRef,
    ) -> Self {
        self.follower_migration_factory = Some(factory);
        self
    }

    /// Returns whether follower migration is available to RPC and drain callers.
    pub(crate) fn supports_follower_migration(&self) -> bool {
        self.follower_migration_factory.is_some()
    }

    /// Returns whether a migration can be built for this source role.
    pub(crate) fn supports_region_role(&self, role: RegionRole) -> bool {
        role != RegionRole::Follower || self.supports_follower_migration()
    }

    /// Returns the [`RegionMigrationProcedureTracker`].
    pub fn tracker(&self) -> &RegionMigrationProcedureTracker {
        &self.tracker
    }

    /// Registers the loader of [RegionMigrationProcedure] to the `ProcedureManager`.
    pub(crate) fn try_start(&self) -> Result<()> {
        let context_factory = self.context_factory.clone();
        let tracker = self.tracker.clone();
        self.procedure_manager
            .register_loader(
                RegionMigrationProcedure::TYPE_NAME,
                Box::new(move |json| {
                    let context_factory = context_factory.clone();
                    let tracker = tracker.clone();
                    RegionMigrationProcedure::from_json(json, context_factory, tracker)
                        .map(|p| Box::new(p) as _)
                }),
            )
            .context(error::RegisterProcedureLoaderSnafu {
                type_name: RegionMigrationProcedure::TYPE_NAME,
            })
    }

    fn insert_running_procedure(
        &self,
        task: &RegionMigrationProcedureTask,
    ) -> Option<RegionMigrationProcedureGuard> {
        self.tracker.insert_running_procedure(task)
    }

    fn verify_task(&self, task: &RegionMigrationProcedureTask) -> Result<()> {
        if task.to_peer.id == task.from_peer.id {
            return error::InvalidArgumentsSnafu {
                err_msg: "The `from_peer_id` can't equal `to_peer_id`",
            }
            .fail();
        }

        Ok(())
    }

    async fn retrieve_table_route(&self, region_id: RegionId) -> Result<TableRouteValue> {
        let table_route = self
            .context_factory
            .table_metadata_manager
            .table_route_manager()
            .table_route_storage()
            .get(region_id.table_id())
            .await
            .context(error::TableMetadataManagerSnafu)?
            .context(error::TableRouteNotFoundSnafu {
                table_id: region_id.table_id(),
            })?;

        Ok(table_route)
    }

    async fn retrieve_table_info(&self, region_id: RegionId) -> Result<TableInfoValue> {
        let table_route = self
            .context_factory
            .table_metadata_manager
            .table_info_manager()
            .get(region_id.table_id())
            .await
            .context(error::TableMetadataManagerSnafu)?
            .context(error::TableInfoNotFoundSnafu {
                table_id: region_id.table_id(),
            })?
            .into_inner();

        Ok(table_route)
    }

    /// Verifies the type of region migration table route.
    fn verify_table_route(
        &self,
        table_route: &TableRouteValue,
        task: &RegionMigrationProcedureTask,
    ) -> Result<()> {
        if !table_route.is_physical() {
            return error::UnexpectedSnafu {
                violated: format!(
                    "Trying to execute region migration on the logical table, task {task}"
                ),
            }
            .fail();
        }

        Ok(())
    }

    /// Extracts regions from the migration task that are already running migration procedures.
    ///
    /// Returns a tuple containing those region ids that are already running and the newly created procedure guards.
    /// The regions that are already running will be removed from the [`RegionMigrationTask`].
    fn extract_running_regions(
        &self,
        task: &mut RegionMigrationTaskBatch,
    ) -> (Vec<RegionId>, Vec<RegionMigrationProcedureGuard>) {
        let mut migrating_region_ids = Vec::new();
        let mut procedure_guards = Vec::with_capacity(task.region_ids.len());

        for migration in task.tasks() {
            let Some(guard) = self.insert_running_procedure(&migration) else {
                migrating_region_ids.push(migration.region_id);
                continue;
            };
            procedure_guards.push(guard);
        }

        let migrating_set = migrating_region_ids.iter().cloned().collect::<HashSet<_>>();
        task.region_ids.retain(|id| !migrating_set.contains(id));

        (migrating_region_ids, procedure_guards)
    }

    pub async fn submit_region_migration_task(
        &self,
        task: RegionMigrationTaskBatch,
    ) -> Result<SubmitRegionMigrationTaskResult> {
        ensure_procedure_manager_ready(&self.procedure_manager)?;
        let procedure_context = ProcedureContext {
            actor: None,
            event_context: Some(PersistentEventContext::new(
                task.trigger_reason.to_trigger_reason(),
            )),
        };
        let from_peer_id = task.from_peer.id;
        let to_peer_id = task.to_peer.id;
        let BuiltMigrationBatch {
            analysis,
            procedure,
            ..
        } = self.build_batch_procedure(procedure_context, task).await?;
        let procedure_id = match procedure {
            Some(procedure) => Some(
                self.submit_and_watch(
                    procedure,
                    from_peer_id,
                    to_peer_id,
                    analysis.pending.len(),
                    format!(
                        "regions: {:?}, from_peer: {}, to_peer: {}",
                        analysis.pending, from_peer_id, to_peer_id
                    ),
                )
                .await?,
            ),
            None => None,
        };
        let RegionMigrationAnalysis {
            migrating,
            migrated,
            leader_changed,
            peer_conflict,
            table_not_found,
            region_not_found,
            pending,
            route_from_peer: _,
        } = analysis;
        Ok(SubmitRegionMigrationTaskResult {
            migrated,
            leader_changed,
            peer_conflict,
            table_not_found,
            region_not_found,
            migrating,
            submitted: pending,
            procedure_id,
        })
    }

    /// Reserves the regions and classifies them using the current routes.
    pub(crate) async fn prepare_drain_batches(
        &self,
        mut task: RegionMigrationTaskBatch,
    ) -> Result<(PreparedMigrationBatch, PreparedMigrationBatch)> {
        let (migrating, guards) = self.extract_running_regions(&mut task);
        let (mut leaders, followers) = utils::analyze_drain_migrations(
            &task,
            &self.context_factory.table_metadata_manager,
            self.supports_follower_migration(),
        )
        .await?;
        leaders.migrating = migrating;
        let follower_ids: HashSet<_> = followers.pending.iter().copied().collect();
        let (follower_guards, leader_guards) = guards
            .into_iter()
            .partition(|guard| follower_ids.contains(&guard.region_id));
        Ok((
            PreparedMigrationBatch {
                analysis: leaders,
                guards: leader_guards,
            },
            PreparedMigrationBatch {
                analysis: followers,
                guards: follower_guards,
            },
        ))
    }

    pub(crate) async fn build_follower_batch_procedure(
        &self,
        context: ProcedureContext,
        mut task: RegionMigrationTaskBatch,
        batch: PreparedMigrationBatch,
    ) -> Result<BuiltMigrationBatch> {
        let PreparedMigrationBatch { analysis, guards } = batch;
        task.region_ids.clone_from(&analysis.pending);
        let procedure = if let Some(factory) = &self.follower_migration_factory
            && !task.region_ids.is_empty()
        {
            Some(factory.build(context, task, guards).await?)
        } else {
            None
        };
        Ok(BuiltMigrationBatch {
            source_role: RegionRole::Follower,
            analysis,
            procedure,
        })
    }

    async fn build_batch_procedure(
        &self,
        context: ProcedureContext,
        mut task: RegionMigrationTaskBatch,
    ) -> Result<BuiltMigrationBatch> {
        let (migrating, guards) = self.extract_running_regions(&mut task);
        let mut analysis =
            analyze_region_migration_task(&task, &self.context_factory.table_metadata_manager)
                .await?;
        analysis.migrating = migrating;
        self.build_leader_batch_procedure(
            context,
            task,
            PreparedMigrationBatch { analysis, guards },
        )
        .await
    }

    pub(crate) async fn build_leader_batch_procedure(
        &self,
        procedure_context: ProcedureContext,
        mut task: RegionMigrationTaskBatch,
        batch: PreparedMigrationBatch,
    ) -> Result<BuiltMigrationBatch> {
        let PreparedMigrationBatch {
            mut analysis,
            guards: procedure_guards,
        } = batch;
        if analysis.pending.is_empty() {
            return Ok(BuiltMigrationBatch {
                source_role: RegionRole::Leader,
                analysis,
                procedure: None,
            });
        }

        // Updates the region ids to the pending region ids.
        task.region_ids = std::mem::take(&mut analysis.pending);
        let table_regions = task.table_regions();
        let table_ids = table_regions.keys().cloned().collect::<Vec<_>>();
        let table_info_values = self
            .context_factory
            .table_metadata_manager
            .table_info_manager()
            .batch_get(&table_ids)
            .await
            .context(error::TableMetadataManagerSnafu)?;
        let mut catalog_and_schema = Vec::with_capacity(table_info_values.len());
        for (table_id, regions) in table_regions {
            match table_info_values.get(&table_id) {
                Some(table_info) => {
                    let TableName {
                        catalog_name,
                        schema_name,
                        ..
                    } = table_info.table_name();
                    catalog_and_schema.push((catalog_name, schema_name));
                }
                None => {
                    task.region_ids.retain(|id| id.table_id() != table_id);
                    analysis.table_not_found.extend(regions);
                }
            }
        }
        if task.region_ids.is_empty() {
            return Ok(BuiltMigrationBatch {
                source_role: RegionRole::Leader,
                analysis,
                procedure: None,
            });
        }

        if let Some(leader) = &analysis.route_from_peer {
            utils::fill_from_peer_addr(&mut task.from_peer, leader, &task.region_ids);
        }
        analysis.pending = task.region_ids.clone();
        let pending = task.region_ids.iter().copied().collect::<HashSet<_>>();
        let procedure_guards = procedure_guards
            .into_iter()
            .filter(|guard| pending.contains(&guard.region_id))
            .collect();
        let procedure = RegionMigrationProcedure::new(
            PersistentContext::new(
                catalog_and_schema,
                task.from_peer,
                task.to_peer,
                task.region_ids,
                task.timeout,
                task.trigger_reason,
            ),
            self.context_factory.clone(),
            procedure_guards,
        );
        let procedure =
            ProcedureWithId::with_random_id(Box::new(procedure)).with_context(procedure_context);
        Ok(BuiltMigrationBatch {
            source_role: RegionRole::Leader,
            analysis,
            procedure: Some(procedure),
        })
    }

    /// Builds a child migration, returning `None` for followers without a factory.
    pub async fn build_subprocedure(
        &self,
        procedure_context: ProcedureContext,
        task: RegionMigrationProcedureTask,
    ) -> Result<Option<ProcedureWithId>> {
        let Some(guard) = self.insert_running_procedure(&task) else {
            return error::MigrationRunningSnafu {
                region_id: task.region_id,
            }
            .fail();
        };

        self.verify_task(&task)?;

        let region_id = task.region_id;

        let table_route = self.retrieve_table_route(region_id).await?;
        self.verify_table_route(&table_route, &task)?;

        // Safety: checked before.
        let region_route = table_route
            .region_route(region_id)
            .context(error::UnexpectedLogicalRouteTableSnafu {
                err_msg: format!("{table_route:?} is a non-physical TableRouteValue."),
            })?
            .context(error::RegionRouteNotFoundSnafu { region_id })?;

        if region_route.is_follower(task.from_peer.id) {
            let Some(factory) = &self.follower_migration_factory else {
                return Ok(None);
            };
            ensure!(
                !region_route.contains_peer(task.to_peer.id),
                error::InvalidArgumentsSnafu {
                    err_msg: "The destination is already a leader or follower of the region",
                }
            );
            return factory
                .build(procedure_context, task.into(), vec![guard])
                .await
                .map(Some);
        }

        self.build_leader_subprocedure(procedure_context, task, &region_route, guard)
            .await
            .map(Some)
    }

    async fn build_leader_subprocedure(
        &self,
        procedure_context: ProcedureContext,
        mut task: RegionMigrationProcedureTask,
        region_route: &RegionRoute,
        guard: RegionMigrationProcedureGuard,
    ) -> Result<ProcedureWithId> {
        let region_id = task.region_id;
        match utils::classify_leader_migration(region_route, task.from_peer.id, task.to_peer.id)? {
            LeaderMigrationState::Migrated => {
                info!("Skipping region migration task: {task}");
                return error::RegionMigratedSnafu {
                    region_id,
                    target_peer_id: task.to_peer.id,
                }
                .fail();
            }
            LeaderMigrationState::LeaderChanged { leader_id } => {
                return error::LeaderPeerChangedSnafu {
                    msg: format!(
                        "Region's leader peer({}) is not the `from_peer`({}), region: {}",
                        leader_id, task.from_peer.id, region_id
                    ),
                }
                .fail();
            }
            LeaderMigrationState::PeerConflict => {
                return error::InvalidArgumentsSnafu {
                    err_msg: format!(
                        "The `to_peer`({}) is already has a region follower, region: {}",
                        task.to_peer.id, region_id
                    ),
                }
                .fail();
            }
            LeaderMigrationState::Pending { leader } => {
                utils::fill_from_peer_addr(&mut task.from_peer, leader, &[region_id]);
            }
        }
        let table_info = self.retrieve_table_info(region_id).await?;
        let TableName {
            catalog_name,
            schema_name,
            ..
        } = table_info.table_name();
        let RegionMigrationProcedureTask {
            region_id,
            from_peer,
            to_peer,
            timeout,
            trigger_reason,
        } = task.clone();
        let procedure = RegionMigrationProcedure::new(
            PersistentContext::new(
                vec![(catalog_name, schema_name)],
                from_peer,
                to_peer,
                vec![region_id],
                timeout,
                trigger_reason,
            ),
            self.context_factory.clone(),
            vec![guard],
        );
        let procedure_with_id =
            ProcedureWithId::with_random_id(Box::new(procedure)).with_context(procedure_context);
        Ok(procedure_with_id)
    }

    /// Submits a migration, returning no procedure ID for a follower without a factory.
    pub async fn submit_procedure(
        &self,
        procedure_context: ProcedureContext,
        mut task: RegionMigrationProcedureTask,
    ) -> Result<Option<ProcedureId>> {
        ensure_procedure_manager_ready(&self.procedure_manager)?;
        if let Some(event_context) = procedure_context.event_context.as_ref() {
            task.trigger_reason =
                RegionMigrationTriggerReason::from_trigger_reason(event_context.reason);
        }

        let Some(procedure_with_id) = self
            .build_subprocedure(procedure_context, task.clone())
            .await?
        else {
            return Ok(None);
        };
        let procedure_id = self
            .submit_and_watch(
                procedure_with_id,
                task.from_peer.id,
                task.to_peer.id,
                1,
                task.to_string(),
            )
            .await?;
        Ok(Some(procedure_id))
    }

    /// Submits a built migration and logs its outcome in the background.
    async fn submit_and_watch(
        &self,
        procedure: ProcedureWithId,
        from_peer_id: u64,
        to_peer_id: u64,
        num_regions: usize,
        description: String,
    ) -> Result<ProcedureId> {
        let procedure_id = procedure.id;
        info!("Starting region migration procedure {procedure_id} for {description}");
        let mut watcher = self
            .procedure_manager
            .submit(procedure)
            .await
            .context(error::SubmitProcedureSnafu)?;
        common_runtime::spawn_global(async move {
            METRIC_META_REGION_MIGRATION_DATANODES
                .with_label_values(&["src", &from_peer_id.to_string()])
                .inc_by(num_regions as u64);
            METRIC_META_REGION_MIGRATION_DATANODES
                .with_label_values(&["desc", &to_peer_id.to_string()])
                .inc_by(num_regions as u64);
            if let Err(e) = watcher::wait(&mut watcher).await {
                error!(e; "Failed to wait region migration procedure {procedure_id} for {description}");
                METRIC_META_REGION_MIGRATION_FAIL.inc();
                return;
            }
            info!(
                "Region migration procedure {procedure_id} for {description} finished successfully"
            );
        });
        Ok(procedure_id)
    }
}

#[cfg(test)]
mod test {
    use std::assert_matches;

    use common_meta::key::table_route::LogicalTableRouteValue;
    use common_meta::key::test_utils::new_test_table_info;
    use common_meta::lock_key::RegionLock;
    use common_meta::rpc::router::Region;
    use common_meta::state_store::KvStateStore;
    use common_procedure::local::{LocalManager, ManagerConfig, PauseAware};
    use common_procedure::store::ProcedureMessage;
    use common_procedure::store::state_store::StateStore;
    use common_procedure::test_util::InMemoryPoisonStore;
    use common_procedure::{LockKey, Procedure, ProcedureManager};
    use tokio::sync::Notify;

    use super::*;
    use crate::procedure::region_migration::test_util::{
        TestRegionFollowerMigrationProcedureFactory, TestingEnv, new_persistent_context,
    };
    use crate::procedure::test_util::{RecoveryGate, hold_lock};

    #[tokio::test]
    async fn test_build_mixed_role_batches() {
        let env = TestingEnv::new();
        let regions = (1..=3).map(|n| RegionId::new(1024, n)).collect::<Vec<_>>();
        env.create_physical_table_metadata(
            new_test_table_info(1024),
            regions
                .iter()
                .enumerate()
                .map(|(i, id)| RegionRoute {
                    region: Region::new_test(*id),
                    leader_peer: Some(Peer::empty(if i == 0 { 2 } else { 1 })),
                    follower_peers: if i == 0 { vec![] } else { vec![Peer::empty(2)] },
                    ..Default::default()
                })
                .collect(),
        )
        .await;
        let manager =
            RegionMigrationManager::new(env.procedure_manager().clone(), env.context_factory());
        let factory = Arc::new(TestRegionFollowerMigrationProcedureFactory::default());
        let manager = manager.with_follower_migration_factory(factory.clone());
        let task = RegionMigrationTaskBatch {
            region_ids: regions.clone(),
            from_peer: Peer::empty(2),
            to_peer: Peer::empty(3),
            timeout: Duration::from_secs(30),
            trigger_reason: RegionMigrationTriggerReason::Manual,
        };
        let (leaders, followers) = manager.prepare_drain_batches(task.clone()).await.unwrap();
        let batches = [
            manager
                .build_leader_batch_procedure(ProcedureContext::default(), task.clone(), leaders)
                .await
                .unwrap(),
            manager
                .build_follower_batch_procedure(
                    ProcedureContext::default(),
                    task.clone(),
                    followers,
                )
                .await
                .unwrap(),
        ];
        let received = factory.task.lock().unwrap().take().unwrap();
        assert_eq!(&regions[1..], received.region_ids);
        assert_eq!(task.from_peer, received.from_peer);
        assert_eq!(task.to_peer, received.to_peer);
        assert_eq!(task.timeout, received.timeout);
        assert_eq!(2, batches.len());
        assert_eq!(&regions[..1], batches[0].analysis.pending);
        assert_eq!(&regions[1..], batches[1].analysis.pending);
        assert_eq!(
            "test-follower-migration",
            batches[1].procedure.as_ref().unwrap().procedure.type_name()
        );
        for id in &regions {
            assert!(manager.tracker.contains(*id));
        }
        let (leaders, followers) = manager.prepare_drain_batches(task).await.unwrap();
        assert_eq!(regions, leaders.analysis.migrating);
        assert!(leaders.analysis.pending.is_empty());
        assert!(followers.analysis.pending.is_empty());
        drop(batches);
        for id in regions {
            assert!(!manager.tracker.contains(id));
        }
    }

    #[test]
    fn test_batch_guard_failure_releases_partial_registration() {
        let tracker = RegionMigrationProcedureTracker::default();
        let task = RegionMigrationTaskBatch {
            region_ids: vec![RegionId::new(1024, 1), RegionId::new(1024, 2)],
            from_peer: Peer::empty(1),
            to_peer: Peer::empty(2),
            timeout: Duration::from_secs(30),
            trigger_reason: RegionMigrationTriggerReason::Manual,
        };
        let running = task.tasks().nth(1).unwrap();
        let guard = tracker.insert_running_procedure(&running).unwrap();
        assert!(tracker.insert_running_batch(&task).is_err());
        assert!(!tracker.contains(task.region_ids[0]));
        assert!(tracker.contains(task.region_ids[1]));
        drop(guard);
        let guards = tracker.insert_running_batch(&task).unwrap();
        assert_eq!(2, guards.len());
        drop(guards);
        assert!(!tracker.contains(task.region_ids[0]));
        assert!(!tracker.contains(task.region_ids[1]));
    }

    #[tokio::test]
    async fn test_follower_migration_plugin_dispatch() {
        for installed in [false, true] {
            let env = TestingEnv::new();
            let region_id = RegionId::new(1024, 1);
            env.create_physical_table_metadata(
                new_test_table_info(1024),
                vec![RegionRoute {
                    region: Region::new_test(region_id),
                    leader_peer: Some(Peer::empty(1)),
                    follower_peers: vec![Peer::empty(2)],
                    ..Default::default()
                }],
            )
            .await;
            let mut manager =
                RegionMigrationManager::new(env.procedure_manager().clone(), env.context_factory());
            if installed {
                let factory = Arc::new(TestRegionFollowerMigrationProcedureFactory::default());
                manager = manager.with_follower_migration_factory(factory);
            }
            let task = RegionMigrationProcedureTask::new(
                region_id,
                Peer::empty(2),
                Peer::empty(3),
                Duration::from_secs(30),
                RegionMigrationTriggerReason::Manual,
            );
            let context = ProcedureContext {
                actor: Some("test-user".into()),
                event_context: Some(PersistentEventContext::new(
                    task.trigger_reason.to_trigger_reason(),
                )),
            };
            let procedure = manager
                .build_subprocedure(context.clone(), task.clone())
                .await
                .unwrap();
            assert_eq!(installed, procedure.is_some());
            assert_eq!(installed, manager.tracker.contains(region_id));
            if let Some(procedure) = &procedure {
                assert_eq!(context, procedure.context);
                assert_eq!("test-follower-migration", procedure.procedure.type_name());
                assert_matches!(
                    manager
                        .build_subprocedure(ProcedureContext::default(), task)
                        .await,
                    Err(error::Error::MigrationRunning { .. })
                );
            }
            drop(procedure);
            assert!(!manager.tracker.contains(region_id));
        }
    }

    #[tokio::test]
    async fn test_submit_follower_migration() {
        for installed in [false, true] {
            let env = TestingEnv::new();
            let region_id = RegionId::new(1024, 1);
            env.create_physical_table_metadata(
                new_test_table_info(1024),
                vec![RegionRoute {
                    region: Region::new_test(region_id),
                    leader_peer: Some(Peer::empty(1)),
                    follower_peers: vec![Peer::empty(2)],
                    ..Default::default()
                }],
            )
            .await;
            let mut manager =
                RegionMigrationManager::new(env.procedure_manager().clone(), env.context_factory());
            if installed {
                let factory = Arc::new(TestRegionFollowerMigrationProcedureFactory::default());
                manager = manager.with_follower_migration_factory(factory);
            }
            let task = RegionMigrationProcedureTask::new(
                region_id,
                Peer::empty(2),
                Peer::empty(3),
                Duration::from_secs(30),
                RegionMigrationTriggerReason::Manual,
            );
            assert_matches!(
                manager
                    .submit_procedure(ProcedureContext::default(), task.clone())
                    .await,
                Err(error::Error::RetryLater { .. })
            );
            assert!(!manager.tracker().contains(region_id));
            env.procedure_manager().start().await.unwrap();
            let id = manager
                .submit_procedure(ProcedureContext::default(), task)
                .await
                .unwrap();
            assert_eq!(installed, id.is_some());
            if let Some(id) = id {
                tokio::time::timeout(Duration::from_secs(5), async {
                    loop {
                        let state = env
                            .procedure_manager()
                            .procedure_state(id)
                            .await
                            .unwrap()
                            .unwrap();
                        if state.is_done() {
                            break;
                        }
                        assert!(!state.is_failed());
                        tokio::task::yield_now().await;
                    }
                })
                .await
                .unwrap();
            }
            env.procedure_manager().stop().await.unwrap();
            assert!(!manager.tracker().contains(region_id));
        }
    }

    #[tokio::test]
    async fn test_follower_migration_rejects_existing_region_peer() {
        let env = TestingEnv::new();
        let manager =
            RegionMigrationManager::new(env.procedure_manager().clone(), env.context_factory());
        let factory = Arc::new(TestRegionFollowerMigrationProcedureFactory::default());
        let manager = manager.with_follower_migration_factory(factory);
        let region_id = RegionId::new(1024, 1);
        env.create_physical_table_metadata(
            new_test_table_info(1024),
            vec![RegionRoute {
                region: Region::new_test(region_id),
                leader_peer: Some(Peer::empty(1)),
                follower_peers: vec![Peer::empty(2), Peer::empty(3)],
                ..Default::default()
            }],
        )
        .await;
        for to in [1, 2, 3] {
            let task = RegionMigrationProcedureTask::new(
                region_id,
                Peer::empty(2),
                Peer::empty(to),
                Duration::from_secs(30),
                RegionMigrationTriggerReason::Manual,
            );
            assert_matches!(
                manager
                    .build_subprocedure(ProcedureContext::default(), task)
                    .await,
                Err(error::Error::InvalidArguments { .. })
            );
            assert!(!manager.tracker.contains(region_id));
        }
    }

    #[derive(Default)]
    struct SubmissionGate {
        entered: Notify,
        release: Notify,
    }

    #[async_trait::async_trait]
    impl PauseAware for SubmissionGate {
        async fn is_paused(&self) -> std::result::Result<bool, common_error::ext::BoxedError> {
            self.entered.notify_one();
            self.release.notified().await;
            Ok(false)
        }
    }

    async fn check_submission_registration(batch: bool) {
        let env = TestingEnv::new();
        let gate = Arc::new(SubmissionGate::default());
        let procedure_manager = Arc::new(LocalManager::new(
            ManagerConfig::default(),
            Arc::new(KvStateStore::new(env.kv_backend())),
            Arc::new(InMemoryPoisonStore::default()),
            Some(gate.clone()),
            None,
        ));
        let manager = RegionMigrationManager::new(procedure_manager.clone(), env.context_factory());
        let region_ids = if batch {
            vec![RegionId::new(1024, 1), RegionId::new(1024, 2)]
        } else {
            vec![RegionId::new(1024, 1)]
        };
        let region_routes = region_ids
            .iter()
            .map(|region_id| RegionRoute {
                region: Region::new_test(*region_id),
                leader_peer: Some(Peer::empty(1)),
                ..Default::default()
            })
            .collect();
        env.create_physical_table_metadata(new_test_table_info(1024), region_routes)
            .await;

        // A manager stopped during submission must reject it and release all migration guards.
        // Restarting it then allows the same regions to be submitted successfully.
        procedure_manager.start().await.unwrap();
        for stopped in [true, false] {
            let submission = async {
                if batch {
                    let result = manager
                        .submit_region_migration_task(RegionMigrationTaskBatch {
                            region_ids: region_ids.clone(),
                            from_peer: Peer::empty(1),
                            to_peer: Peer::empty(2),
                            timeout: Duration::from_secs(10),
                            trigger_reason: RegionMigrationTriggerReason::Manual,
                        })
                        .await?;
                    assert_eq!(result.submitted, region_ids);
                    Ok(result.procedure_id)
                } else {
                    manager
                        .submit_procedure(
                            ProcedureContext::default(),
                            RegionMigrationProcedureTask::new(
                                region_ids[0],
                                Peer::empty(1),
                                Peer::empty(2),
                                Duration::from_secs(10),
                                RegionMigrationTriggerReason::Manual,
                            ),
                        )
                        .await
                }
            };
            tokio::pin!(submission);
            tokio::select! {
                biased;
                result = &mut submission => panic!("Submission returned before registration: {result:?}"),
                _ = gate.entered.notified() => {}
            }
            assert!(futures::poll!(&mut submission).is_pending());
            assert!(
                procedure_manager
                    .list_procedures()
                    .await
                    .unwrap()
                    .is_empty()
            );
            for region_id in &region_ids {
                assert!(manager.tracker.contains(*region_id));
            }
            if stopped {
                procedure_manager.stop().await.unwrap();
            }

            gate.release.notify_one();
            let result = tokio::time::timeout(Duration::from_secs(5), &mut submission)
                .await
                .expect("Submission should return after registration");
            if stopped {
                assert_matches!(
                    result.unwrap_err(),
                    error::Error::SubmitProcedure {
                        source: common_procedure::Error::ManagerNotStart { .. },
                        ..
                    }
                );
                for region_id in &region_ids {
                    assert!(!manager.tracker.contains(*region_id));
                }
                procedure_manager.start().await.unwrap();
            } else {
                let procedure_id = result.unwrap().unwrap();
                assert!(
                    procedure_manager
                        .procedure_state(procedure_id)
                        .await
                        .unwrap()
                        .is_some()
                );
            }
        }
        procedure_manager.stop().await.unwrap();
    }

    #[tokio::test]
    async fn test_submission_rejected_until_recovery() {
        let env = TestingEnv::new();
        let region_id = RegionId::new(1024, 1);
        let recovered = RegionMigrationProcedure::new(
            new_persistent_context(1, 2, region_id),
            env.context_factory(),
            vec![],
        );
        let message = ProcedureMessage {
            type_name: RegionMigrationProcedure::TYPE_NAME.to_string(),
            data: recovered.dump().unwrap(),
            parent_id: None,
            subprocedure_recovery: Default::default(),
            step: 0,
            error: None,
            context: Default::default(),
        };
        let gate = Arc::new(RecoveryGate::new(env.kv_backend()));
        gate.put(
            &format!("procedure/{}/0000000000.step", ProcedureId::random()),
            serde_json::to_vec(&message).unwrap(),
        )
        .await
        .unwrap();
        let procedure_manager: ProcedureManagerRef = Arc::new(LocalManager::new(
            ManagerConfig::default(),
            gate.clone(),
            Arc::new(InMemoryPoisonStore::default()),
            None,
            None,
        ));
        let manager = RegionMigrationManager::new(procedure_manager.clone(), env.context_factory());
        manager.try_start().unwrap();
        let start = tokio::spawn({
            let procedure_manager = procedure_manager.clone();
            async move { procedure_manager.start().await }
        });
        tokio::time::timeout(Duration::from_secs(5), gate.entered.notified())
            .await
            .unwrap();
        assert!(!procedure_manager.is_ready());

        // Recovered procedures reclaim their regions in the tracker, so no new
        // submission may take a region before recovery completes. `RetryLater` for
        // an occupied region shows readiness is checked before the tracker, and for
        // equal peers that it is checked before validation.
        let task = RegionMigrationProcedureTask::new(
            region_id,
            Peer::empty(1),
            Peer::empty(2),
            Duration::from_secs(10),
            RegionMigrationTriggerReason::Manual,
        );
        let mut invalid = task.clone();
        invalid.to_peer = invalid.from_peer.clone();
        tokio::time::timeout(Duration::from_secs(5), async {
            let occupied = manager.tracker.insert_running_procedure(&task).unwrap();
            assert_matches!(
                manager
                    .submit_procedure(ProcedureContext::default(), task.clone())
                    .await,
                Err(error::Error::RetryLater { .. })
            );
            drop(occupied);
            assert_matches!(
                manager
                    .submit_procedure(ProcedureContext::default(), invalid.clone())
                    .await,
                Err(error::Error::RetryLater { .. })
            );
            assert_matches!(
                manager.submit_region_migration_task(invalid.into()).await,
                Err(error::Error::RetryLater { .. })
            );
        })
        .await
        .expect("submissions during recovery should be rejected without waiting");
        assert!(!manager.tracker.contains(region_id));

        // Hold execution so the recovered procedure keeps the guard its loader reclaimed.
        let release = hold_lock(
            &procedure_manager,
            LockKey::new([RegionLock::Write(region_id).into()]),
        )
        .await;
        gate.release.notify_one();
        tokio::time::timeout(Duration::from_secs(5), start)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert!(manager.tracker.contains(region_id));
        assert_matches!(
            manager
                .submit_procedure(ProcedureContext::default(), task)
                .await,
            Err(error::Error::MigrationRunning { .. })
        );
        release.notify_one();
        procedure_manager.stop().await.unwrap();
    }

    #[tokio::test]
    async fn test_build_batch_procedure_retains_only_pending_guards() {
        let env = TestingEnv::new();
        let manager =
            RegionMigrationManager::new(env.procedure_manager().clone(), env.context_factory());
        let pending = RegionId::new(1024, 1);
        let migrated = RegionId::new(1024, 2);
        let migrating = RegionId::new(2048, 1);
        let running_guard = manager
            .insert_running_procedure(&RegionMigrationProcedureTask::new(
                migrating,
                Peer::empty(1),
                Peer::empty(2),
                Duration::from_secs(10),
                RegionMigrationTriggerReason::Manual,
            ))
            .unwrap();
        env.create_physical_table_metadata(
            new_test_table_info(1024),
            vec![
                RegionRoute {
                    region: Region::new_test(pending),
                    leader_peer: Some(Peer::empty(1)),
                    ..Default::default()
                },
                RegionRoute {
                    region: Region::new_test(migrated),
                    leader_peer: Some(Peer::empty(2)),
                    ..Default::default()
                },
            ],
        )
        .await;
        let batch = manager
            .build_batch_procedure(
                ProcedureContext::default(),
                RegionMigrationTaskBatch {
                    region_ids: vec![pending, migrated, migrating],
                    from_peer: Peer::empty(1),
                    to_peer: Peer::empty(2),
                    timeout: Duration::from_secs(10),
                    trigger_reason: RegionMigrationTriggerReason::Manual,
                },
            )
            .await
            .unwrap();
        assert_eq!(
            RegionMigrationAnalysis {
                pending: vec![pending],
                migrated: vec![migrated],
                migrating: vec![migrating],
                route_from_peer: Some(Peer::empty(1)),
                ..Default::default()
            },
            batch.analysis
        );
        let child = batch.procedure.unwrap();
        assert!(manager.tracker.contains(pending));
        assert!(!manager.tracker.contains(migrated));
        assert!(
            env.procedure_manager()
                .list_procedures()
                .await
                .unwrap()
                .is_empty()
        );
        drop(child);
        assert!(!manager.tracker.contains(pending));
        assert!(manager.tracker.contains(migrating));

        let batch = manager
            .build_batch_procedure(
                ProcedureContext::default(),
                RegionMigrationTaskBatch {
                    region_ids: vec![migrating],
                    from_peer: Peer::empty(1),
                    to_peer: Peer::empty(2),
                    timeout: Duration::from_secs(10),
                    trigger_reason: RegionMigrationTriggerReason::Manual,
                },
            )
            .await
            .unwrap();
        assert_eq!(
            RegionMigrationAnalysis {
                migrating: vec![migrating],
                ..Default::default()
            },
            batch.analysis
        );
        assert!(batch.procedure.is_none());
        assert!(manager.tracker.contains(migrating));
        drop(running_guard);
        assert!(!manager.tracker.contains(migrating));
    }

    #[tokio::test]
    async fn test_empty_from_peer_addr_filled_from_route() {
        // A failover source missing from the lease table arrives as `Peer::empty`.
        for batch in [false, true] {
            let env = TestingEnv::new();
            let manager =
                RegionMigrationManager::new(env.procedure_manager().clone(), env.context_factory());
            let region_id = RegionId::new(1024, 1);
            env.create_physical_table_metadata(
                new_test_table_info(1024),
                vec![RegionRoute {
                    region: Region::new_test(region_id),
                    leader_peer: Some(Peer::new(1, "127.0.0.1:4001")),
                    ..Default::default()
                }],
            )
            .await;
            let task = RegionMigrationProcedureTask::new(
                region_id,
                Peer::empty(1),
                Peer::empty(2),
                Duration::from_secs(10),
                RegionMigrationTriggerReason::Failover,
            );
            let procedure = if batch {
                manager
                    .build_batch_procedure(ProcedureContext::default(), task.into())
                    .await
                    .unwrap()
                    .procedure
            } else {
                manager
                    .build_subprocedure(ProcedureContext::default(), task)
                    .await
                    .unwrap()
            }
            .unwrap();
            // The event's `region_migration_src_peer_addr` is read from this context.
            let data: serde_json::Value =
                serde_json::from_str(&procedure.procedure.dump().unwrap()).unwrap();
            assert_eq!(
                "127.0.0.1:4001", data["persistent_ctx"]["from_peer"]["addr"],
                "batch: {batch}"
            );
        }
    }

    #[tokio::test]
    async fn test_submit_procedure_registration() {
        check_submission_registration(false).await;
    }

    #[tokio::test]
    async fn test_submit_region_migration_task_registration() {
        check_submission_registration(true).await;
    }

    #[tokio::test]
    async fn test_insert_running_procedure() {
        let env = TestingEnv::new();
        env.procedure_manager().start().await.unwrap();
        let context_factory = env.context_factory();
        let manager = RegionMigrationManager::new(env.procedure_manager().clone(), context_factory);
        let region_id = RegionId::new(1024, 1);
        let task = RegionMigrationProcedureTask {
            region_id,
            from_peer: Peer::empty(2),
            to_peer: Peer::empty(1),
            timeout: Duration::from_millis(1000),
            trigger_reason: RegionMigrationTriggerReason::Manual,
        };
        // Inserts one
        manager
            .tracker
            .running_procedures
            .write()
            .unwrap()
            .insert(region_id, task.clone());

        let err = manager
            .submit_procedure(
                ProcedureContext::from_event_context(PersistentEventContext::new(
                    task.trigger_reason.to_trigger_reason(),
                )),
                task,
            )
            .await
            .unwrap_err();
        assert_matches!(err, error::Error::MigrationRunning { .. });
    }

    #[tokio::test]
    async fn test_submit_procedure_invalid_task() {
        let env = TestingEnv::new();
        env.procedure_manager().start().await.unwrap();
        let context_factory = env.context_factory();
        let manager = RegionMigrationManager::new(env.procedure_manager().clone(), context_factory);
        let region_id = RegionId::new(1024, 1);
        let task = RegionMigrationProcedureTask {
            region_id,
            from_peer: Peer::empty(1),
            to_peer: Peer::empty(1),
            timeout: Duration::from_millis(1000),
            trigger_reason: RegionMigrationTriggerReason::Manual,
        };

        let err = manager
            .submit_procedure(
                ProcedureContext::from_event_context(PersistentEventContext::new(
                    task.trigger_reason.to_trigger_reason(),
                )),
                task,
            )
            .await
            .unwrap_err();
        assert_matches!(err, error::Error::InvalidArguments { .. });
    }

    #[tokio::test]
    async fn test_submit_procedure_table_not_found() {
        let env = TestingEnv::new();
        env.procedure_manager().start().await.unwrap();
        let context_factory = env.context_factory();
        let manager = RegionMigrationManager::new(env.procedure_manager().clone(), context_factory);
        let region_id = RegionId::new(1024, 1);
        let task = RegionMigrationProcedureTask {
            region_id,
            from_peer: Peer::empty(1),
            to_peer: Peer::empty(2),
            timeout: Duration::from_millis(1000),
            trigger_reason: RegionMigrationTriggerReason::Manual,
        };

        let err = manager
            .submit_procedure(
                ProcedureContext::from_event_context(PersistentEventContext::new(
                    task.trigger_reason.to_trigger_reason(),
                )),
                task,
            )
            .await
            .unwrap_err();
        assert_matches!(err, error::Error::TableRouteNotFound { .. });
    }

    #[tokio::test]
    async fn test_submit_procedure_region_route_not_found() {
        let env = TestingEnv::new();
        env.procedure_manager().start().await.unwrap();
        let context_factory = env.context_factory();
        let manager = RegionMigrationManager::new(env.procedure_manager().clone(), context_factory);
        let region_id = RegionId::new(1024, 1);
        let task = RegionMigrationProcedureTask {
            region_id,
            from_peer: Peer::empty(1),
            to_peer: Peer::empty(2),
            timeout: Duration::from_millis(1000),
            trigger_reason: RegionMigrationTriggerReason::Manual,
        };

        let table_info = new_test_table_info(1024);
        let region_routes = vec![RegionRoute {
            region: Region::new_test(RegionId::new(1024, 2)),
            leader_peer: Some(Peer::empty(3)),
            ..Default::default()
        }];

        env.create_physical_table_metadata(table_info, region_routes)
            .await;

        let err = manager
            .submit_procedure(
                ProcedureContext::from_event_context(PersistentEventContext::new(
                    task.trigger_reason.to_trigger_reason(),
                )),
                task,
            )
            .await
            .unwrap_err();
        assert_matches!(err, error::Error::RegionRouteNotFound { .. });
    }

    #[tokio::test]
    async fn test_submit_procedure_incorrect_from_peer() {
        let env = TestingEnv::new();
        env.procedure_manager().start().await.unwrap();
        let context_factory = env.context_factory();
        let manager = RegionMigrationManager::new(env.procedure_manager().clone(), context_factory);
        let region_id = RegionId::new(1024, 1);
        let task = RegionMigrationProcedureTask {
            region_id,
            from_peer: Peer::empty(1),
            to_peer: Peer::empty(2),
            timeout: Duration::from_millis(1000),
            trigger_reason: RegionMigrationTriggerReason::Manual,
        };

        let table_info = new_test_table_info(1024);
        let region_routes = vec![RegionRoute {
            region: Region::new_test(RegionId::new(1024, 1)),
            leader_peer: Some(Peer::empty(3)),
            ..Default::default()
        }];

        env.create_physical_table_metadata(table_info, region_routes)
            .await;

        let err = manager
            .submit_procedure(
                ProcedureContext::from_event_context(PersistentEventContext::new(
                    task.trigger_reason.to_trigger_reason(),
                )),
                task,
            )
            .await
            .unwrap_err();
        assert_matches!(err, error::Error::LeaderPeerChanged { .. });
        assert_eq!(
            err.to_string(),
            "Region's leader peer changed: Region's leader peer(3) is not the `from_peer`(1), region: 4398046511105(1024, 1)"
        );
    }

    #[tokio::test]
    async fn test_submit_procedure_region_follower_on_to_peer() {
        let env = TestingEnv::new();
        env.procedure_manager().start().await.unwrap();
        let context_factory = env.context_factory();
        let manager = RegionMigrationManager::new(env.procedure_manager().clone(), context_factory);
        let region_id = RegionId::new(1024, 1);
        let task = RegionMigrationProcedureTask {
            region_id,
            from_peer: Peer::empty(3),
            to_peer: Peer::empty(2),
            timeout: Duration::from_millis(1000),
            trigger_reason: RegionMigrationTriggerReason::Manual,
        };

        let table_info = new_test_table_info(1024);
        let region_routes = vec![RegionRoute {
            region: Region::new_test(region_id),
            leader_peer: Some(Peer::empty(3)),
            // The follower is the `to_peer` even though its address differs.
            follower_peers: vec![Peer::new(2, "127.0.0.1:4002")],
            ..Default::default()
        }];

        env.create_physical_table_metadata(table_info, region_routes)
            .await;

        let err = manager
            .submit_procedure(
                ProcedureContext::from_event_context(PersistentEventContext::new(
                    task.trigger_reason.to_trigger_reason(),
                )),
                task,
            )
            .await
            .unwrap_err();
        assert_matches!(err, error::Error::InvalidArguments { .. });
        assert_eq!(
            err.to_string(),
            "Invalid arguments: The `to_peer`(2) is already has a region follower, region: 4398046511105(1024, 1)"
        );
    }

    #[tokio::test]
    async fn test_submit_procedure_has_migrated() {
        common_telemetry::init_default_ut_logging();
        let env = TestingEnv::new();
        env.procedure_manager().start().await.unwrap();
        let context_factory = env.context_factory();
        let manager = RegionMigrationManager::new(env.procedure_manager().clone(), context_factory);
        let region_id = RegionId::new(1024, 1);
        let task = RegionMigrationProcedureTask {
            region_id,
            from_peer: Peer::empty(1),
            to_peer: Peer::empty(2),
            timeout: Duration::from_millis(1000),
            trigger_reason: RegionMigrationTriggerReason::Manual,
        };

        let table_info = new_test_table_info(1024);
        let region_routes = vec![RegionRoute {
            region: Region::new_test(RegionId::new(1024, 1)),
            leader_peer: Some(Peer::empty(2)),
            ..Default::default()
        }];

        env.create_physical_table_metadata(table_info, region_routes)
            .await;

        let err = manager
            .submit_procedure(
                ProcedureContext::from_event_context(PersistentEventContext::new(
                    task.trigger_reason.to_trigger_reason(),
                )),
                task,
            )
            .await
            .unwrap_err();
        assert_matches!(err, error::Error::RegionMigrated { .. });
    }

    #[tokio::test]
    async fn test_verify_table_route_error() {
        let env = TestingEnv::new();
        let context_factory = env.context_factory();
        let manager = RegionMigrationManager::new(env.procedure_manager().clone(), context_factory);
        let region_id = RegionId::new(1024, 1);
        let task = RegionMigrationProcedureTask {
            region_id,
            from_peer: Peer::empty(1),
            to_peer: Peer::empty(2),
            timeout: Duration::from_millis(1000),
            trigger_reason: RegionMigrationTriggerReason::Manual,
        };

        let err = manager
            .verify_table_route(
                &TableRouteValue::Logical(LogicalTableRouteValue::new(0)),
                &task,
            )
            .unwrap_err();

        assert_matches!(err, error::Error::Unexpected { .. });
    }

    #[tokio::test]
    async fn test_submit_procedure_with_multiple_regions_invalid_task() {
        let env = TestingEnv::new();
        env.procedure_manager().start().await.unwrap();
        let context_factory = env.context_factory();
        let manager = RegionMigrationManager::new(env.procedure_manager().clone(), context_factory);
        let task = RegionMigrationTaskBatch {
            region_ids: vec![RegionId::new(1024, 1)],
            from_peer: Peer::empty(1),
            to_peer: Peer::empty(1),
            timeout: Duration::from_millis(1000),
            trigger_reason: RegionMigrationTriggerReason::Manual,
        };

        let err = manager
            .submit_region_migration_task(task)
            .await
            .unwrap_err();
        assert_matches!(err, error::Error::InvalidArguments { .. });
    }

    #[tokio::test]
    async fn test_submit_procedure_with_multiple_regions_no_region_to_migrate() {
        common_telemetry::init_default_ut_logging();
        let env = TestingEnv::new();
        env.procedure_manager().start().await.unwrap();
        let context_factory = env.context_factory();
        let manager = RegionMigrationManager::new(env.procedure_manager().clone(), context_factory);
        let region_id = RegionId::new(1024, 1);
        let task = RegionMigrationTaskBatch {
            region_ids: vec![region_id],
            from_peer: Peer::empty(1),
            to_peer: Peer::empty(2),
            timeout: Duration::from_millis(1000),
            trigger_reason: RegionMigrationTriggerReason::Manual,
        };
        let table_info = new_test_table_info(1024);
        let region_routes = vec![RegionRoute {
            region: Region::new_test(region_id),
            leader_peer: Some(Peer::empty(2)),
            ..Default::default()
        }];
        env.create_physical_table_metadata(table_info, region_routes)
            .await;
        let result = manager.submit_region_migration_task(task).await.unwrap();

        assert_eq!(
            result,
            SubmitRegionMigrationTaskResult {
                migrated: vec![region_id],
                ..Default::default()
            }
        );
    }

    #[tokio::test]
    async fn test_submit_procedure_with_multiple_regions_leader_peer_changed() {
        let env = TestingEnv::new();
        env.procedure_manager().start().await.unwrap();
        let context_factory = env.context_factory();
        let manager = RegionMigrationManager::new(env.procedure_manager().clone(), context_factory);
        let region_id = RegionId::new(1024, 1);
        let task = RegionMigrationTaskBatch {
            region_ids: vec![region_id],
            from_peer: Peer::empty(1),
            to_peer: Peer::empty(2),
            timeout: Duration::from_millis(1000),
            trigger_reason: RegionMigrationTriggerReason::Manual,
        };

        let table_info = new_test_table_info(1024);
        let region_routes = vec![RegionRoute {
            region: Region::new_test(RegionId::new(1024, 1)),
            leader_peer: Some(Peer::empty(3)),
            ..Default::default()
        }];

        env.create_physical_table_metadata(table_info, region_routes)
            .await;
        let result = manager.submit_region_migration_task(task).await.unwrap();
        assert_eq!(
            result,
            SubmitRegionMigrationTaskResult {
                leader_changed: vec![region_id],
                ..Default::default()
            }
        );
    }

    #[tokio::test]
    async fn test_submit_procedure_with_multiple_regions_peer_conflict() {
        let env = TestingEnv::new();
        env.procedure_manager().start().await.unwrap();
        let context_factory = env.context_factory();
        let manager = RegionMigrationManager::new(env.procedure_manager().clone(), context_factory);
        let region_id = RegionId::new(1024, 1);
        let task = RegionMigrationTaskBatch {
            region_ids: vec![region_id],
            from_peer: Peer::empty(3),
            to_peer: Peer::empty(2),
            timeout: Duration::from_millis(1000),
            trigger_reason: RegionMigrationTriggerReason::Manual,
        };

        let table_info = new_test_table_info(1024);
        let region_routes = vec![RegionRoute {
            region: Region::new_test(region_id),
            leader_peer: Some(Peer::empty(3)),
            follower_peers: vec![Peer::empty(2)],
            ..Default::default()
        }];

        env.create_physical_table_metadata(table_info, region_routes)
            .await;
        let result = manager.submit_region_migration_task(task).await.unwrap();
        assert_eq!(
            result,
            SubmitRegionMigrationTaskResult {
                peer_conflict: vec![region_id],
                ..Default::default()
            }
        );
    }

    #[tokio::test]
    async fn test_running_regions() {
        let env = TestingEnv::new();
        env.procedure_manager().start().await.unwrap();
        let context_factory = env.context_factory();
        let manager = RegionMigrationManager::new(env.procedure_manager().clone(), context_factory);
        let region_id = RegionId::new(1024, 1);
        let task = RegionMigrationTaskBatch {
            region_ids: vec![region_id, RegionId::new(1024, 2)],
            from_peer: Peer::empty(1),
            to_peer: Peer::empty(2),
            timeout: Duration::from_millis(1000),
            trigger_reason: RegionMigrationTriggerReason::Manual,
        };
        // Inserts one
        manager.tracker.running_procedures.write().unwrap().insert(
            region_id,
            RegionMigrationProcedureTask::new(
                region_id,
                task.from_peer.clone(),
                task.to_peer.clone(),
                task.timeout,
                task.trigger_reason,
            ),
        );
        let table_info = new_test_table_info(1024);
        let region_routes = vec![RegionRoute {
            region: Region::new_test(RegionId::new(1024, 2)),
            leader_peer: Some(Peer::empty(1)),
            ..Default::default()
        }];
        env.create_physical_table_metadata(table_info, region_routes)
            .await;
        let result = manager.submit_region_migration_task(task).await.unwrap();
        assert_eq!(result.migrating, vec![region_id]);
        assert_eq!(result.submitted, vec![RegionId::new(1024, 2)]);
        assert!(result.procedure_id.is_some());
        env.procedure_manager().stop().await.unwrap();
    }

    #[test]
    fn test_dropped_procedure_releases_candidate_registration_before_tracker() {
        let env = TestingEnv::new();
        let keeper = env.opening_region_keeper().clone();
        let tracker = RegionMigrationProcedureTracker::default();
        let region_id = RegionId::new(1024, 1);
        let task = RegionMigrationProcedureTask::new(
            region_id,
            Peer::empty(1),
            Peer::empty(2),
            Duration::from_secs(1),
            RegionMigrationTriggerReason::Manual,
        );
        let tracker_guard = tracker.insert_running_procedure(&task).unwrap();
        let mut procedure = RegionMigrationProcedure::new(
            new_persistent_context(1, 2, region_id),
            env.context_factory(),
            vec![tracker_guard],
        );
        procedure
            .context
            .volatile_ctx
            .opening_region_guards
            .push(keeper.register_candidate_region(2, region_id).unwrap());

        // While this read lock is held, the tracker entry cannot be removed, so the registration
        // has to go first.
        let running_procedures = tracker.running_procedures.read().unwrap();
        let dropper = std::thread::spawn(move || drop(procedure));
        let deadline = std::time::Instant::now() + Duration::from_secs(10);
        while !keeper.is_empty() {
            assert!(
                std::time::Instant::now() < deadline,
                "the candidate registration outlives the tracker entry"
            );
            std::thread::sleep(Duration::from_millis(1));
        }
        assert!(running_procedures.contains_key(&region_id));
        drop(running_procedures);
        dropper.join().unwrap();
        assert!(tracker.running_procedures.read().unwrap().is_empty());
    }
}
