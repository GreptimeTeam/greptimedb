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

//! Deletes what dropped tables leave. `DROP TABLE` and `DROP DATABASE` can't tell whether the
//! datanodes deleted every file and WAL entry of a table. So they record a mito or metric physical
//! table that they drop for good before they change its metadata, and the record is deleted once
//! everything else is, or if the table still exists or can be restored. Entries in a Kafka topic are
//! left to the pruning of the topic, which skips a topic that no region uses, and to the retention of
//! Kafka, as after every drop.

use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use async_trait::async_trait;
use common_runtime::JoinHandle;
use common_telemetry::{error, info};
use common_time::util::current_time_millis;
use store_api::storage::TableId;
use tokio::time::{Instant, MissedTickBehavior};

use crate::ddl_manager::DdlManagerRef;
use crate::error::Result;
use crate::key::runtime_switch::RuntimeSwitchManagerRef;
use crate::leadership_notifier::LeadershipChangeListener;

/// The time between two rounds, and the least time between a drop and its cleanup. Queries may still
/// read the files of a table that was just dropped, and the cleanup deletes them at once.
const GC_INTERVAL: Duration = Duration::from_secs(10 * 60);

pub type DroppedTableGcRef = Arc<DroppedTableGc>;

/// Cleans up dropped tables periodically while started. No option turns it off, because
/// everything that dropped tables leave would pile up.
pub struct DroppedTableGc {
    ddl_manager: DdlManagerRef,
    runtime_switch_manager: RuntimeSwitchManagerRef,
    task: Mutex<Option<JoinHandle<()>>>,
}

impl DroppedTableGc {
    pub fn new(
        ddl_manager: DdlManagerRef,
        runtime_switch_manager: RuntimeSwitchManagerRef,
    ) -> Self {
        Self {
            ddl_manager,
            runtime_switch_manager,
            task: Mutex::new(None),
        }
    }

    /// Starts the rounds. The cleanups fail while the procedure manager isn't running.
    pub fn start(&self) {
        let task = common_runtime::spawn_global(run_rounds(
            self.ddl_manager.clone(),
            self.runtime_switch_manager.clone(),
        ));
        self.replace_task(Some(task));
    }

    /// Stops the rounds. Cleanups that are already submitted go on.
    pub fn stop(&self) {
        self.replace_task(None);
    }

    fn replace_task(&self, task: Option<JoinHandle<()>>) {
        let mut current = self.task.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(previous) = std::mem::replace(&mut *current, task) {
            previous.abort();
        }
    }

    #[cfg(any(test, feature = "testing"))]
    pub fn is_started(&self) -> bool {
        self.task.lock().unwrap().is_some()
    }
}

impl Drop for DroppedTableGc {
    fn drop(&mut self) {
        self.stop();
    }
}

#[async_trait]
impl LeadershipChangeListener for DroppedTableGc {
    fn name(&self) -> &str {
        "DroppedTableGc"
    }

    async fn on_leader_start(&self) -> Result<()> {
        self.start();
        Ok(())
    }

    async fn on_leader_stop(&self) -> Result<()> {
        self.stop();
        Ok(())
    }
}

async fn run_rounds(ddl_manager: DdlManagerRef, runtime_switch_manager: RuntimeSwitchManagerRef) {
    // A drop that is recovered now may be older than the interval, but its regions were open until
    // now.
    let mut interval = tokio::time::interval_at(Instant::now() + GC_INTERVAL, GC_INTERVAL);
    interval.set_missed_tick_behavior(MissedTickBehavior::Delay);
    loop {
        interval.tick().await;
        let dropped_before = current_time_millis() - GC_INTERVAL.as_millis() as i64;
        if let Err(err) =
            clean_up_dropped_tables(&ddl_manager, &runtime_switch_manager, dropped_before).await
        {
            error!(err; "Failed to list the dropped tables to clean up");
        }
    }
}

/// Cleans up the tables that were dropped before `dropped_before`, in milliseconds since the Unix
/// epoch. A table that fails stays recorded, so the next call tries it again.
async fn clean_up_dropped_tables(
    ddl_manager: &DdlManagerRef,
    runtime_switch_manager: &RuntimeSwitchManagerRef,
    dropped_before: i64,
) -> Result<()> {
    if runtime_switch_manager.maintenance_mode().await? {
        info!("Skip cleaning up dropped tables because maintenance mode is enabled");
        return Ok(());
    }

    let table_ids = ddl_manager
        .table_metadata_manager()
        .dropped_table_manager()
        .table_ids()
        .await?;
    for table_id in table_ids {
        if let Err(err) = clean_up_if_due(ddl_manager, table_id, dropped_before).await {
            error!(err; "Failed to clean up dropped table {table_id}");
        }
    }
    Ok(())
}

/// Runs one round without the age check, so it also cleans up tables that queries may still read.
/// Maintenance mode still skips it. An error of a single table is logged but not returned, so the caller
/// has to check what is left.
#[cfg(any(test, feature = "testing"))]
pub async fn clean_up_all_dropped_tables(
    ddl_manager: &DdlManagerRef,
    runtime_switch_manager: &RuntimeSwitchManagerRef,
) -> Result<()> {
    clean_up_dropped_tables(ddl_manager, runtime_switch_manager, i64::MAX).await
}

/// A drop that has just started may hold the table lock for minutes, so this looks at the record
/// first. The procedure does it again under its locks.
async fn clean_up_if_due(
    ddl_manager: &DdlManagerRef,
    table_id: TableId,
    dropped_before: i64,
) -> Result<()> {
    let record = ddl_manager
        .table_metadata_manager()
        .dropped_table_manager()
        .get(table_id)
        .await?;
    if let Some(table) = record.filter(|table| table.dropped_at < dropped_before) {
        ddl_manager
            .clean_up_dropped_table(table, dropped_before)
            .await?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::collections::{HashMap, HashSet};
    use std::sync::atomic::{AtomicBool, Ordering};

    use api::region::RegionResponse;
    use api::v1::region::{RegionRequest, region_request};
    use common_catalog::consts::{FILE_ENGINE, MITO_ENGINE};
    use common_error::ext::{BoxedError, ErrorExt};
    use common_error::mock::MockError;
    use common_error::status_code::StatusCode;
    use common_procedure::local::LocalManager;
    use common_procedure::test_util::InMemoryPoisonStore;
    use common_procedure::{LockKey, ProcedureContext, ProcedureManager, ProcedureManagerRef};
    use common_query::request::QueryRequest;
    use common_recordbatch::SendableRecordBatchStream;
    use common_wal::options::{KafkaWalOptions, WAL_OPTIONS_KEY, WalOptions};
    use snafu::ResultExt;
    use store_api::metric_engine_consts::METRIC_ENGINE_NAME;
    use store_api::storage::RegionId;
    use tokio::sync::RwLock;

    use super::*;
    use crate::DatanodeId;
    use crate::cache_invalidator::{CacheInvalidator, Context};
    use crate::ddl::clean_up_dropped_table::CleanUpDroppedTableProcedure;
    use crate::ddl::drop_table::DropTableProcedure;
    use crate::ddl::test_util::create_table::test_create_table_task;
    use crate::ddl_manager::DdlManager;
    use crate::ddl_manager::tests::DummyRepartitionProcedureFactory;
    use crate::error;
    use crate::instruction::CacheIdent;
    use crate::key::datanode_table::DatanodeTableKey;
    use crate::key::runtime_switch::RuntimeSwitchManager;
    use crate::key::schema_name::SchemaNameKey;
    use crate::key::table_route::TableRouteValue;
    use crate::key::tombstone::TombstoneManager;
    use crate::key::{MetadataKey, MetadataValue, TableMetadataManager, dropped_at_key};
    use crate::kv_backend::KvBackend;
    use crate::kv_backend::memory::MemoryKvBackend;
    use crate::lock_key::{CatalogLock, SchemaLock, TableLock};
    use crate::peer::Peer;
    use crate::rpc::ddl::{DropDatabaseTask, DropTableTask};
    use crate::rpc::router::{Region, RegionRoute};
    use crate::rpc::store::{PutRequest, RangeRequest};
    use crate::state_store::KvStateStore;
    use crate::test_util::{
        MockDatanodeHandler, MockDatanodeManager, new_ddl_context_with_kv_backend,
    };

    const TABLE_ID: TableId = 1024;
    const REGIONS: [RegionId; 2] = [RegionId::new(TABLE_ID, 0), RegionId::new(TABLE_ID, 1)];
    const RECORD_KEY: &str = "__dropped_table/1024";

    /// The regions that are open on the datanodes, and those that have files.
    #[derive(Default)]
    struct Regions {
        open: HashSet<RegionId>,
        stored: HashSet<RegionId>,
        /// Selects the requests that fail.
        fails: Option<fn(&region_request::Body) -> bool>,
        num_requests: usize,
    }

    #[derive(Clone, Default)]
    struct Datanodes {
        regions: Arc<Mutex<Regions>>,
        /// No request is answered while a test holds the write lock.
        available: Arc<RwLock<()>>,
    }

    impl Datanodes {
        fn create(&self, regions: &[RegionId]) {
            let mut state = self.regions.lock().unwrap();
            state.open.extend(regions);
            state.stored.extend(regions);
        }

        fn close(&self, region_id: RegionId) {
            assert!(self.regions.lock().unwrap().open.remove(&region_id));
        }

        fn set_fails(&self, fails: Option<fn(&region_request::Body) -> bool>) {
            self.regions.lock().unwrap().fails = fails;
        }

        fn open(&self) -> HashSet<RegionId> {
            self.regions.lock().unwrap().open.clone()
        }

        fn stored(&self) -> HashSet<RegionId> {
            self.regions.lock().unwrap().stored.clone()
        }

        fn num_requests(&self) -> usize {
            self.regions.lock().unwrap().num_requests
        }
    }

    #[async_trait]
    impl MockDatanodeHandler for Datanodes {
        async fn handle(&self, _: &Peer, request: RegionRequest) -> Result<RegionResponse> {
            let _available = self.available.read().await;
            let mut state = self.regions.lock().unwrap();
            state.num_requests += 1;
            let status_code = match request.body.unwrap() {
                body if state.fails.is_some_and(|fails| fails(&body)) => {
                    Some(StatusCode::InvalidArguments)
                }
                region_request::Body::Drop(drop) => {
                    // The files are deleted in the background, or not at all if the region isn't
                    // open. The answer is the same.
                    state.open.remove(&RegionId::from_u64(drop.region_id));
                    None
                }
                region_request::Body::CleanUp(cleanup) => {
                    let region_id = RegionId::from_u64(cleanup.region_id);
                    assert_eq!(
                        cleanup.options.contains_key(WAL_OPTIONS_KEY),
                        region_id == REGIONS[1]
                    );
                    if state.open.contains(&region_id) {
                        Some(StatusCode::InvalidArguments)
                    } else {
                        state.stored.remove(&region_id);
                        None
                    }
                }
                request => panic!("unexpected request {request:?}"),
            };
            match status_code {
                None => Ok(RegionResponse::new(0)),
                Some(status_code) => {
                    Err(BoxedError::new(MockError::new(status_code))).context(error::ExternalSnafu)
                }
            }
        }

        async fn handle_query(
            &self,
            _: &Peer,
            _: QueryRequest,
        ) -> Result<SendableRecordBatchStream> {
            unreachable!()
        }
    }

    fn drop_table_task(table: &str, table_id: TableId) -> DropTableTask {
        DropTableTask {
            catalog: "greptime".to_string(),
            schema: "public".to_string(),
            table: table.to_string(),
            table_id,
            drop_if_exists: false,
        }
    }

    struct TestEnv {
        kv_backend: Arc<MemoryKvBackend<error::Error>>,
        datanodes: Datanodes,
        caches: Arc<Caches>,
        ddl_manager: DdlManagerRef,
        procedure_manager: ProcedureManagerRef,
        runtime_switch_manager: RuntimeSwitchManagerRef,
    }

    #[derive(Default)]
    struct Caches {
        invalidated: Mutex<Vec<CacheIdent>>,
        fails: AtomicBool,
    }

    #[async_trait]
    impl CacheInvalidator for Caches {
        async fn invalidate(&self, _: &Context, caches: &[CacheIdent]) -> Result<()> {
            if self.fails.load(Ordering::Relaxed) {
                return error::UnexpectedSnafu { err_msg: "mock" }.fail();
            }
            self.invalidated.lock().unwrap().extend_from_slice(caches);
            Ok(())
        }

        fn invalidate_all(&self) -> Result<()> {
            unreachable!()
        }
    }

    impl TestEnv {
        async fn new() -> Self {
            let kv_backend = Arc::new(MemoryKvBackend::new());
            let datanodes = Datanodes::default();
            let mut ddl_context = new_ddl_context_with_kv_backend(
                Arc::new(MockDatanodeManager::new(datanodes.clone())),
                kv_backend.clone(),
            );
            let caches = Arc::new(Caches::default());
            ddl_context.cache_invalidator = caches.clone();
            let procedure_manager = Arc::new(LocalManager::new(
                Default::default(),
                Arc::new(KvStateStore::new(kv_backend.clone())),
                Arc::new(InMemoryPoisonStore::default()),
                None,
                None,
            ));
            procedure_manager.start().await.unwrap();
            let ddl_manager = Arc::new(DdlManager::new(
                ddl_context,
                procedure_manager.clone(),
                Arc::new(DummyRepartitionProcedureFactory),
            ));
            Self {
                runtime_switch_manager: Arc::new(RuntimeSwitchManager::new(kv_backend.clone())),
                kv_backend,
                datanodes,
                caches,
                ddl_manager,
                procedure_manager,
            }
        }

        fn table_metadata_manager(&self) -> &TableMetadataManager {
            self.ddl_manager.table_metadata_manager()
        }

        /// Creates table `foo` with [`REGIONS`] on datanode 1. The second one writes its WAL to Kafka.
        async fn create_table(&self, engine: &str) {
            self.create_table_on(engine, [1, 1]).await;
        }

        async fn create_table_on(&self, engine: &str, datanode_ids: [DatanodeId; 2]) {
            let mut table_info = test_create_table_task("foo", TABLE_ID).table_info;
            table_info.meta.engine = engine.to_string();
            let wal_options = WalOptions::Kafka(KafkaWalOptions::new("topic".to_string()));
            let region_routes = REGIONS
                .into_iter()
                .zip(datanode_ids)
                .map(|(region_id, datanode_id)| RegionRoute {
                    region: Region::new_test(region_id),
                    leader_peer: Some(Peer::empty(datanode_id)),
                    ..Default::default()
                })
                .collect();
            self.table_metadata_manager()
                .create_table_metadata(
                    table_info,
                    TableRouteValue::physical(region_routes),
                    HashMap::from([(REGIONS[1].region_number(), wal_options)]),
                )
                .await
                .unwrap();
            self.datanodes.create(&REGIONS);
        }

        fn drop_procedure(&self) -> DropTableProcedure {
            let task = drop_table_task("foo", TABLE_ID);
            DropTableProcedure::new(task, self.ddl_manager.create_context())
        }

        /// Runs the first step of a drop, which changes nothing but adds the record.
        async fn prepare_drop(&self) {
            let mut metadata = self.metadata().await;
            self.drop_procedure().on_prepare().await.unwrap();
            metadata.push(RECORD_KEY.to_string());
            metadata.sort();
            assert_eq!(self.metadata().await, metadata);
        }

        async fn drop_table(&self, table: &str, table_id: TableId) -> Result<()> {
            let task = drop_table_task(table, table_id);
            self.ddl_manager
                .submit_drop_table_task(task, ProcedureContext::default())
                .await
                .map(|_| ())
        }

        async fn drop_database(&self) {
            self.table_metadata_manager()
                .schema_manager()
                .create(SchemaNameKey::new("greptime", "public"), None, false)
                .await
                .unwrap();
            let task = DropDatabaseTask {
                catalog: "greptime".to_string(),
                schema: "public".to_string(),
                drop_if_exists: false,
            };
            self.ddl_manager
                .submit_drop_database(task, ProcedureContext::default())
                .await
                .unwrap();
        }

        async fn clean_up(&self) {
            clean_up_all_dropped_tables(&self.ddl_manager, &self.runtime_switch_manager)
                .await
                .unwrap();
        }

        async fn clean_up_before(&self, dropped_before: i64) {
            clean_up_dropped_tables(
                &self.ddl_manager,
                &self.runtime_switch_manager,
                dropped_before,
            )
            .await
            .unwrap();
        }

        /// Returns the lock keys of the cleanups that were submitted.
        async fn cleanups(&self) -> Vec<String> {
            let mut procedures = self.procedure_manager.list_procedures().await.unwrap();
            procedures.retain(|p| p.type_name == CleanUpDroppedTableProcedure::TYPE_NAME);
            procedures.into_iter().flat_map(|p| p.lock_keys).collect()
        }

        /// Returns the keys of everything but the procedures.
        async fn metadata(&self) -> Vec<String> {
            let request = RangeRequest::new().with_prefix("__");
            let response = self.kv_backend.range(request).await.unwrap();
            response
                .kvs
                .iter()
                .map(|kv| String::from_utf8_lossy(&kv.key).into_owned())
                .collect()
        }
    }

    #[tokio::test]
    async fn test_clean_up_dropped_table() {
        for engine in [MITO_ENGINE, METRIC_ENGINE_NAME] {
            let env = TestEnv::new().await;
            env.create_table(engine).await;
            env.datanodes.close(REGIONS[1]);

            env.drop_table("foo", TABLE_ID).await.unwrap();
            assert_eq!(env.datanodes.stored(), HashSet::from(REGIONS));
            env.clean_up().await;

            assert!(env.datanodes.stored().is_empty());
            assert_eq!(env.metadata().await, [""; 0]);
        }
    }

    #[tokio::test]
    async fn test_keep_table_that_was_just_dropped() {
        let env = TestEnv::new().await;
        env.create_table(MITO_ENGINE).await;
        env.drop_table("foo", TABLE_ID).await.unwrap();
        let dropped_table_manager = env.table_metadata_manager().dropped_table_manager();
        let dropped_table = dropped_table_manager.get(TABLE_ID).await.unwrap().unwrap();

        let dropped_at = dropped_table.dropped_at;
        env.clean_up_before(dropped_at).await;
        assert_eq!(env.datanodes.stored(), HashSet::from(REGIONS));
        // The table was dropped again after the GC looked at the record.
        env.ddl_manager
            .clean_up_dropped_table(dropped_table, dropped_at)
            .await
            .unwrap();
        assert_eq!(env.datanodes.stored(), HashSet::from(REGIONS));

        env.clean_up().await;
        assert!(env.datanodes.stored().is_empty());
    }

    #[tokio::test]
    async fn test_running_drop_does_not_block_other_tables() {
        let env = TestEnv::new().await;
        env.create_table(MITO_ENGINE).await;
        env.prepare_drop().await;
        let dropped_table_manager = env.table_metadata_manager().dropped_table_manager();
        let mut due = dropped_table_manager.get(TABLE_ID).await.unwrap().unwrap();
        due.table_id = TABLE_ID + 1;
        due.table_route.region_routes.clear();
        due.dropped_at = 0;
        dropped_table_manager.put(&due).await.unwrap();

        let unavailable = env.datanodes.available.write().await;
        let clean_up = async {
            // The drop holds the table lock since before it deleted the metadata.
            while env
                .metadata()
                .await
                .contains(&"__table_info/1024".to_string())
            {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            env.clean_up_before(1).await;
            assert_eq!(dropped_table_manager.table_ids().await.unwrap(), [TABLE_ID]);
            drop(unavailable);
        };
        let clean_up = tokio::time::timeout(Duration::from_secs(10), clean_up);
        let (dropped, cleaned_up) = tokio::join!(env.drop_table("foo", TABLE_ID), clean_up);
        dropped.unwrap();
        cleaned_up.unwrap();
    }

    /// Nothing can delete the files of such a region.
    #[tokio::test]
    async fn test_region_without_leader() {
        let env = TestEnv::new().await;
        env.create_table(MITO_ENGINE).await;
        env.drop_table("foo", TABLE_ID).await.unwrap();
        let table_metadata_manager = env.table_metadata_manager();
        let dropped_table_manager = table_metadata_manager.dropped_table_manager();
        let mut record = dropped_table_manager.get(TABLE_ID).await.unwrap().unwrap();
        record.table_route.region_routes[1].leader_peer = None;
        dropped_table_manager.put(&record).await.unwrap();
        let num_requests = env.datanodes.num_requests();

        env.clean_up().await;

        assert_eq!(env.metadata().await, [RECORD_KEY]);
        assert_eq!(env.datanodes.num_requests(), num_requests);

        dropped_table_manager.delete(TABLE_ID).await.unwrap();
        table_metadata_manager
            .create_table_metadata(
                test_create_table_task("foo", TABLE_ID).table_info,
                TableRouteValue::Physical(record.table_route),
                HashMap::new(),
            )
            .await
            .unwrap();
        let metadata = env.metadata().await;
        let err = env.drop_procedure().on_prepare().await.unwrap_err();
        assert!(matches!(err, error::Error::NoLeader { .. }), "{err:?}");
        assert_eq!(env.metadata().await, metadata);
    }

    /// The rollback of an earlier drop restored only some of the datanode entries, or none.
    #[tokio::test]
    async fn test_clean_up_table_without_datanode_entries() {
        // The entry of datanode 2, which has the region with the WAL in Kafka, is always missing.
        for (missing, drops_database) in [(vec![2], false), (vec![2, 1], false), (vec![2, 1], true)]
        {
            let env = TestEnv::new().await;
            env.create_table_on(METRIC_ENGINE_NAME, [1, 2]).await;
            let keys = missing
                .iter()
                .map(|datanode_id| DatanodeTableKey::new(*datanode_id, TABLE_ID).to_bytes())
                .collect();
            let num_moved = TombstoneManager::new(env.kv_backend.clone())
                .create(keys)
                .await
                .unwrap();
            assert_eq!(num_moved, missing.len());

            if drops_database {
                env.drop_database().await;
            } else {
                env.drop_table("foo", TABLE_ID).await.unwrap();
            }
            env.clean_up().await;

            assert!(env.datanodes.stored().is_empty());
            assert_eq!(env.metadata().await, [""; 0]);
        }
    }

    /// A restore that failed halfway left the marker of the earlier drop.
    #[tokio::test]
    async fn test_clean_up_partly_restored_table() {
        let env = TestEnv::new().await;
        env.create_table(MITO_ENGINE).await;
        TombstoneManager::new(env.kv_backend.clone())
            .create_with_marker(
                vec![DatanodeTableKey::new(1, TABLE_ID).to_bytes()],
                dropped_at_key(TABLE_ID),
                b"1".to_vec(),
            )
            .await
            .unwrap();

        env.drop_database().await;
        env.clean_up().await;

        assert!(env.datanodes.stored().is_empty());
        assert_eq!(env.metadata().await, [""; 0]);
    }

    /// The engine doesn't support the cleanup, so it would fail in every round.
    #[tokio::test]
    async fn test_ignore_table_of_file_engine() {
        let env = TestEnv::new().await;
        env.create_table(FILE_ENGINE).await;

        env.drop_table("foo", TABLE_ID).await.unwrap();

        assert_eq!(env.metadata().await, [""; 0]);
    }

    /// The table is gone once its metadata is deleted, so the user can't retry a drop that fails
    /// afterwards.
    #[tokio::test]
    async fn test_clean_up_after_failed_drop() {
        let env = TestEnv::new().await;
        env.create_table(MITO_ENGINE).await;
        env.datanodes.set_fails(Some(|body| {
            matches!(body, region_request::Body::Drop(drop) if drop.region_id == REGIONS[1].as_u64())
        }));
        env.drop_table("foo", TABLE_ID).await.unwrap_err();
        assert_eq!(env.datanodes.open(), HashSet::from([REGIONS[1]]));

        env.clean_up().await;
        assert_eq!(env.datanodes.open(), HashSet::from([REGIONS[1]]));
        env.datanodes.set_fails(Some(|body| {
            matches!(body, region_request::Body::CleanUp(_))
        }));
        env.caches.fails.store(true, Ordering::Relaxed);
        env.clean_up().await;
        assert_eq!(env.datanodes.open(), HashSet::from([REGIONS[1]]));
        env.caches.fails.store(false, Ordering::Relaxed);
        env.clean_up().await;
        assert!(env.datanodes.open().is_empty());
        assert_eq!(env.datanodes.stored(), HashSet::from(REGIONS));
        env.datanodes.set_fails(None);
        env.clean_up().await;

        assert!(env.datanodes.stored().is_empty());
        assert_eq!(env.metadata().await, [""; 0]);
    }

    /// The metadata of a table is moved to the tombstones in several steps.
    #[tokio::test]
    async fn test_clean_up_after_interrupted_drop() {
        let table_name = test_create_table_task("foo", TABLE_ID).table_name();
        let identity_keys = TableMetadataManager::table_identity_keys(TABLE_ID, &table_name);
        for num_moved in 1..=identity_keys.len() {
            let env = TestEnv::new().await;
            env.create_table(MITO_ENGINE).await;
            env.prepare_drop().await;
            TombstoneManager::new(env.kv_backend.clone())
                .create(identity_keys[..num_moved].to_vec())
                .await
                .unwrap();
            // Two later tables have the same name. The first one is dropped with a retention.
            let table_metadata_manager = env.table_metadata_manager();
            let table_route = TableRouteValue::physical(vec![]);
            for table_id in [TABLE_ID + 1, TABLE_ID + 2] {
                table_metadata_manager
                    .create_table_metadata(
                        test_create_table_task("foo", table_id).table_info,
                        table_route.clone(),
                        HashMap::new(),
                    )
                    .await
                    .unwrap();
                if table_id == TABLE_ID + 1 {
                    table_metadata_manager
                        .delete_table_metadata(
                            table_id,
                            &table_name,
                            &table_route,
                            &HashMap::new(),
                            Some(1),
                        )
                        .await
                        .unwrap();
                }
            }

            env.clean_up().await;

            assert!(env.datanodes.stored().is_empty());
            assert_eq!(
                env.metadata().await,
                [
                    "__table_info/1026",
                    "__table_name/greptime/public/foo",
                    "__table_route/1026",
                    "__tombstone/__dropped_at/1025",
                    "__tombstone/__table_info/1025",
                    "__tombstone/__table_name/greptime/public/foo",
                    "__tombstone/__table_route/1025",
                ]
            );
            // The drop may have failed before it did this.
            assert_eq!(
                *env.caches.invalidated.lock().unwrap(),
                [
                    CacheIdent::TableName(table_name.clone()),
                    CacheIdent::TableId(TABLE_ID)
                ]
            );
        }
    }

    /// The rollback restored nothing but the name, or the name and the table info. The user can't drop
    /// such a table.
    #[tokio::test]
    async fn test_clean_up_after_interrupted_rollback() {
        let table_name = test_create_table_task("foo", TABLE_ID).table_name();
        let identity_keys = TableMetadataManager::table_identity_keys(TABLE_ID, &table_name);
        for num_restored in 1..=2 {
            let env = TestEnv::new().await;
            env.create_table(METRIC_ENGINE_NAME).await;
            env.prepare_drop().await;
            TombstoneManager::new(env.kv_backend.clone())
                .create(identity_keys[num_restored..].to_vec())
                .await
                .unwrap();

            env.clean_up().await;

            assert!(env.datanodes.stored().is_empty());
            assert_eq!(env.metadata().await, [""; 0]);
        }
    }

    #[tokio::test]
    async fn test_broken_record_does_not_block_other_tables() {
        let env = TestEnv::new().await;
        env.create_table(MITO_ENGINE).await;
        env.drop_table("foo", TABLE_ID).await.unwrap();
        let table_metadata_manager = env.table_metadata_manager();
        let bar = test_create_table_task("bar", TABLE_ID + 1).table_info;
        let mut record = table_metadata_manager
            .dropped_table_manager()
            .get(TABLE_ID)
            .await
            .unwrap()
            .unwrap();
        record.table_name = bar.table_ref().into();
        table_metadata_manager
            .create_table_metadata(bar, TableRouteValue::physical(vec![]), HashMap::new())
            .await
            .unwrap();
        // The first record has the regions of another table, and the second one is of another table.
        for (key, table_id) in [
            ("__dropped_table/1", 1),
            ("__dropped_table/2", TABLE_ID + 1),
        ] {
            record.table_id = table_id;
            let value = record.try_as_raw_value().unwrap();
            let request = PutRequest::new().with_key(key).with_value(value);
            env.kv_backend.put(request).await.unwrap();
            record.table_route.region_routes.clear();
        }
        for key in ["+1024", "01024", "3", "broken"] {
            let request = PutRequest::new()
                .with_key(format!("__dropped_table/{key}"))
                .with_value("broken");
            env.kv_backend.put(request).await.unwrap();
        }
        let mut metadata = env.metadata().await;

        // The table gets one attempt, a `Drop` and a `CleanUp` for each region.
        env.datanodes.set_fails(Some(|body| {
            matches!(body, region_request::Body::CleanUp(_))
        }));
        let num_requests = env.datanodes.num_requests();
        env.clean_up().await;
        assert_eq!(env.datanodes.num_requests(), num_requests + 4);
        assert_eq!(env.metadata().await, metadata);
        env.datanodes.set_fails(None);
        env.clean_up().await;

        assert!(env.datanodes.stored().is_empty());
        metadata.retain(|key| key != RECORD_KEY);
        assert_eq!(env.metadata().await, metadata);
    }

    /// The first round comes after ten minutes, and skips a table that was dropped less than ten minutes
    /// before it.
    #[tokio::test(start_paused = true)]
    async fn test_cleanup_waits_ten_minutes() {
        const MINUTE: Duration = Duration::from_secs(60);

        let env = TestEnv::new().await;
        env.create_table(MITO_ENGINE).await;
        env.drop_table("foo", TABLE_ID).await.unwrap();
        let dropped_table_manager = env.table_metadata_manager().dropped_table_manager();
        let mut record = dropped_table_manager.get(TABLE_ID).await.unwrap().unwrap();
        record.table_route.region_routes.clear();
        // Paused time doesn't change the time that the age of a drop is measured with.
        let now = current_time_millis();
        for (table_id, age) in [(TABLE_ID, 9 * MINUTE), (TABLE_ID + 1, 11 * MINUTE)] {
            record.table_id = table_id;
            record.dropped_at = now - age.as_millis() as i64;
            dropped_table_manager.put(&record).await.unwrap();
        }

        let margin = Duration::from_millis(1);
        let due = LockKey::new(vec![
            CatalogLock::Read("greptime").into(),
            SchemaLock::read("greptime", "public").into(),
            TableLock::Write(TABLE_ID + 1).into(),
        ])
        .get_keys();
        for (time, cleanups) in [(10 * MINUTE - margin, vec![]), (10 * MINUTE + margin, due)] {
            let rounds = run_rounds(env.ddl_manager.clone(), env.runtime_switch_manager.clone());
            tokio::time::timeout(time, rounds).await.unwrap_err();
            assert_eq!(env.cleanups().await, cleanups);
        }
    }

    #[tokio::test]
    async fn test_gc_runs_only_on_leader() {
        let env = TestEnv::new().await;
        let gc = DroppedTableGc::new(env.ddl_manager.clone(), env.runtime_switch_manager.clone());
        // Every task that runs the rounds has a reference to the manager.
        let num_references = Arc::strong_count(&env.ddl_manager);
        let wait_for_tasks = async |num_tasks| {
            let stopped = async {
                while Arc::strong_count(&env.ddl_manager) != num_references + num_tasks {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            };
            tokio::time::timeout(Duration::from_secs(10), stopped)
                .await
                .unwrap();
        };

        gc.on_leader_start().await.unwrap();
        wait_for_tasks(1).await;
        gc.on_leader_start().await.unwrap();
        wait_for_tasks(1).await;
        gc.on_leader_stop().await.unwrap();
        wait_for_tasks(0).await;
    }

    #[tokio::test]
    async fn test_keep_table_whose_drop_failed() {
        let env = TestEnv::new().await;
        env.create_table(METRIC_ENGINE_NAME).await;
        let metadata = env.metadata().await;
        env.datanodes
            .set_fails(Some(|body| matches!(body, region_request::Body::Drop(_))));
        env.drop_table("foo", TABLE_ID).await.unwrap_err();
        assert_ne!(env.metadata().await, metadata);
        env.datanodes.set_fails(None);

        env.clean_up().await;

        assert_eq!(env.metadata().await, metadata);
        assert_eq!(env.datanodes.open(), HashSet::from(REGIONS));
        assert_eq!(env.datanodes.stored(), HashSet::from(REGIONS));
        env.drop_table("foo", TABLE_ID).await.unwrap();
        env.clean_up().await;
        assert!(env.datanodes.stored().is_empty());
    }

    /// A drop that fails before it deletes the metadata leaves its record, and the next one may
    /// retain the table.
    #[tokio::test]
    async fn test_keep_table_that_can_be_restored() {
        let env = TestEnv::new().await;
        env.create_table(MITO_ENGINE).await;
        env.prepare_drop().await;
        let table_metadata_manager = env.table_metadata_manager();
        let (_, table_route) = table_metadata_manager
            .table_route_manager()
            .get_physical_table_route(TABLE_ID)
            .await
            .unwrap();
        table_metadata_manager
            .delete_table_metadata(
                TABLE_ID,
                &test_create_table_task("foo", TABLE_ID).table_name(),
                &TableRouteValue::Physical(table_route),
                &HashMap::new(),
                Some(1),
            )
            .await
            .unwrap();
        let mut metadata = env.metadata().await;
        metadata.retain(|key| key != RECORD_KEY);

        env.clean_up().await;

        assert_eq!(env.metadata().await, metadata);
        assert_eq!(env.datanodes.num_requests(), 0);
    }

    #[tokio::test]
    async fn test_physical_table_in_use_is_not_dropped() {
        let env = TestEnv::new().await;
        env.create_table(METRIC_ENGINE_NAME).await;
        // Table `baz` uses another physical table.
        let logical_tables = [("bar", 1, TABLE_ID), ("baz", 2, TABLE_ID + 3)].map(
            |(name, offset, physical_table_id)| {
                let table_info = test_create_table_task(name, TABLE_ID + offset).table_info;
                (table_info, TableRouteValue::logical(physical_table_id))
            },
        );
        env.table_metadata_manager()
            .create_logical_tables_metadata(logical_tables.to_vec())
            .await
            .unwrap();
        let metadata = env.metadata().await;
        for region_id in REGIONS {
            env.datanodes.close(region_id);
        }

        let err = env.drop_table("foo", TABLE_ID).await.unwrap_err();
        let err = err.output_msg();
        assert!(err.contains("still used by logical tables"), "{err}");
        assert_eq!(env.metadata().await, metadata);

        env.drop_table("bar", TABLE_ID + 1).await.unwrap();
        env.drop_table("foo", TABLE_ID).await.unwrap();
    }

    #[tokio::test]
    async fn test_clean_up_tables_of_dropped_database() {
        for engine in [MITO_ENGINE, METRIC_ENGINE_NAME] {
            let env = TestEnv::new().await;
            env.create_table(engine).await;
            env.datanodes.close(REGIONS[1]);

            env.drop_database().await;
            assert_eq!(env.datanodes.stored(), HashSet::from(REGIONS));
            env.clean_up().await;

            assert!(env.datanodes.stored().is_empty());
            assert_eq!(env.metadata().await, [""; 0]);
        }
    }

    #[tokio::test]
    async fn test_no_cleanup_in_maintenance_mode() {
        let env = TestEnv::new().await;
        env.create_table(MITO_ENGINE).await;
        env.drop_table("foo", TABLE_ID).await.unwrap();
        let runtime_switch_manager = &env.runtime_switch_manager;
        runtime_switch_manager.set_maintenance_mode().await.unwrap();

        env.clean_up().await;

        assert_eq!(env.datanodes.stored(), HashSet::from(REGIONS));
    }
}
