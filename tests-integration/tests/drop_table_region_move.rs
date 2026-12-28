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

//! `DROP TABLE` of a metric engine logical table while its physical region moves to another
//! datanode.

use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use common_meta::key::datanode_table::DatanodeTableKey;
use common_meta::lock_key::RemoteWalLock;
use common_meta::peer::Peer;
use common_procedure::{
    Context, LockKey, Procedure, ProcedureContext, ProcedureWithId, Result as ProcedureResult,
    Status,
};
use common_query::Output;
use common_test_util::temp_dir::create_temp_dir;
use common_wal::config::kafka::common::{KafkaConnectionConfig, KafkaTopicConfig};
use common_wal::config::kafka::{DatanodeKafkaConfig, MetasrvKafkaConfig};
use common_wal::config::{DatanodeWalConfig, MetasrvWalConfig};
use common_wal::maybe_skip_kafka_integration_test;
use common_wal::options::WalOptions;
use frontend::instance::Instance;
use meta_srv::procedure::region_migration::{
    RegionMigrationProcedureTask, RegionMigrationTriggerReason,
};
use servers::error::Result as ServerResult;
use store_api::storage::RegionId;
use tests_integration::cluster::migration::wait_for_region_leader_change;
use tests_integration::cluster::{GreptimeDbCluster, GreptimeDbClusterBuilder};
use tests_integration::test_util::{
    PEER_PLACEHOLDER_ADDR, StorageType, TempDirGuard, execute_sql, get_test_store_config,
    try_execute_sql,
};
use tokio::sync::Barrier;
use tokio::task::JoinHandle;
use uuid::Uuid;

const WAIT_TIMEOUT: Duration = Duration::from_secs(60);

/// Two datanodes with shared storage, and the logical tables `t1` and `t2` on the table `phy`.
struct TestCluster {
    builder: GreptimeDbClusterBuilder,
    cluster: GreptimeDbCluster,
    instance: Arc<Instance>,
    /// The only region of `phy`.
    physical: RegionId,
    /// The only region of `t1`.
    logical: RegionId,
    /// The datanode that leads the regions at first.
    source: u64,
    _storage_guard: TempDirGuard,
}

impl TestCluster {
    async fn start() -> Self {
        let connection = KafkaConnectionConfig {
            broker_endpoints: common_wal::test_util::get_kafka_endpoints(),
            ..Default::default()
        };
        let (store_config, storage_guard) = get_test_store_config(&StorageType::File);
        let builder = GreptimeDbClusterBuilder::new("drop-table-region-move")
            .await
            .with_datanodes(2)
            .with_store_config(store_config)
            .with_shared_home_dir(Arc::new(create_temp_dir("drop-table-region-move")))
            .with_region_failover()
            .with_metasrv_wal_config(MetasrvWalConfig::Kafka(MetasrvKafkaConfig {
                connection: connection.clone(),
                kafka_topic: KafkaTopicConfig {
                    num_topics: 1,
                    topic_name_prefix: Uuid::new_v4().to_string(),
                    ..Default::default()
                },
                ..Default::default()
            }))
            .with_datanode_wal_config(DatanodeWalConfig::Kafka(DatanodeKafkaConfig {
                connection,
                ..Default::default()
            }));
        let cluster = builder.build(false).await;
        let instance = cluster.fe_instance().clone();
        for sql in [
            "CREATE TABLE phy (ts TIMESTAMP TIME INDEX, val DOUBLE) ENGINE = metric WITH ('physical_metric_table' = '')",
            "CREATE TABLE t1 (ts TIMESTAMP TIME INDEX, val DOUBLE, host STRING PRIMARY KEY) ENGINE = metric WITH ('on_physical_table' = 'phy')",
            "CREATE TABLE t2 (ts TIMESTAMP TIME INDEX, val DOUBLE, job STRING PRIMARY KEY) ENGINE = metric WITH ('on_physical_table' = 'phy')",
        ] {
            execute_sql(&instance, sql).await;
        }
        let mut test = Self {
            physical: find_region(&instance, "phy").await.unwrap(),
            logical: find_region(&instance, "t1").await.unwrap(),
            source: 0,
            builder,
            cluster,
            instance,
            _storage_guard: storage_guard,
        };
        test.source = test.leader().await.0;
        assert!(test.has_region(test.source, test.logical));
        test
    }

    /// Returns the datanode that leads the physical region and whether it is being downgraded.
    async fn leader(&self) -> (u64, bool) {
        let manager = self.cluster.metasrv.table_metadata_manager();
        let (_, route) = manager
            .table_route_manager()
            .get_physical_table_route(self.physical.table_id())
            .await
            .unwrap();
        let route = &route.region_routes[0];
        let leader = route.leader_peer.as_ref().unwrap();
        (leader.id, route.is_leader_downgrading())
    }

    fn has_region(&self, node_id: u64, region: RegionId) -> bool {
        let server = self.cluster.datanode_instances[&node_id].region_server();
        server.find_engine(region).unwrap().is_some()
    }

    fn spawn_drop(&self) -> JoinHandle<ServerResult<Output>> {
        let instance = self.instance.clone();
        tokio::spawn(async move { try_execute_sql(&instance, "DROP TABLE t1").await })
    }

    /// Waits until the running `DROP TABLE` failed to drop its region once.
    async fn wait_for_failed_drop(&self) {
        let manager = self.cluster.metasrv.procedure_manager();
        wait_until("a failed attempt of DROP TABLE", async || {
            let procedures = manager.list_procedures().await.unwrap();
            procedures.iter().any(|procedure| {
                procedure.type_name.ends_with("::DropTable") && procedure.state.is_retrying()
            })
        })
        .await;
    }

    /// Returns the datanode that the physical region moved to.
    async fn wait_for_new_leader(&self) -> u64 {
        let manager = self.cluster.metasrv.table_metadata_manager();
        let routes = manager.table_route_manager();
        wait_for_region_leader_change(routes, self.physical, self.source, WAIT_TIMEOUT).await
    }

    /// Returns the Kafka topic of the physical region.
    async fn topic(&self) -> String {
        let manager = self.cluster.metasrv.table_metadata_manager();
        let key = DatanodeTableKey::new(self.source, self.physical.table_id());
        let table = manager.datanode_table_manager().get(&key).await.unwrap();
        match &table.unwrap().region_info.region_wal_options[&0] {
            WalOptions::Kafka(options) => options.topic.clone(),
            options => panic!("unexpected WAL options: {options:?}"),
        }
    }

    /// Checks that the drop of `t1` succeeds and leaves no region that blocks the drop of `phy`.
    async fn check_dropped(&self, drop_task: JoinHandle<ServerResult<Output>>) {
        tokio::time::timeout(WAIT_TIMEOUT, drop_task)
            .await
            .expect("DROP TABLE t1 did not finish in time")
            .unwrap()
            .unwrap();
        assert!(find_region(&self.instance, "t1").await.is_none());
        let leader = self.wait_for_new_leader().await;
        assert!(self.has_region(leader, self.physical));
        assert!(!self.has_region(leader, self.logical));

        execute_sql(&self.instance, "DROP TABLE t2").await;
        execute_sql(&self.instance, "DROP TABLE phy").await;
        assert!(!self.has_region(leader, self.physical));
    }
}

/// Holds the write lock of a Kafka topic between two waits on `barrier`. A region migration takes
/// the read lock after it marks the old leader as downgrading and before it switches the route.
struct HoldTopic {
    topic: String,
    barrier: Arc<Barrier>,
}

#[async_trait]
impl Procedure for HoldTopic {
    fn type_name(&self) -> &str {
        "HoldTopic"
    }

    async fn execute(&mut self, ctx: &Context) -> ProcedureResult<Status> {
        let lock = RemoteWalLock::Write(self.topic.clone()).into();
        let _guard = ctx.provider.acquire_lock(&lock).await;
        self.barrier.wait().await;
        self.barrier.wait().await;
        Ok(Status::done())
    }

    fn dump(&self) -> ProcedureResult<String> {
        Ok(String::new())
    }

    fn lock_key(&self) -> LockKey {
        LockKey::default()
    }
}

/// Returns the only region of the table, or `None` if the catalog has no such table.
async fn find_region(instance: &Instance, table: &str) -> Option<RegionId> {
    instance
        .catalog_manager()
        .table("greptime", "public", table, None)
        .await
        .unwrap()
        .map(|table| RegionId::new(table.table_info().table_id(), 0))
}

async fn wait_until(what: &str, mut condition: impl AsyncFnMut() -> bool) {
    tokio::time::timeout(WAIT_TIMEOUT, async {
        while !condition().await {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("{what} did not happen in time"));
}

async fn wait_at(what: &str, barrier: &Barrier) {
    tokio::time::timeout(WAIT_TIMEOUT, barrier.wait())
        .await
        .unwrap_or_else(|_| panic!("{what} did not happen in time"));
}

#[tokio::test(flavor = "multi_thread")]
async fn test_drop_logical_table_during_migration() {
    common_telemetry::init_default_ut_logging();
    maybe_skip_kafka_integration_test!();
    let test = TestCluster::start().await;
    let barrier = Arc::new(Barrier::new(2));
    let hold_topic = ProcedureWithId::with_random_id(Box::new(HoldTopic {
        topic: test.topic().await,
        barrier: barrier.clone(),
    }));
    let procedure_manager = test.cluster.metasrv.procedure_manager();
    procedure_manager.submit(hold_topic).await.unwrap();
    wait_at("the lock of the topic", &barrier).await;

    let mut datanodes = test.cluster.datanode_instances.keys();
    let target = *datanodes.find(|id| **id != test.source).unwrap();
    let peer = |id| Peer::new(id, PEER_PLACEHOLDER_ADDR);
    let task = RegionMigrationProcedureTask::new(
        test.physical,
        peer(test.source),
        peer(target),
        Duration::from_secs(30),
        RegionMigrationTriggerReason::Manual,
    );
    let manager = test.cluster.metasrv.region_migration_manager();
    manager
        .submit_procedure(ProcedureContext::default(), task)
        .await
        .unwrap()
        .unwrap();
    wait_until("the downgrade of the leader", async || {
        test.leader().await == (test.source, true)
    })
    .await;

    let drop_task = test.spawn_drop();
    test.wait_for_failed_drop().await;
    assert_eq!((test.source, true), test.leader().await);
    wait_at("the release of the topic", &barrier).await;
    test.check_dropped(drop_task).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn test_drop_logical_table_after_leader_crash() {
    common_telemetry::init_default_ut_logging();
    maybe_skip_kafka_integration_test!();
    let mut test = TestCluster::start().await;
    let source = test.source;
    let builder = &test.builder;
    // The datanode still sends heartbeats, so its regions do not fail over yet.
    let mut datanode = builder.disconnect_datanode(&mut test.cluster, source).await;
    let drop_task = test.spawn_drop();
    test.wait_for_failed_drop().await;
    assert_eq!((source, false), test.leader().await);
    datanode.shutdown().await.unwrap();
    test.wait_for_new_leader().await;
    // The old leader comes back without the region.
    builder.start_datanode(&mut test.cluster, source).await;
    assert!(!test.has_region(source, test.physical));
    test.check_dropped(drop_task).await;
}
