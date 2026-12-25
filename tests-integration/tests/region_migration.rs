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

use std::collections::HashSet;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use client::{DEFAULT_CATALOG_NAME, DEFAULT_SCHEMA_NAME, OutputData};
use common_catalog::consts::DEFAULT_PRIVATE_SCHEMA_NAME;
use common_error::ext::ErrorExt;
use common_error::status_code::StatusCode;
use common_event_recorder::event_table::{
    ACTOR_COLUMN, REGION_ID_COLUMN, REGION_MIGRATION_DST_NODE_ID_COLUMN,
    REGION_MIGRATION_SRC_NODE_ID_COLUMN, REGION_MIGRATION_TRIGGER_REASON_COLUMN,
};
use common_event_recorder::{
    DEFAULT_EVENTS_TABLE_NAME, DEFAULT_FLUSH_INTERVAL_SECONDS, EVENTS_TABLE_TIMESTAMP_COLUMN_NAME,
    EVENTS_TABLE_TYPE_COLUMN_NAME, PersistentEventContext, TriggerReason,
};
use common_meta::distributed_time_constants::default_distributed_time_constants;
use common_meta::key::{RegionDistribution, RegionRoleSet, TableMetadataManagerRef};
use common_meta::peer::Peer;
use common_meta::rpc::store::BatchDeleteRequest;
use common_procedure::ProcedureContext;
use common_procedure::event::{
    EVENTS_TABLE_PROCEDURE_ID_COLUMN_NAME, EVENTS_TABLE_PROCEDURE_STATE_COLUMN_NAME,
};
use common_query::Output;
use common_recordbatch::RecordBatches;
use common_telemetry::info;
use common_test_util::recordbatch::check_output_stream;
use common_test_util::temp_dir::create_temp_dir;
use common_time::util::current_time_millis;
use common_wal::config::kafka::common::{KafkaConnectionConfig, KafkaTopicConfig};
use common_wal::config::kafka::{DatanodeKafkaConfig, MetasrvKafkaConfig};
use common_wal::config::{DatanodeWalConfig, MetasrvWalConfig};
use datatypes::arrow::array::AsArray;
use datatypes::arrow::datatypes::{Int64Type, UInt64Type};
use datatypes::value::Value;
use frontend::instance::Instance;
use futures::future::BoxFuture;
use futures::stream::StreamExt;
use meta_srv::error;
use meta_srv::error::Result as MetaResult;
use meta_srv::event::region_migration::REGION_MIGRATION_EVENT_TYPE;
use meta_srv::key::DatanodeLeaseKey;
use meta_srv::metasrv::SelectorContext;
use meta_srv::procedure::region_migration::{
    RegionMigrationProcedureTask, RegionMigrationTriggerReason,
};
use meta_srv::selector::{Selector, SelectorOptions};
use sea_query::{Alias, Expr, Iden, Order, PostgresQueryBuilder, Query};
use servers::error::Result as ServerResult;
use servers::query_handler::sql::SqlQueryHandler;
use session::context::{QueryContext, QueryContextRef};
use store_api::region_engine::{RegionEngine, RegionRole};
use store_api::storage::{RegionId, ScanRequest};
use table::metadata::TableId;
use tests_integration::cluster::migration;
use tests_integration::cluster::{GreptimeDbCluster, GreptimeDbClusterBuilder};
use tests_integration::test_util::{
    PEER_PLACEHOLDER_ADDR, StorageType, TempDirGuard, get_test_store_config,
    setup_authenticated_grpc_database,
};
use tokio::task::JoinSet;
use uuid::Uuid;

const TEST_TABLE_NAME: &str = "migration_target";
const PROCEDURE_ACTOR: &str = "procedure_actor";
const PROCEDURE_ACTOR_PASSWORD: &str = "procedure_actor_pwd";

#[macro_export]
macro_rules! region_migration_test {
    ($service:ident, $($(#[$meta:meta])* $test:ident),*,) => {
        paste::item! {
            mod [<integration_region_migration_ $service:lower _test>] {
                $(
                    #[tokio::test(flavor = "multi_thread")]
                    $(
                        #[$meta]
                    )*
                    async fn [< $test >]() {
                        let store_type = tests_integration::test_util::StorageType::$service;
                        if store_type.test_on() {
                            common_telemetry::init_default_ut_logging();
                            common_wal::maybe_skip_kafka_integration_test!();
                            let endpoints = common_wal::test_util::get_kafka_endpoints();
                            $crate::region_migration::$test(store_type, endpoints).await
                        }

                    }
                )*
            }
        }
    };
}

#[macro_export]
macro_rules! region_migration_tests {
    ($($service:ident),*) => {
        $(
            region_migration_test!(
                $service,

                test_region_migration,
                test_region_migration_by_sql,
                test_region_migration_with_offline_source_by_sql,
                test_region_migration_multiple_regions,
                test_region_migration_all_regions,
                test_region_migration_incorrect_from_peer,
                test_region_migration_incorrect_region_id,
                test_metric_table_region_migration_by_sql,
                test_region_migration_with_live_writes,
            );
        )*
    };
}

/// A naive region migration test.
pub async fn test_region_migration(store_type: StorageType, endpoints: Vec<String>) {
    let (cluster, _guard) =
        build_kafka_cluster("test_region_migration", &store_type, endpoints, [1, 2, 3]).await;
    let mut logical_timer = 1685508715000;
    let table_metadata_manager = cluster.metasrv.table_metadata_manager().clone();

    // Prepares test table.
    let table_id = prepare_testing_table(&cluster).await;

    // Inserts data
    let results = insert_values(cluster.fe_instance(), logical_timer).await;
    logical_timer += 1000;
    for result in results {
        assert!(matches!(result.unwrap().data, OutputData::AffectedRows(1)));
    }

    // The region distribution
    let mut distribution = find_region_distribution(&table_metadata_manager, table_id).await;

    // Selecting target of region migration.
    let region_migration_manager = cluster.metasrv.region_migration_manager();
    let (from_peer_id, from_regions) = distribution.pop_first().unwrap();
    info!(
        "Selecting from peer: {from_peer_id}, and regions: {:?}",
        from_regions
    );
    let (to_peer_id, mut to_regions) = distribution.pop_first().unwrap();
    info!(
        "Selecting to peer: {to_peer_id}, and regions: {:?}",
        to_regions
    );

    let region_id = RegionId::new(table_id, from_regions.leader_regions[0]);
    // Trigger region migration.
    let procedure = region_migration_manager
        .submit_procedure(
            ProcedureContext::from_event_context(PersistentEventContext::new(
                TriggerReason::Manual,
            )),
            RegionMigrationProcedureTask::new(
                region_id,
                peer(from_peer_id),
                peer(to_peer_id),
                Duration::from_millis(1000),
                RegionMigrationTriggerReason::Manual,
            ),
        )
        .await
        .unwrap();
    info!("Started region procedure: {}!", procedure.unwrap());

    // Prepares expected region distribution.
    to_regions
        .leader_regions
        .extend(from_regions.leader_regions);
    to_regions
        .follower_regions
        .extend(from_regions.follower_regions);
    // Keeps asc order.
    to_regions.sort();
    distribution.insert(to_peer_id, to_regions);

    // Waits condition
    wait_condition(
        Duration::from_secs(10),
        Box::pin(async move {
            loop {
                let region_migration =
                    find_region_distribution(&table_metadata_manager, table_id).await;
                if region_migration == distribution {
                    info!("Found new distribution: {region_migration:?}");
                    break;
                } else {
                    info!("Found the unexpected distribution: {region_migration:?}, expected: {distribution:?}");
                    tokio::time::sleep(Duration::from_millis(200)).await;
                }
            }
        }),
    )
    .await;

    // Inserts more table.
    let results = insert_values(cluster.fe_instance(), logical_timer).await;
    for result in results {
        assert!(matches!(result.unwrap().data, OutputData::AffectedRows(1)));
    }

    // Asserts the writes.
    assert_values(cluster.fe_instance()).await;

    // Triggers again.
    let err = region_migration_manager
        .submit_procedure(
            ProcedureContext::from_event_context(PersistentEventContext::new(
                TriggerReason::Manual,
            )),
            RegionMigrationProcedureTask::new(
                region_id,
                peer(from_peer_id),
                peer(to_peer_id),
                Duration::from_millis(1000),
                RegionMigrationTriggerReason::Manual,
            ),
        )
        .await
        .unwrap_err();
    assert!(matches!(err, error::Error::RegionMigrated { .. }));

    check_region_migration_events_system_table(
        cluster.fe_instance(),
        &procedure.unwrap().to_string(),
        region_id.as_u64(),
        from_peer_id,
        to_peer_id,
        None,
    )
    .await;
}

/// A naive metric table region migration test by SQL function
pub async fn test_metric_table_region_migration_by_sql(
    store_type: StorageType,
    endpoints: Vec<String>,
) {
    let (cluster, _guard) =
        build_kafka_cluster("test_region_migration", &store_type, endpoints, [1, 2, 3]).await;
    // Prepares test metric tables.
    let table_id = prepare_testing_metric_table(&cluster).await;
    let query_ctx = QueryContext::arc();

    // Inserts values
    run_sql(
        cluster.fe_instance(),
        r#"INSERT INTO t1 VALUES ('host1',0, 0), ('host2', 1, 1);"#,
        query_ctx.clone(),
    )
    .await
    .unwrap();

    run_sql(
        cluster.fe_instance(),
        r#"INSERT INTO t2 VALUES ('job1', 0, 0), ('job2', 1, 1);"#,
        query_ctx.clone(),
    )
    .await
    .unwrap();

    let distribution = find_region_distribution_by_sql(&cluster, "phy").await;
    assert_eq!(distribution.len(), 3, "{distribution:?}");
    let regions = distribution
        .values()
        .map(|roles| roles.leader_regions.len())
        .sum::<usize>();
    assert_eq!(regions, 16, "{distribution:?}");

    // Migrate the region that holds the rows of t1. Most of the other regions are empty.
    let instance = cluster.fe_instance();
    let find_table = async |name: &str| {
        instance
            .catalog_manager()
            .table(DEFAULT_CATALOG_NAME, DEFAULT_SCHEMA_NAME, name, None)
            .await
            .unwrap()
            .unwrap()
            .table_info()
    };
    let phy = find_table("phy").await;
    let (rule, _) = instance
        .partition_manager()
        .find_table_partition_rule(&phy)
        .await
        .unwrap();
    let t1_id = find_table("t1").await.table_id();
    let region_number = rule
        .find_region(&[Value::UInt32(t1_id), Value::UInt64(0)])
        .unwrap();
    let from_peer_id = *distribution
        .iter()
        .find(|(_, roles)| roles.leader_regions.contains(&region_number))
        .unwrap()
        .0;
    let to_peer_id = from_peer_id % 3 + 1;
    let region_id = RegionId::new(table_id, region_number);
    info!("Migrating region {region_id} from peer {from_peer_id} to peer {to_peer_id}");
    // Trigger region migration.
    let procedure_id =
        trigger_migration_by_sql(&cluster, region_id.as_u64(), from_peer_id, to_peer_id).await;

    info!("Started region procedure: {}!", procedure_id);

    // Waits condition by checking procedure state
    migration::wait_for_migration(
        cluster.fe_instance(),
        &procedure_id,
        Duration::from_secs(10),
    )
    .await;

    let distribution = find_region_distribution_by_sql(&cluster, "phy").await;
    assert!(
        distribution[&to_peer_id]
            .leader_regions
            .contains(&region_number),
        "{distribution:?}"
    );
    run_sql(
        cluster.fe_instance(),
        "INSERT INTO t1 VALUES ('host3', 2, 2)",
        query_ctx.clone(),
    )
    .await
    .unwrap();

    let result = cluster
        .frontend
        .instance
        .do_query("select * from t1 order by host desc", query_ctx.clone())
        .await
        .remove(0);

    let expected = "\
+-------+-------------------------+-----+
| host  | ts                      | val |
+-------+-------------------------+-----+
| host3 | 1970-01-01T00:00:00.002 | 2.0 |
| host2 | 1970-01-01T00:00:00.001 | 1.0 |
| host1 | 1970-01-01T00:00:00     | 0.0 |
+-------+-------------------------+-----+";
    check_output_stream(result.unwrap().data, expected).await;

    let result = cluster
        .frontend
        .instance
        .do_query("select * from t2 order by job desc", query_ctx)
        .await
        .remove(0);

    let expected = "\
+------+-------------------------+-----+
| job  | ts                      | val |
+------+-------------------------+-----+
| job2 | 1970-01-01T00:00:00.001 | 1.0 |
| job1 | 1970-01-01T00:00:00     | 0.0 |
+------+-------------------------+-----+";
    check_output_stream(result.unwrap().data, expected).await;

    check_region_migration_events_system_table(
        cluster.fe_instance(),
        &procedure_id,
        region_id.as_u64(),
        from_peer_id,
        to_peer_id,
        Some("greptime"),
    )
    .await;
}

/// A naive region migration test by SQL function.
pub async fn test_region_migration_by_sql(store_type: StorageType, endpoints: Vec<String>) {
    test_region_migration_by_sql_inner(store_type, endpoints, false).await;
}

/// A region migration test by SQL function with an offline source datanode.
pub async fn test_region_migration_with_offline_source_by_sql(
    store_type: StorageType,
    endpoints: Vec<String>,
) {
    test_region_migration_by_sql_inner(store_type, endpoints, true).await;
}

async fn test_region_migration_by_sql_inner(
    store_type: StorageType,
    endpoints: Vec<String>,
    simulate_offline_source: bool,
) {
    let (mut cluster, _guard) =
        build_kafka_cluster("test_region_migration", &store_type, endpoints, [1, 2, 3]).await;
    let table_metadata_manager = cluster.metasrv.table_metadata_manager().clone();
    let (actor_db, _actor_grpc_server) = setup_authenticated_grpc_database(
        cluster.fe_instance().clone(),
        PROCEDURE_ACTOR,
        PROCEDURE_ACTOR_PASSWORD,
    )
    .await;
    let mut logical_timer = 1685508715000;

    // Prepares test table.
    let table_id = prepare_testing_table(&cluster).await;

    // Inserts data
    let results = insert_values(cluster.fe_instance(), logical_timer).await;
    logical_timer += 1000;
    for result in results {
        assert!(matches!(result.unwrap().data, OutputData::AffectedRows(1)));
    }

    // The region distribution
    let mut distribution = find_region_distribution_by_sql(&cluster, TEST_TABLE_NAME).await;

    let old_distribution = distribution.clone();

    // Selecting target of region migration.
    let region_migration_manager = cluster.metasrv.region_migration_manager().clone();
    let (from_peer_id, from_regions) = distribution.pop_first().unwrap();
    info!(
        "Selecting from peer: {from_peer_id}, and regions: {:?}",
        from_regions
    );
    let (to_peer_id, to_regions) = distribution.pop_first().unwrap();
    info!(
        "Selecting to peer: {to_peer_id}, and regions: {:?}",
        to_regions
    );

    let region_id = RegionId::new(table_id, from_regions.leader_regions[0]);
    // Trigger region migration.
    let procedure_id =
        migration::migrate_region(&actor_db, region_id.as_u64(), from_peer_id, to_peer_id).await;

    info!("Started region procedure: {}!", procedure_id);

    // Waits condition by checking procedure state
    migration::wait_for_migration(
        cluster.fe_instance(),
        &procedure_id,
        Duration::from_secs(10),
    )
    .await;

    check_region_migration_events_system_table(
        cluster.fe_instance(),
        &procedure_id,
        region_id.as_u64(),
        from_peer_id,
        to_peer_id,
        Some(PROCEDURE_ACTOR),
    )
    .await;

    // Inserts more table.
    let results = insert_values(cluster.fe_instance(), logical_timer).await;
    for result in results {
        assert!(matches!(result.unwrap().data, OutputData::AffectedRows(1)));
    }

    // Asserts the writes.
    assert_values(cluster.fe_instance()).await;

    if simulate_offline_source {
        let mut expected_distribution =
            find_region_distribution(&table_metadata_manager, table_id).await;
        let (offline_from_peer_id, offline_region_number) = expected_distribution
            .iter()
            .find(|(peer_id, regions)| {
                **peer_id != from_peer_id
                    && **peer_id != to_peer_id
                    && !regions.leader_regions.is_empty()
            })
            .map(|(peer_id, regions)| (*peer_id, regions.leader_regions[0]))
            .unwrap();
        let offline_region_id = RegionId::new(table_id, offline_region_number);

        // Simulates scale-in: the source datanode stops and its lease disappears.
        cluster
            .datanode_instances
            .get_mut(&offline_from_peer_id)
            .unwrap()
            .shutdown()
            .await
            .unwrap();
        let source_lease_key: Vec<u8> = DatanodeLeaseKey {
            node_id: offline_from_peer_id,
        }
        .try_into()
        .unwrap();
        cluster
            .metasrv
            .in_memory()
            .batch_delete(BatchDeleteRequest {
                keys: vec![source_lease_key],
                prev_kv: false,
            })
            .await
            .unwrap();

        let offline_procedure_id = trigger_migration_by_sql(
            &cluster,
            offline_region_id.as_u64(),
            offline_from_peer_id,
            from_peer_id,
        )
        .await;
        migration::wait_for_migration(
            cluster.fe_instance(),
            &offline_procedure_id,
            default_distributed_time_constants().region_lease + Duration::from_secs(10),
        )
        .await;

        check_region_migration_events_system_table(
            cluster.fe_instance(),
            &offline_procedure_id,
            offline_region_id.as_u64(),
            offline_from_peer_id,
            from_peer_id,
            Some("greptime"),
        )
        .await;

        let remove_offline_source = {
            let source_regions = expected_distribution
                .get_mut(&offline_from_peer_id)
                .unwrap();
            source_regions
                .leader_regions
                .retain(|region_number| *region_number != offline_region_number);
            source_regions.leader_regions.is_empty() && source_regions.follower_regions.is_empty()
        };
        if remove_offline_source {
            expected_distribution.remove(&offline_from_peer_id);
        }
        let target_regions = expected_distribution.entry(from_peer_id).or_default();
        target_regions.add_leader_region(offline_region_number);
        target_regions.sort();

        let table_metadata_manager = table_metadata_manager.clone();
        wait_condition(
            Duration::from_secs(10),
            Box::pin(async move {
                loop {
                    let distribution =
                        find_region_distribution(&table_metadata_manager, table_id).await;
                    if distribution == expected_distribution {
                        break;
                    }
                    info!("Offline-source migration has unexpected distribution: {distribution:?}");
                    tokio::time::sleep(Duration::from_millis(200)).await;
                }
            }),
        )
        .await;

        assert_values(cluster.fe_instance()).await;
    }

    // Triggers again.
    let err = region_migration_manager
        .submit_procedure(
            ProcedureContext::from_event_context(PersistentEventContext::new(
                TriggerReason::Manual,
            )),
            RegionMigrationProcedureTask::new(
                region_id,
                peer(from_peer_id),
                peer(to_peer_id),
                Duration::from_millis(1000),
                RegionMigrationTriggerReason::Manual,
            ),
        )
        .await
        .unwrap_err();
    assert!(matches!(err, error::Error::RegionMigrated { .. }));

    let new_distribution = find_region_distribution_by_sql(&cluster, TEST_TABLE_NAME).await;

    assert_ne!(old_distribution, new_distribution);
}

/// A region migration test for a region server contains multiple regions of the table.
pub async fn test_region_migration_multiple_regions(
    store_type: StorageType,
    endpoints: Vec<String>,
) {
    let (cluster, _guard) = build_kafka_cluster(
        "test_region_migration_multiple_regions",
        &store_type,
        endpoints,
        [1, 2, 2],
    )
    .await;
    let mut logical_timer = 1685508715000;
    let table_metadata_manager = cluster.metasrv.table_metadata_manager().clone();

    // Prepares test table.
    let table_id = prepare_testing_table(&cluster).await;

    // Inserts data
    let results = insert_values(cluster.fe_instance(), logical_timer).await;
    logical_timer += 1000;
    for result in results {
        assert!(matches!(result.unwrap().data, OutputData::AffectedRows(1)));
    }

    // The region distribution
    let mut distribution = find_region_distribution(&table_metadata_manager, table_id).await;
    assert_eq!(distribution.len(), 2);

    // Selecting target of region migration.
    let region_migration_manager = cluster.metasrv.region_migration_manager();
    let (peer_1, peer_1_regions) = distribution.pop_first().unwrap();
    let (peer_2, peer_2_regions) = distribution.pop_first().unwrap();

    // Picks the peer only contains as from peer.
    let ((from_peer_id, from_regions), (to_peer_id, mut to_regions)) =
        if peer_1_regions.leader_regions.len() == 1 {
            ((peer_1, peer_1_regions), (peer_2, peer_2_regions))
        } else {
            ((peer_2, peer_2_regions), (peer_1, peer_1_regions))
        };

    info!(
        "Selecting from peer: {from_peer_id}, and regions: {:?}",
        from_regions
    );
    info!(
        "Selecting to peer: {to_peer_id}, and regions: {:?}",
        to_regions
    );

    let region_id = RegionId::new(table_id, from_regions.leader_regions[0]);
    // Trigger region migration.
    let procedure = region_migration_manager
        .submit_procedure(
            ProcedureContext::from_event_context(PersistentEventContext::new(
                TriggerReason::Manual,
            )),
            RegionMigrationProcedureTask::new(
                region_id,
                peer(from_peer_id),
                peer(to_peer_id),
                Duration::from_millis(1000),
                RegionMigrationTriggerReason::Manual,
            ),
        )
        .await
        .unwrap();
    info!("Started region procedure: {}!", procedure.unwrap());

    // Prepares expected region distribution.
    to_regions
        .leader_regions
        .extend(from_regions.leader_regions);
    to_regions
        .follower_regions
        .extend(from_regions.follower_regions);
    // Keeps asc order.
    to_regions.sort();
    distribution.insert(to_peer_id, to_regions);

    // Waits condition
    wait_condition(
        Duration::from_secs(10),
        Box::pin(async move {
            loop {
                let region_migration =
                    find_region_distribution(&table_metadata_manager, table_id).await;
                if region_migration == distribution {
                    info!("Found new distribution: {region_migration:?}");
                    break;
                } else {
                    info!("Found the unexpected distribution: {region_migration:?}, expected: {distribution:?}");
                    tokio::time::sleep(Duration::from_millis(200)).await;
                }
            }
        }),
    )
    .await;

    // Inserts more table.
    let results = insert_values(cluster.fe_instance(), logical_timer).await;
    for result in results {
        assert!(matches!(result.unwrap().data, OutputData::AffectedRows(1)));
    }

    check_region_migration_events_system_table(
        cluster.fe_instance(),
        &procedure.unwrap().to_string(),
        region_id.as_u64(),
        from_peer_id,
        to_peer_id,
        None,
    )
    .await;

    // Asserts the writes.
    assert_values(cluster.fe_instance()).await;

    // Triggers again.
    let err = region_migration_manager
        .submit_procedure(
            ProcedureContext::from_event_context(PersistentEventContext::new(
                TriggerReason::Manual,
            )),
            RegionMigrationProcedureTask::new(
                region_id,
                peer(from_peer_id),
                peer(to_peer_id),
                Duration::from_millis(1000),
                RegionMigrationTriggerReason::Manual,
            ),
        )
        .await
        .unwrap_err();
    assert!(matches!(err, error::Error::RegionMigrated { .. }));
}

/// A region migration test for a region server contains all regions of the table.
pub async fn test_region_migration_all_regions(store_type: StorageType, endpoints: Vec<String>) {
    let (cluster, _guard) = build_kafka_cluster(
        "test_region_migration_all_regions",
        &store_type,
        endpoints,
        [2, 2, 2],
    )
    .await;
    let mut logical_timer = 1685508715000;
    let table_metadata_manager = cluster.metasrv.table_metadata_manager().clone();

    // Prepares test table.
    let table_id = prepare_testing_table(&cluster).await;

    // Inserts data
    let results = insert_values(cluster.fe_instance(), logical_timer).await;
    logical_timer += 1000;
    for result in results {
        assert!(matches!(result.unwrap().data, OutputData::AffectedRows(1)));
    }

    // The region distribution
    let mut distribution = find_region_distribution(&table_metadata_manager, table_id).await;
    assert_eq!(distribution.len(), 1);

    // Selecting target of region migration.
    let region_migration_manager = cluster.metasrv.region_migration_manager();
    let (from_peer_id, mut from_regions) = distribution.pop_first().unwrap();
    let to_peer_id = 1;
    let mut to_regions = RegionRoleSet::default();
    info!(
        "Selecting from peer: {from_peer_id}, and regions: {:?}",
        from_regions
    );
    info!(
        "Selecting to peer: {to_peer_id}, and regions: {:?}",
        to_regions
    );

    let region_id = RegionId::new(table_id, from_regions.leader_regions[0]);
    // Trigger region migration.
    let procedure = region_migration_manager
        .submit_procedure(
            ProcedureContext::from_event_context(PersistentEventContext::new(
                TriggerReason::Manual,
            )),
            RegionMigrationProcedureTask::new(
                region_id,
                peer(from_peer_id),
                peer(to_peer_id),
                Duration::from_millis(1000),
                RegionMigrationTriggerReason::Manual,
            ),
        )
        .await
        .unwrap();
    info!("Started region procedure: {}!", procedure.unwrap());

    // Prepares expected region distribution.
    to_regions
        .leader_regions
        .push(from_regions.leader_regions.remove(0));
    // Keeps asc order.
    to_regions.sort();
    distribution.insert(to_peer_id, to_regions);
    distribution.insert(from_peer_id, from_regions);

    // Waits condition
    wait_condition(
        Duration::from_secs(10),
        Box::pin(async move {
            loop {
                let region_migration =
                    find_region_distribution(&table_metadata_manager, table_id).await;
                if region_migration == distribution {
                    info!("Found new distribution: {region_migration:?}");
                    break;
                } else {
                    info!("Found the unexpected distribution: {region_migration:?}, expected: {distribution:?}");
                    tokio::time::sleep(Duration::from_millis(200)).await;
                }
            }
        }),
    )
    .await;

    check_region_migration_events_system_table(
        cluster.fe_instance(),
        &procedure.unwrap().to_string(),
        region_id.as_u64(),
        from_peer_id,
        to_peer_id,
        None,
    )
    .await;

    // Inserts more table.
    let results = insert_values(cluster.fe_instance(), logical_timer).await;
    for result in results {
        assert!(matches!(result.unwrap().data, OutputData::AffectedRows(1)));
    }

    // Asserts the writes.
    assert_values(cluster.fe_instance()).await;

    // Triggers again.
    let err = region_migration_manager
        .submit_procedure(
            ProcedureContext::from_event_context(PersistentEventContext::new(
                TriggerReason::Manual,
            )),
            RegionMigrationProcedureTask::new(
                region_id,
                peer(from_peer_id),
                peer(to_peer_id),
                Duration::from_millis(1000),
                RegionMigrationTriggerReason::Manual,
            ),
        )
        .await
        .unwrap_err();
    assert!(matches!(err, error::Error::RegionMigrated { .. }));
}

pub async fn test_region_migration_incorrect_from_peer(
    store_type: StorageType,
    endpoints: Vec<String>,
) {
    let (cluster, _guard) = build_kafka_cluster(
        "test_region_migration_incorrect_from_peer",
        &store_type,
        endpoints,
        [1, 2, 3],
    )
    .await;
    let logical_timer = 1685508715000;
    let table_metadata_manager = cluster.metasrv.table_metadata_manager().clone();

    // Prepares test table.
    let table_id = prepare_testing_table(&cluster).await;

    // Inserts data
    let results = insert_values(cluster.fe_instance(), logical_timer).await;
    for result in results {
        assert!(matches!(result.unwrap().data, OutputData::AffectedRows(1)));
    }

    // The region distribution
    let distribution = find_region_distribution(&table_metadata_manager, table_id).await;
    assert_eq!(distribution.len(), 3);
    let region_migration_manager = cluster.metasrv.region_migration_manager();

    let region_id = RegionId::new(table_id, 1);

    // Trigger region migration.
    let err = region_migration_manager
        .submit_procedure(
            ProcedureContext::from_event_context(PersistentEventContext::new(
                TriggerReason::Manual,
            )),
            RegionMigrationProcedureTask::new(
                region_id,
                peer(5),
                peer(1),
                Duration::from_millis(1000),
                RegionMigrationTriggerReason::Manual,
            ),
        )
        .await
        .unwrap_err();

    assert!(matches!(
        err,
        meta_srv::error::Error::LeaderPeerChanged { .. }
    ));
}

pub async fn test_region_migration_incorrect_region_id(
    store_type: StorageType,
    endpoints: Vec<String>,
) {
    let (cluster, _guard) = build_kafka_cluster(
        "test_region_migration_incorrect_region_id",
        &store_type,
        endpoints,
        [1, 2, 3],
    )
    .await;
    let logical_timer = 1685508715000;
    let table_metadata_manager = cluster.metasrv.table_metadata_manager().clone();

    // Prepares test table.
    let table_id = prepare_testing_table(&cluster).await;

    // Inserts data
    let results = insert_values(cluster.fe_instance(), logical_timer).await;
    for result in results {
        assert!(matches!(result.unwrap().data, OutputData::AffectedRows(1)));
    }

    // The region distribution
    let distribution = find_region_distribution(&table_metadata_manager, table_id).await;
    assert_eq!(distribution.len(), 3);
    let region_migration_manager = cluster.metasrv.region_migration_manager();

    let region_id = RegionId::new(table_id, 5);

    // Trigger region migration.
    let err = region_migration_manager
        .submit_procedure(
            ProcedureContext::from_event_context(PersistentEventContext::new(
                TriggerReason::Manual,
            )),
            RegionMigrationProcedureTask::new(
                region_id,
                peer(2),
                peer(1),
                Duration::from_millis(1000),
                RegionMigrationTriggerReason::Manual,
            ),
        )
        .await
        .unwrap_err();

    assert!(matches!(
        err,
        meta_srv::error::Error::RegionRouteNotFound { .. }
    ));
}

/// Migrates a region while writers keep inserting rows, then checks that the new leader
/// has every acknowledged row.
pub async fn test_region_migration_with_live_writes(
    store_type: StorageType,
    endpoints: Vec<String>,
) {
    const WRITERS: usize = 4;
    let (cluster, _guard) = build_kafka_cluster(
        "test_region_migration_with_live_writes",
        &store_type,
        endpoints,
        [1, 2, 3],
    )
    .await;
    let table_metadata_manager = cluster.metasrv.table_metadata_manager().clone();
    let instance = cluster.fe_instance().clone();

    run_sql(
        &instance,
        "CREATE TABLE live_writes (row_id BIGINT PRIMARY KEY, ts TIMESTAMP TIME INDEX)",
        QueryContext::arc(),
    )
    .await
    .unwrap();
    let table = instance
        .catalog_manager()
        .table(
            DEFAULT_CATALOG_NAME,
            DEFAULT_SCHEMA_NAME,
            "live_writes",
            None,
        )
        .await
        .unwrap()
        .unwrap();
    let table_id = table.table_info().table_id();
    let (from_peer_id, from_regions) = find_region_distribution(&table_metadata_manager, table_id)
        .await
        .pop_first()
        .unwrap();
    let region_id = RegionId::new(table_id, from_regions.leader_regions[0]);
    let to_peer_id = *cluster
        .datanode_instances
        .keys()
        .filter(|id| **id != from_peer_id)
        .min()
        .unwrap();

    let stop = Arc::new(AtomicBool::new(false));
    let (ready_tx, mut ready_rx) = tokio::sync::mpsc::unbounded_channel();
    // Dropping the set on a failure aborts the writers before the cluster is torn down.
    let mut writers = JoinSet::new();
    for writer in 0..WRITERS {
        let (instance, stop, ready_tx) = (instance.clone(), stop.clone(), ready_tx.clone());
        writers.spawn(async move {
            let mut acked = Vec::new();
            let mut id = writer as i64;
            while !stop.load(Ordering::Relaxed) {
                let sql = format!("INSERT INTO live_writes VALUES ({id}, {id})");
                let start = current_time_millis();
                let result = instance.do_query(&sql, QueryContext::arc()).await.remove(0);
                let end = current_time_millis();
                match result {
                    Ok(output) => {
                        assert!(
                            matches!(output.data, OutputData::AffectedRows(1)),
                            "writer {writer}: inserting id {id} did not affect one row"
                        );
                        if acked.is_empty() {
                            ready_tx.send(writer).unwrap();
                        }
                        acked.push((id, start, end));
                    }
                    Err(err) => {
                        assert!(
                            matches!(
                                err.status_code(),
                                StatusCode::RegionNotFound
                                    | StatusCode::RegionNotReady
                                    | StatusCode::RegionReadonly
                                    | StatusCode::RegionBusy
                            ) || err.is_retryable(),
                            "writer {writer}: unexpected error inserting id {id}: {err:?}"
                        );
                    }
                }
                id += WRITERS as i64;
            }
            acked
        });
    }
    let mut ready = Vec::new();
    tokio::time::timeout(Duration::from_secs(30), async {
        while ready.len() < WRITERS {
            tokio::select! {
                Some(writer) = ready_rx.recv() => ready.push(writer),
                Some(exited) = writers.join_next() => {
                    panic!("a writer exited before every writer was ready: {exited:?}")
                }
            }
        }
    })
    .await
    .unwrap_or_else(|_| panic!("only writers {ready:?} had an insert acknowledged within 30s"));

    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    let procedure_id = tokio::time::timeout_at(
        deadline,
        trigger_migration_by_sql(&cluster, region_id.as_u64(), from_peer_id, to_peer_id),
    )
    .await
    .expect("submitting the migration timed out");
    let (procedure_start, procedure_end) = tokio::time::timeout_at(deadline, async {
        loop {
            let procedure = cluster
                .metasrv
                .procedure_manager()
                .list_procedures()
                .await
                .unwrap()
                .into_iter()
                .find(|procedure| procedure.id.to_string() == procedure_id)
                .unwrap();
            let state = &procedure.state;
            assert!(
                !state.is_failed() && !state.is_poisoned(),
                "migration {procedure_id} failed: {:?}",
                state.error()
            );
            // The runner reports Done before it stamps the end time.
            if state.is_done() && procedure.end_time_ms != 0 {
                return (procedure.start_time_ms, procedure.end_time_ms);
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("migration {procedure_id} did not finish within 30s"));
    stop.store(true, Ordering::Relaxed);

    // Every acknowledged id. Writers own disjoint id sequences, so its size is the count.
    let mut expected = HashSet::new();
    let mut overlapping = 0;
    tokio::time::timeout(Duration::from_secs(30), async {
        while let Some(joined) = writers.join_next().await {
            let writer_acked = joined.unwrap();
            // The procedure and the writers read the same millisecond clock. Strict
            // comparisons keep an insert that shares only a boundary millisecond from counting.
            overlapping += writer_acked
                .iter()
                .filter(|(_, start, end)| *start < procedure_end && *end > procedure_start)
                .count();
            expected.extend(writer_acked.into_iter().map(|(id, _, _)| id));
        }
    })
    .await
    .expect("writers did not stop within 30s after the migration");
    let acked = expected.len();
    info!(
        "Migrated {region_id} from {from_peer_id} to {to_peer_id}, procedure ran {} ms; acked inserts overlapping it: {overlapping}; writers got {acked} acked inserts",
        procedure_end - procedure_start
    );
    assert!(
        overlapping > 0,
        "no acknowledged insert overlapped the migration procedure"
    );

    assert_eq!(
        find_region_distribution(&table_metadata_manager, table_id).await,
        RegionDistribution::from([(to_peer_id, from_regions)])
    );
    let target = cluster.datanode_instances[&to_peer_id]
        .region_server()
        .mito_engine()
        .unwrap();
    assert_eq!(target.role(region_id), Some(RegionRole::Leader));

    // -1 is outside every writer's sequence, so no earlier attempt can have written it.
    let output = run_sql(
        &instance,
        "INSERT INTO live_writes VALUES (-1, 0)",
        QueryContext::arc(),
    )
    .await
    .unwrap();
    assert!(matches!(output.data, OutputData::AffectedRows(1)));
    expected.insert(-1);

    // Scans the target's engine directly, so the check does not depend on the frontend's
    // route cache. The frontend insert above must have landed there too.
    let mut stream = target
        .scan_to_stream(region_id, ScanRequest::default())
        .await
        .unwrap();
    while let Some(batch) = stream.next().await {
        let batch = batch.unwrap();
        let ids = batch
            .column_by_name("row_id")
            .unwrap()
            .as_primitive::<Int64Type>();
        for id in ids.iter() {
            expected.remove(&id.expect("row_id is null"));
        }
    }
    assert!(
        expected.is_empty(),
        "acknowledged ids missing on the target: {expected:?}"
    );
}

struct ConstNodeSelector {
    peers: Vec<Peer>,
}

impl ConstNodeSelector {
    fn new(peers: Vec<Peer>) -> Self {
        Self { peers }
    }
}

#[async_trait::async_trait]
impl Selector for ConstNodeSelector {
    type Context = SelectorContext;
    type Output = Vec<Peer>;

    async fn select(
        &self,
        _ctx: &Self::Context,
        opts: SelectorOptions<'_>,
    ) -> MetaResult<Self::Output> {
        // Like the real selectors, reuse peers when there are more regions than datanodes.
        Ok(self
            .peers
            .iter()
            .cycle()
            .take(opts.min_required_items())
            .cloned()
            .collect())
    }
}

fn peer(id: u64) -> Peer {
    Peer {
        id,
        addr: PEER_PLACEHOLDER_ADDR.to_string(),
    }
}

/// Starts a 5-datanode cluster on Kafka WAL whose metasrv places new regions on `region_peers`.
async fn build_kafka_cluster(
    name: &str,
    store_type: &StorageType,
    endpoints: Vec<String>,
    region_peers: [u64; 3],
) -> (GreptimeDbCluster, TempDirGuard) {
    let (store_config, guard) = get_test_store_config(store_type);
    let home_dir = create_temp_dir(&format!("{name}_data_home"));
    let selector = Arc::new(ConstNodeSelector::new(
        region_peers.into_iter().map(peer).collect(),
    ));
    let cluster = GreptimeDbClusterBuilder::new(name)
        .await
        .with_datanodes(5)
        .with_store_config(store_config)
        .with_datanode_wal_config(DatanodeWalConfig::Kafka(DatanodeKafkaConfig {
            connection: KafkaConnectionConfig {
                broker_endpoints: endpoints.clone(),
                ..Default::default()
            },
            ..Default::default()
        }))
        .with_metasrv_wal_config(MetasrvWalConfig::Kafka(MetasrvKafkaConfig {
            connection: KafkaConnectionConfig {
                broker_endpoints: endpoints,
                ..Default::default()
            },
            kafka_topic: KafkaTopicConfig {
                num_topics: 3,
                topic_name_prefix: Uuid::new_v4().to_string(),
                ..Default::default()
            },
            ..Default::default()
        }))
        .with_shared_home_dir(Arc::new(home_dir))
        .with_meta_selector(selector)
        .build(true)
        .await;
    (cluster, guard)
}

async fn wait_condition(timeout: Duration, condition: BoxFuture<'static, ()>) {
    tokio::time::timeout(timeout, condition).await.unwrap();
}

async fn assert_values(instance: &Arc<Instance>) {
    let query_ctx = QueryContext::arc();

    let result = instance
        .do_query(
            &format!("select * from {TEST_TABLE_NAME} order by i, ts"),
            query_ctx,
        )
        .await
        .remove(0);

    let expected = "\
+----+---------------------+
| i  | ts                  |
+----+---------------------+
| 5  | 2023-05-31T04:51:55 |
| 5  | 2023-05-31T04:51:56 |
| 15 | 2023-05-31T04:51:55 |
| 15 | 2023-05-31T04:51:56 |
| 55 | 2023-05-31T04:51:55 |
| 55 | 2023-05-31T04:51:56 |
+----+---------------------+";
    check_output_stream(result.unwrap().data, expected).await;
}

async fn prepare_testing_metric_table(cluster: &GreptimeDbCluster) -> TableId {
    let sql = r#"CREATE TABLE phy (ts timestamp time index, val double) engine=metric with ("physical_metric_table" = "");"#;
    let mut result = cluster
        .frontend
        .instance
        .do_query(sql, QueryContext::arc())
        .await;
    let output = result.remove(0).unwrap();
    assert!(matches!(output.data, OutputData::AffectedRows(0)));

    let sql = r#"CREATE TABLE t1 (ts timestamp time index, val double, host string primary key) engine = metric with ("on_physical_table" = "phy");"#;
    let mut result = cluster
        .frontend
        .instance
        .do_query(sql, QueryContext::arc())
        .await;
    let output = result.remove(0).unwrap();
    assert!(matches!(output.data, OutputData::AffectedRows(0)));

    let sql = r#"CREATE TABLE t2 (ts timestamp time index, job string primary key, val double) engine = metric with ("on_physical_table" = "phy");"#;
    let mut result = cluster
        .frontend
        .instance
        .do_query(sql, QueryContext::arc())
        .await;
    let output = result.remove(0).unwrap();
    assert!(matches!(output.data, OutputData::AffectedRows(0)));

    let table = cluster
        .frontend
        .instance
        .catalog_manager()
        .table(DEFAULT_CATALOG_NAME, DEFAULT_SCHEMA_NAME, "phy", None)
        .await
        .unwrap()
        .unwrap();
    table.table_info().table_id()
}

async fn prepare_testing_table(cluster: &GreptimeDbCluster) -> TableId {
    let sql = format!(
        r"
    CREATE TABLE {TEST_TABLE_NAME} (
        i INT PRIMARY KEY,
        ts TIMESTAMP TIME INDEX,
    ) PARTITION ON COLUMNS (i) (
        i <= 10,
        i > 10 AND i <= 50,
        i > 50
    )"
    );
    let mut result = cluster
        .frontend
        .instance
        .do_query(&sql, QueryContext::arc())
        .await;
    let output = result.remove(0).unwrap();
    assert!(matches!(output.data, OutputData::AffectedRows(0)));

    let table = cluster
        .frontend
        .instance
        .catalog_manager()
        .table(
            DEFAULT_CATALOG_NAME,
            DEFAULT_SCHEMA_NAME,
            TEST_TABLE_NAME,
            None,
        )
        .await
        .unwrap()
        .unwrap();
    table.table_info().table_id()
}

async fn find_region_distribution(
    table_metadata_manager: &TableMetadataManagerRef,
    table_id: TableId,
) -> RegionDistribution {
    table_metadata_manager
        .table_route_manager()
        .get_region_distribution(table_id)
        .await
        .unwrap()
        .unwrap()
}

/// Find region distribution by SQL query
async fn find_region_distribution_by_sql(
    cluster: &GreptimeDbCluster,
    table: &str,
) -> RegionDistribution {
    let query_ctx = QueryContext::arc();

    let OutputData::Stream(stream) = run_sql(
        cluster.fe_instance(),
        &format!(
            r#"select b.peer_id as datanode_id,
                           a.greptime_partition_id as region_id
                    from information_schema.partitions a left join information_schema.region_peers b
                    on a.greptime_partition_id = b.region_id
                    where a.table_name='{table}' order by datanode_id asc"#
        ),
        query_ctx.clone(),
    )
    .await
    .unwrap()
    .data
    else {
        unreachable!();
    };

    let recordbatches = RecordBatches::try_collect(stream).await.unwrap();

    info!("SQL result:\n {}", recordbatches.pretty_print().unwrap());

    let mut distribution = RegionDistribution::new();

    for batch in recordbatches.take() {
        let column = batch.column_by_name("datanode_id").unwrap();
        let datanode_ids = column.as_primitive::<UInt64Type>();
        let column = batch.column_by_name("region_id").unwrap();
        let region_ids = column.as_primitive::<UInt64Type>();

        for (datanode_id, region_id) in datanode_ids.iter().zip(region_ids.iter()) {
            let (Some(datanode_id), Some(region_id)) = (datanode_id, region_id) else {
                unreachable!();
            };

            let region_id = RegionId::from_u64(region_id);
            distribution
                .entry(datanode_id)
                .or_default()
                .add_leader_region(region_id.region_number());
        }
    }

    distribution
}

/// Trigger the region migration by SQL, returns the procedure id if success.
async fn trigger_migration_by_sql(
    cluster: &GreptimeDbCluster,
    region_id: u64,
    from_peer_id: u64,
    to_peer_id: u64,
) -> String {
    let OutputData::RecordBatches(recordbatches) = run_sql(
        cluster.fe_instance(),
        &format!("admin migrate_region({region_id}, {from_peer_id}, {to_peer_id})"),
        QueryContext::arc(),
    )
    .await
    .unwrap()
    .data
    else {
        unreachable!();
    };

    info!("SQL result:\n {}", recordbatches.pretty_print().unwrap());

    let record_batch = &recordbatches.take()[0];
    let column = record_batch.column(0);
    let column = column.as_string::<i32>();
    column.value(0).to_string()
}

/// Query procedure state by SQL.
async fn insert_values(instance: &Arc<Instance>, ts: u64) -> Vec<ServerResult<Output>> {
    let query_ctx = QueryContext::arc();

    let mut results = Vec::new();
    for range in [5, 15, 55] {
        let result = run_sql(
            instance,
            &format!("INSERT INTO {TEST_TABLE_NAME} VALUES ({},{})", range, ts),
            query_ctx.clone(),
        )
        .await;
        results.push(result);
    }

    results
}

async fn run_sql(
    instance: &Arc<Instance>,
    sql: &str,
    query_ctx: QueryContextRef,
) -> ServerResult<Output> {
    info!("Run SQL: {sql}");
    instance.do_query(sql, query_ctx).await.remove(0)
}

enum RegionMigrationEvents {
    Actor,
    ProcedureId,
    Timestamp,
    ProcedureState,
    Schema,
    Table,
    EventType,
    RegionMigrationTriggerReason,
    RegionId,
    SrcNodeId,
    DstNodeId,
}

impl Iden for RegionMigrationEvents {
    fn unquoted(&self, s: &mut dyn std::fmt::Write) {
        write!(
            s,
            "{}",
            match self {
                Self::Actor => ACTOR_COLUMN.name(),
                Self::ProcedureId => EVENTS_TABLE_PROCEDURE_ID_COLUMN_NAME,
                Self::Timestamp => EVENTS_TABLE_TIMESTAMP_COLUMN_NAME,
                Self::ProcedureState => EVENTS_TABLE_PROCEDURE_STATE_COLUMN_NAME,
                Self::Schema => DEFAULT_PRIVATE_SCHEMA_NAME,
                Self::Table => DEFAULT_EVENTS_TABLE_NAME,
                Self::EventType => EVENTS_TABLE_TYPE_COLUMN_NAME,
                Self::RegionMigrationTriggerReason => REGION_MIGRATION_TRIGGER_REASON_COLUMN.name(),
                Self::RegionId => REGION_ID_COLUMN.name(),
                Self::SrcNodeId => REGION_MIGRATION_SRC_NODE_ID_COLUMN.name(),
                Self::DstNodeId => REGION_MIGRATION_DST_NODE_ID_COLUMN.name(),
            }
        )
        .unwrap();
    }
}

async fn check_region_migration_events_system_table(
    fe_instance: &Arc<Instance>,
    procedure_id: &str,
    region_id: u64,
    from_peer_id: u64,
    to_peer_id: u64,
    actor: Option<&str>,
) {
    // Sleep enough time to ensure the event is recorded.
    tokio::time::sleep(DEFAULT_FLUSH_INTERVAL_SECONDS * 2).await;

    // The query is equivalent to the following SQL:
    //   SELECT region_migration_trigger_reason, procedure_state,
    //          json_get_string(procedure_trigger, 'type') AS procedure_trigger
    //   FROM greptime_private.events WHERE
    //       type = 'region_migration' AND
    //       procedure_id = '${procedure_id}' AND
    //       table_id = ${table_id} AND
    //       region_id = ${region_id} AND
    //       region_migration_src_node_id = ${from_peer_id} AND
    //       region_migration_dst_node_id = ${to_peer_id}
    //       ORDER BY timestamp ASC
    let mut query = Query::select();
    query
        .column(RegionMigrationEvents::RegionMigrationTriggerReason)
        .column(RegionMigrationEvents::ProcedureState)
        .expr_as(
            Expr::cust("json_get_string(procedure_trigger, 'type')"),
            Alias::new("procedure_trigger"),
        )
        .expr_as(
            Expr::cust("json_to_string(event_context)"),
            Alias::new("event_context"),
        )
        .from((RegionMigrationEvents::Schema, RegionMigrationEvents::Table))
        .and_where(Expr::col(RegionMigrationEvents::EventType).eq(REGION_MIGRATION_EVENT_TYPE))
        .and_where(Expr::col(RegionMigrationEvents::ProcedureId).eq(procedure_id))
        .and_where(Expr::col(RegionMigrationEvents::RegionId).eq(region_id))
        .and_where(Expr::col(RegionMigrationEvents::SrcNodeId).eq(from_peer_id))
        .and_where(Expr::col(RegionMigrationEvents::DstNodeId).eq(to_peer_id));
    if let Some(actor) = actor {
        query.and_where(Expr::col(RegionMigrationEvents::Actor).eq(actor));
    } else {
        query.and_where(Expr::col(RegionMigrationEvents::Actor).is_null());
    }
    let query = query
        .order_by(RegionMigrationEvents::Timestamp, Order::Asc)
        .to_string(PostgresQueryBuilder);

    let result = fe_instance
        .do_query(&query, QueryContext::arc())
        .await
        .remove(0);

    let expected = if actor == Some(PROCEDURE_ACTOR) {
        "\
+---------------------------------+-----------------+-------------------+---------------------------------------+
| region_migration_trigger_reason | procedure_state | procedure_trigger | event_context                         |
+---------------------------------+-----------------+-------------------+---------------------------------------+
| Manual                          | Running         | Submitted         | {\"protocol\":\"grpc\",\"reason\":\"manual\"} |
| Manual                          | Done            | Succeeded         |                                       |
+---------------------------------+-----------------+-------------------+---------------------------------------+"
    } else {
        "\
+---------------------------------+-----------------+-------------------+---------------------+
| region_migration_trigger_reason | procedure_state | procedure_trigger | event_context       |
+---------------------------------+-----------------+-------------------+---------------------+
| Manual                          | Running         | Submitted         | {\"reason\":\"manual\"} |
| Manual                          | Done            | Succeeded         |                     |
+---------------------------------+-----------------+-------------------+---------------------+"
    };
    check_output_stream(result.unwrap().data, expected).await;
}
