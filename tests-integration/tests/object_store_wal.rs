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

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use common_meta::dropped_table_gc::clean_up_all_dropped_tables;
use common_meta::key::runtime_switch::RuntimeSwitchManager;
use common_procedure::options::ProcedureConfig;
use common_query::Output;
use common_wal::config::DatanodeWalConfig;
use common_wal::config::object_store::ObjectStoreWalConfig;
use frontend::instance::Instance;
use object_store::ObjectStore;
use object_store::config::ObjectStoreConfig;
use object_store::services::{Fs, S3};
use servers::query_handler::sql::SqlQueryHandler;
use session::context::QueryContext;
use store_api::path_utils::table_dir;
use store_api::region_request::{RegionCloseRequest, RegionRequest};
use store_api::storage::RegionId;
use tests_integration::standalone::{GreptimeDbStandalone, GreptimeDbStandaloneBuilder};
use tests_integration::test_util::{StorageType, disabled_event_recorder_options};

/// The root the store derives its node prefix from.
const WAL_ROOT: &str = "cluster-a/wal";
const BATCHES: usize = 5;
const ROWS_PER_BATCH: usize = 4;
const CREATE_TABLE: &str = "CREATE TABLE cpu (
    hostname STRING PRIMARY KEY,
    usage_user DOUBLE,
    ts TIMESTAMP TIME INDEX
)";
const QUERY: &str = "SELECT hostname, usage_user, ts FROM cpu ORDER BY ts";

async fn execute_sql(instance: &Instance, sql: &str) -> Output {
    SqlQueryHandler::do_query(instance, sql, QueryContext::arc())
        .await
        .remove(0)
        .unwrap()
}

async fn query_rows(standalone: &GreptimeDbStandalone) -> String {
    execute_sql(standalone.fe_instance(), QUERY)
        .await
        .data
        .pretty_print()
        .await
}

/// Returns the number of WAL objects under [`WAL_ROOT`] of the default store.
async fn count_wal_objects(standalone: &GreptimeDbStandalone) -> usize {
    let store = match &standalone.opts.storage.store {
        ObjectStoreConfig::File(_) => {
            ObjectStore::new(Fs::default().root(&standalone.opts.storage.data_home)).unwrap()
        }
        ObjectStoreConfig::S3(s3) => ObjectStore::new(S3::from(&s3.connection)).unwrap(),
        other => panic!("unexpected store {other:?}"),
    };
    store
        .list_with(&format!("{WAL_ROOT}/"))
        .recursive(true)
        .await
        .unwrap()
        .into_iter()
        .filter(|entry| entry.metadata().is_file())
        .count()
}

/// Waits until collection leaves `expected` WAL objects under [`WAL_ROOT`].
async fn wait_for_wal_objects(standalone: &GreptimeDbStandalone, expected: usize) {
    let collected = async {
        while count_wal_objects(standalone).await != expected {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    };
    tokio::time::timeout(Duration::from_secs(30), collected)
        .await
        .unwrap_or_else(|_| panic!("expected {expected} WAL objects after collection"));
}

/// Stops the procedure manager, the region server and the WAL of the
/// instance.
async fn shutdown(standalone: &mut GreptimeDbStandalone) {
    standalone.procedure_manager.stop().await.unwrap();
    standalone.datanode.shutdown().await.unwrap();
}

/// Shuts the instance down and builds it again on its metadata, data home and
/// object store, like a process restart.
async fn restart(
    builder: &GreptimeDbStandaloneBuilder,
    mut standalone: GreptimeDbStandalone,
) -> GreptimeDbStandalone {
    shutdown(&mut standalone).await;
    let GreptimeDbStandalone {
        opts,
        guard,
        kv_backend,
        ..
    } = standalone;

    let (procedure_manager, event_recorder_handle) =
        standalone::build_procedure_manager(kv_backend.clone(), ProcedureConfig::default());
    builder
        .build_with(
            kv_backend,
            guard,
            opts,
            procedure_manager,
            event_recorder_handle,
            true,
        )
        .await
}

/// Writes batches that land in separate WAL objects, restarts before and
/// after a flush, and checks that the rows survive both restarts and that the
/// flush lets collection delete every earlier object.
async fn run_restarts_on_object_store_wal(store_type: StorageType) {
    common_telemetry::init_default_ut_logging();
    let wal_config = ObjectStoreWalConfig {
        prefix: WAL_ROOT.to_string(),
        ..Default::default()
    };
    let builder = GreptimeDbStandaloneBuilder::new("object_store_wal")
        .with_default_store_type(store_type)
        .with_datanode_wal_config(DatanodeWalConfig::ObjectStore(wal_config))
        .with_event_recorder_options(disabled_event_recorder_options());
    let standalone = builder.build().await;

    execute_sql(standalone.fe_instance(), CREATE_TABLE).await;
    // Every insert returns once its entries are durable, so the batches land
    // in separate WAL objects after the object that started the epoch.
    for batch in 0..BATCHES {
        insert_batch(&standalone, "cpu", batch).await;
    }
    let expected = query_rows(&standalone).await;
    assert_eq!(BATCHES * ROWS_PER_BATCH + 4, expected.lines().count());
    // The region has no watermark, so its first object holds the boundary
    // and only the object that started the epoch is collected.
    wait_for_wal_objects(&standalone, BATCHES).await;
    let objects = BATCHES;
    // No Raft Engine log store is created as a fallback.
    assert!(
        !Path::new(&standalone.opts.storage.data_home)
            .join("wal")
            .exists()
    );

    // Nothing was flushed, so the rows come back from the WAL alone; the
    // reopened store starts its epoch with another object.
    let standalone = restart(&builder, standalone).await;
    assert_eq!(expected, query_rows(&standalone).await);
    assert!(count_wal_objects(&standalone).await > objects);

    // After the flush the next object carries a reclaim boundary past every
    // earlier object, so collection leaves that object alone. The flushed
    // rows come back from the SST files and the last batch from the WAL.
    execute_sql(standalone.fe_instance(), "ADMIN FLUSH_TABLE('cpu')").await;
    insert_batch(&standalone, "cpu", BATCHES).await;
    wait_for_wal_objects(&standalone, 1).await;
    let expected = query_rows(&standalone).await;
    let mut standalone = restart(&builder, standalone).await;
    assert_eq!(expected, query_rows(&standalone).await);
    shutdown(&mut standalone).await;
}

/// Inserts the rows of `batch` into `table`, which may name the columns. They land in one WAL
/// object.
async fn insert_batch(standalone: &GreptimeDbStandalone, table: &str, batch: usize) {
    let values = (0..ROWS_PER_BATCH)
        .map(|row| {
            let i = batch * ROWS_PER_BATCH + row;
            format!(
                "('host_{i}', {i}.0, {})",
                1_686_567_600_000 + i as i64 * 1000
            )
        })
        .collect::<Vec<_>>()
        .join(", ");
    execute_sql(
        standalone.fe_instance(),
        &format!("INSERT INTO {table} VALUES {values}"),
    )
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn test_standalone_object_store_wal_survives_restarts_on_file() {
    run_restarts_on_object_store_wal(StorageType::File).await;
}

fn has_files(dir: &Path) -> bool {
    dir.exists()
        && std::fs::read_dir(dir).unwrap().any(|entry| {
            let entry = entry.unwrap();
            !entry.file_type().unwrap().is_dir() || has_files(&entry.path())
        })
}

/// Closes the only region of a table with [`BATCHES`] unflushed batches behind the back of the
/// metadata, as if it had failed to open or the process had restarted in the middle of a drop.
/// Then drops the table with `sql`, which leaves its files and WAL objects, and returns its
/// directory.
async fn drop_closed_table(
    standalone: &GreptimeDbStandalone,
    schema: &str,
    table_name: &str,
    sql: &str,
) -> PathBuf {
    let instance = standalone.fe_instance();
    let table = instance
        .catalog_manager()
        .table("greptime", schema, table_name, None)
        .await
        .unwrap()
        .unwrap();
    let table_id = table.table_info().table_id();
    standalone
        .datanode
        .region_server()
        .handle_request(
            RegionId::new(table_id, 0),
            RegionRequest::Close(RegionCloseRequest::default()),
        )
        .await
        .unwrap();
    let table_dir = Path::new(&standalone.opts.storage.data_home)
        .join(table_dir(&format!("greptime/{schema}"), table_id));
    execute_sql(instance, sql).await;
    table_dir
}

/// Checks that GC deletes the files and WAL objects of the only table that was dropped.
async fn clean_up_dropped_table(standalone: &GreptimeDbStandalone, table_dir: &Path) {
    assert!(has_files(table_dir), "{table_dir:?}");
    assert!(count_wal_objects(standalone).await >= BATCHES);
    let runtime_switch_manager = Arc::new(RuntimeSwitchManager::new(standalone.kv_backend.clone()));
    clean_up_all_dropped_tables(&standalone.ddl_manager, &runtime_switch_manager)
        .await
        .unwrap();
    assert!(!has_files(table_dir), "{table_dir:?}");
    // No region is left, so only the object that released the last one stays.
    wait_for_wal_objects(standalone, 1).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn test_gc_deletes_files_and_wal_of_dropped_table_with_closed_region() {
    common_telemetry::init_default_ut_logging();
    let wal_config = ObjectStoreWalConfig {
        prefix: WAL_ROOT.to_string(),
        ..Default::default()
    };
    let builder = GreptimeDbStandaloneBuilder::new("object_store_wal_drop_closed")
        .with_datanode_wal_config(DatanodeWalConfig::ObjectStore(wal_config))
        .with_event_recorder_options(disabled_event_recorder_options());
    let standalone = builder.build().await;
    execute_sql(standalone.fe_instance(), CREATE_TABLE).await;
    for batch in 0..BATCHES {
        insert_batch(&standalone, "cpu", batch).await;
    }
    let table_dir = drop_closed_table(&standalone, "public", "cpu", "DROP TABLE cpu").await;
    // No metadata makes the restarted instance open the region again.
    let mut standalone = restart(&builder, standalone).await;
    clean_up_dropped_table(&standalone, &table_dir).await;

    let instance = standalone.fe_instance().clone();
    execute_sql(&instance, "CREATE DATABASE db").await;
    let create_table = CREATE_TABLE.replace("cpu", "db.cpu");
    execute_sql(&instance, &create_table).await;
    for batch in 0..BATCHES {
        insert_batch(&standalone, "db.cpu", batch).await;
    }
    let table_dir = drop_closed_table(&standalone, "db", "cpu", "DROP DATABASE db").await;
    clean_up_dropped_table(&standalone, &table_dir).await;

    execute_sql(
        &instance,
        "CREATE TABLE phy (ts TIMESTAMP TIME INDEX, val DOUBLE) \
         ENGINE = metric WITH ('physical_metric_table' = '', 'metric_table_partitions' = '1')",
    )
    .await;
    execute_sql(
        &instance,
        "CREATE TABLE metric (hostname STRING PRIMARY KEY, val DOUBLE, ts TIMESTAMP TIME INDEX) \
         ENGINE = metric WITH ('on_physical_table' = 'phy')",
    )
    .await;
    for batch in 0..BATCHES {
        insert_batch(&standalone, "metric (hostname, val, ts)", batch).await;
    }
    execute_sql(&instance, "DROP TABLE metric").await;
    let table_dir = drop_closed_table(&standalone, "public", "phy", "DROP TABLE phy").await;
    clean_up_dropped_table(&standalone, &table_dir).await;
    shutdown(&mut standalone).await;
}

/// Runs against the S3 bucket of the `GT_S3_*` environment variables, so it
/// is skipped unless they are set.
#[tokio::test(flavor = "multi_thread")]
async fn test_standalone_object_store_wal_survives_restarts_on_s3() {
    if !StorageType::S3.test_on() {
        return;
    }
    run_restarts_on_object_store_wal(StorageType::S3).await;
}
