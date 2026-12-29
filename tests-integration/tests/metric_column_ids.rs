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
use std::time::Duration;

use api::v1::SemanticType;
use client::{DEFAULT_CATALOG_NAME, DEFAULT_SCHEMA_NAME};
use common_meta::DatanodeId;
use common_meta::ddl::alter_logical_tables::AlterLogicalTablesProcedure;
use common_meta::key::table_info::{TableInfoKey, TableInfoValue};
use common_meta::key::table_name::TableNameKey;
use common_meta::key::{MetadataKey, MetadataValue};
use common_meta::poison_key::table_poison_key;
use common_meta::reconciliation::ResolveStrategy;
use common_meta::rpc::store::PutRequest;
use common_meta::state_store::KvStateStore;
use common_procedure::store::poison_store::PoisonStore;
use common_procedure::{ProcedureState, watcher};
use datanode::datanode::Datanode;
use datatypes::prelude::ConcreteDataType;
use datatypes::schema::ColumnSchema;
use mito2::engine::MitoEngine;
use rstest::rstest;
use servers::query_handler::sql::SqlQueryHandler;
use session::context::QueryContext;
use store_api::metadata::ColumnMetadata;
use store_api::region_engine::RegionEngine;
use store_api::region_request::{AddColumn, AlterKind, RegionAlterRequest, RegionRequest};
use store_api::storage::{ColumnId, RegionId, TableId};
use table::metadata::TableInfo;
use tests_integration::cluster::{GreptimeDbCluster, GreptimeDbClusterBuilder};
use tests_integration::test_util::{execute_sql, try_execute_sql};

const CREATE_CPU: &str =
    "CREATE TABLE cpu (ts TIMESTAMP TIME INDEX, val DOUBLE, host STRING PRIMARY KEY)
    ENGINE=metric WITH (on_physical_table='phy')";
const ADD_AZ: &str = "ALTER TABLE cpu ADD COLUMN az STRING PRIMARY KEY";
const ADD_DC: &str = "ALTER TABLE cpu ADD COLUMN dc STRING PRIMARY KEY";

async fn table_id(cluster: &GreptimeDbCluster, name: &str) -> TableId {
    let key = TableNameKey::new(DEFAULT_CATALOG_NAME, DEFAULT_SCHEMA_NAME, name);
    cluster
        .metasrv
        .table_metadata_manager()
        .table_name_manager()
        .get(key)
        .await
        .unwrap()
        .unwrap()
        .table_id()
}

struct MetricTable {
    cluster: GreptimeDbCluster,
    id: TableId,
    builder: GreptimeDbClusterBuilder,
    regions: Vec<(DatanodeId, RegionId)>,
}

impl MetricTable {
    async fn new(name: &str) -> Self {
        let builder = GreptimeDbClusterBuilder::new(name).await.with_datanodes(2);
        let cluster = builder.build(false).await;
        execute_sql(
            cluster.fe_instance(),
            "CREATE TABLE phy (ts TIMESTAMP TIME INDEX, val DOUBLE, host STRING PRIMARY KEY)
            PARTITION ON COLUMNS (host) (host < 'm', host >= 'm')
            ENGINE=metric WITH (physical_metric_table='true')",
        )
        .await;
        let manager = cluster.metasrv.table_metadata_manager();
        let id = table_id(&cluster, "phy").await;
        let (_, route) = manager
            .table_route_manager()
            .get_physical_table_route(id)
            .await
            .unwrap();
        let routes = route.region_routes;
        assert_eq!(routes.len(), 2);
        assert_ne!(routes[0].leader_peer, routes[1].leader_peer);
        let regions = routes
            .into_iter()
            .map(|r| (r.leader_peer.unwrap().id, r.region.id))
            .collect();
        Self {
            builder,
            cluster,
            id,
            regions,
        }
    }

    async fn disconnect_second_leader(&mut self) -> Datanode {
        self.builder
            .disconnect_datanode(&mut self.cluster, self.regions[1].0)
            .await
    }

    async fn restart_second_leader(&mut self, mut dn: Datanode) {
        dn.shutdown().await.unwrap();
        drop(dn);
        self.builder
            .start_datanode(&mut self.cluster, self.regions[1].0)
            .await;
    }

    fn engine(&self, node: DatanodeId) -> MitoEngine {
        self.cluster.datanode_instances[&node]
            .region_server()
            .mito_engine()
            .unwrap()
    }

    async fn reconcile(&self) {
        let meta = &self.cluster.metasrv;
        let info = self.physical_table_info().await;
        let id = meta
            .reconciliation_manager()
            .reconcile_table(info.table_ref(), ResolveStrategy::UseLatest)
            .await
            .unwrap();
        watcher::wait(&mut meta.procedure_manager().procedure_watcher(id).unwrap())
            .await
            .unwrap();
    }

    async fn physical_table_info(&self) -> TableInfo {
        self.cluster
            .metasrv
            .table_metadata_manager()
            .table_info_manager()
            .get(self.id)
            .await
            .unwrap()
            .unwrap()
            .into_inner()
            .table_info
    }

    /// Models a pre-upgrade catalog whose column IDs have not been verified.
    async fn restore_legacy_catalog(&self, info: TableInfo) {
        let request = PutRequest::new()
            .with_key(TableInfoKey::new(self.id).to_bytes())
            .with_value(TableInfoValue::new(info).try_as_raw_value().unwrap());
        self.cluster
            .metasrv
            .table_metadata_manager()
            .kv_backend()
            .put(request)
            .await
            .unwrap();
    }

    /// Applies one side of an old ALTER without publishing it to the catalog.
    async fn add_tag(&self, index: usize, name: &str, column_id: ColumnId) {
        let (node, id) = self.regions[index];
        let column = AddColumn {
            column_metadata: ColumnMetadata {
                column_id,
                column_schema: ColumnSchema::new(name, ConcreteDataType::string_datatype(), true),
                semantic_type: SemanticType::Tag,
            },
            location: None,
        };
        self.engine(node)
            .handle_request(
                id,
                RegionRequest::Alter(RegionAlterRequest {
                    kind: AlterKind::AddColumns {
                        columns: vec![column],
                    },
                }),
            )
            .await
            .unwrap();
    }

    async fn mappings(&self, table_id: TableId) -> Vec<HashMap<String, ColumnId>> {
        let mut mappings = Vec::new();
        for &(node, id) in &self.regions {
            let server = self.cluster.datanode_instances[&node].region_server();
            let region = RegionId::new(table_id, id.region_number());
            let engine = server.find_engine(region).unwrap().unwrap();
            let metadata = engine.get_metadata(region).await.unwrap();
            mappings.push(
                metadata
                    .column_metadatas
                    .iter()
                    .map(|c| (c.column_schema.name.clone(), c.column_id))
                    .collect(),
            );
        }
        mappings
    }

    async fn assert_columns(&self, next: ColumnId, expected: &[(&str, ColumnId)]) {
        let info = self.physical_table_info().await;
        assert_eq!(info.meta.next_column_id, next);
        let ids = info.name_to_ids().unwrap();
        for &(name, id) in expected {
            assert_eq!(ids[name], id, "{name}");
        }
        for mapping in self.mappings(self.id).await {
            assert_eq!(mapping, ids);
        }
    }

    async fn assert_rejected(&self, sql: &str, reason: &str) {
        let before = self.mappings(self.id).await;
        let table_info = self.physical_table_info().await;
        let err = try_execute_sql(self.cluster.fe_instance(), sql)
            .await
            .unwrap_err();
        assert_eq!(self.mappings(self.id).await, before);
        assert_eq!(self.physical_table_info().await, table_info);
        assert!(
            common_error::root_source(&err)
                .unwrap_or(&err)
                .to_string()
                .contains(reason),
            "{err:?}"
        );
    }
}

#[rstest]
#[case::stale(2, 3)]
#[case::current(3, 3)]
#[case::gap(8, 8)]
#[tokio::test(flavor = "multi_thread")]
async fn test_create_logical_tables_with_unverified_column_ids(
    #[case] catalog_next_id: ColumnId,
    #[case] expected_first_new_id: ColumnId,
) {
    let table = MetricTable::new("unverified_column_ids").await;
    let mut info = table.physical_table_info().await;
    info.meta.next_column_id = catalog_next_id;
    table.restore_legacy_catalog(info).await;
    let fe = table.cluster.fe_instance();
    let sql = [("cpu", "rack"), ("mem", "site")].map(|(name, tag)| {
        format!(
            "CREATE TABLE {name} (ts TIMESTAMP TIME INDEX, val DOUBLE, host STRING,
        az STRING, {tag} STRING, PRIMARY KEY (host, az, {tag}))
        ENGINE=metric WITH (on_physical_table='phy')"
        )
    });
    fe.create_logical_tables(&sql.join(";"), QueryContext::arc())
        .await
        .unwrap();
    table
        .assert_columns(
            expected_first_new_id + 3,
            &[
                ("host", 2),
                ("az", expected_first_new_id),
                ("rack", expected_first_new_id + 1),
                ("site", expected_first_new_id + 2),
            ],
        )
        .await;
    for (name, tag, id) in [
        ("cpu", "rack", expected_first_new_id + 1),
        ("mem", "site", expected_first_new_id + 2),
    ] {
        for mapping in table.mappings(table_id(&table.cluster, name).await).await {
            assert_eq!(mapping["az"], expected_first_new_id);
            assert_eq!(mapping[tag], id);
        }
    }
    execute_sql(fe, ADD_DC).await;
    table
        .assert_columns(
            expected_first_new_id + 4,
            &[
                ("az", expected_first_new_id),
                ("dc", expected_first_new_id + 3),
            ],
        )
        .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn test_partial_alter_then_reconcile() {
    let table = MetricTable::new("partial_alter_then_reconcile").await;
    let fe = table.cluster.fe_instance();
    execute_sql(fe, CREATE_CPU).await;
    table
        .restore_legacy_catalog(table.physical_table_info().await)
        .await;
    table.add_tag(0, "az", 3).await;
    table
        .assert_rejected(ADD_DC, "Inconsistent physical regions")
        .await;
    table.reconcile().await;
    table.assert_columns(4, &[("az", 3)]).await;
    execute_sql(fe, ADD_DC).await;
    table.assert_columns(5, &[("az", 3), ("dc", 4)]).await;
}

#[rstest]
#[case::same_name("az", 4)]
#[case::same_id("rack", 3)]
#[tokio::test(flavor = "multi_thread")]
async fn test_divergent_mappings(#[case] name: &str, #[case] id: ColumnId) {
    let table = MetricTable::new("divergent_mappings").await;
    table.add_tag(0, "az", 3).await;
    table.add_tag(1, name, id).await;
    table
        .assert_rejected(CREATE_CPU, "Inconsistent physical regions")
        .await;
}

#[rstest]
#[case::create(CREATE_CPU, 3, 4)]
#[case::alter(ADD_DC, 3, 4)]
#[case::reserved_gap(ADD_DC, 8, 8)]
#[tokio::test(flavor = "multi_thread")]
async fn test_recover_missing_catalog_column(
    #[case] sql: &str,
    #[case] next: ColumnId,
    #[case] expected: ColumnId,
) {
    let table = MetricTable::new("recover_missing_catalog_column").await;
    let fe = table.cluster.fe_instance();
    if sql == ADD_DC {
        execute_sql(fe, CREATE_CPU).await;
    }
    let mut info = table.physical_table_info().await;
    info.meta.next_column_id = next;
    table.restore_legacy_catalog(info).await;
    // The old ALTER reached both leaders but stopped before catalog publication.
    for index in 0..table.regions.len() {
        table.add_tag(index, "az", 3).await;
    }
    execute_sql(fe, sql).await;
    if sql == CREATE_CPU {
        table.assert_columns(expected, &[("az", 3)]).await;
        execute_sql(fe, ADD_DC).await;
    }
    table
        .assert_columns(expected + 1, &[("az", 3), ("dc", expected)])
        .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn test_retry_partial_alter() {
    let mut table = MetricTable::new("retry_partial_alter").await;
    let fe = table.cluster.fe_instance().clone();
    execute_sql(&fe, CREATE_CPU).await;
    execute_sql(&fe, ADD_AZ).await;
    let (online, region) = table.regions[0];
    let dn = table.disconnect_second_leader().await;
    let alter = try_execute_sql(&fe, ADD_DC);
    let recover = async {
        let engine = table.engine(online);
        tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                let metadata = engine.get_metadata(region).await.unwrap();
                if let Some(dc) = metadata.column_by_name("dc") {
                    assert_eq!(dc.column_id, 4);
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
        assert_eq!(table.physical_table_info().await.meta.next_column_id, 4);
        table.restart_second_leader(dn).await;
    };
    let (result, ()) = tokio::join!(alter, recover);
    result.unwrap();
    table.assert_columns(5, &[("az", 3), ("dc", 4)]).await;
    execute_sql(&fe, "ALTER TABLE cpu ADD COLUMN rack STRING PRIMARY KEY").await;
    table.assert_columns(6, &[("dc", 4), ("rack", 5)]).await;
}

#[rstest]
#[case::manual_cleanup(false)]
#[case::reconciled(true)]
#[tokio::test(flavor = "multi_thread")]
async fn test_retry_exhaustion_blocks_following_ddl(#[case] reconcile: bool) {
    let mut table = MetricTable::new("retry_exhaustion").await;
    let fe = table.cluster.fe_instance().clone();
    execute_sql(&fe, CREATE_CPU).await;
    execute_sql(&fe, ADD_AZ).await;
    let dn = table.disconnect_second_leader().await;
    try_execute_sql(&fe, ADD_DC).await.unwrap_err();
    // The frontend reports the underlying connection error.
    let procedures = table
        .cluster
        .metasrv
        .procedure_manager()
        .list_procedures()
        .await
        .unwrap();
    assert!(
        procedures.iter().any(|p| {
            p.type_name == AlterLogicalTablesProcedure::TYPE_NAME
                && matches!(&p.state, ProcedureState::Failed { error }
                if matches!(error.as_ref(), common_procedure::Error::RetryTimesExceeded { .. }))
        }),
        "{procedures:?}"
    );
    table.restart_second_leader(dn).await;
    let ids = table.mappings(table.id).await;
    assert_eq!(ids[0]["dc"], 4);
    assert!(!ids[1].contains_key("dc"));
    assert_eq!(table.physical_table_info().await.meta.next_column_id, 4);
    let store = KvStateStore::new(
        table
            .cluster
            .metasrv
            .table_metadata_manager()
            .kv_backend()
            .clone(),
    );
    let key = table_poison_key(table.id).to_string();
    let token = store.get_poison(&key).await.unwrap().unwrap();
    let sql = "ALTER TABLE cpu ADD COLUMN rack STRING PRIMARY KEY";
    if reconcile {
        table.reconcile().await;
        table.assert_columns(5, &[("dc", 4)]).await;
        table.assert_rejected(sql, "poison").await;
    } else {
        // Simulate manual cleanup without first reconciling the regions.
        store.delete_poison(key, token).await.unwrap();
        table
            .assert_rejected(sql, "Inconsistent physical regions")
            .await;
    }
}

#[rstest]
#[case::alter(ADD_DC)]
#[case::create(
    "CREATE TABLE disk (ts TIMESTAMP TIME INDEX, val DOUBLE, host STRING, dc STRING,
    PRIMARY KEY (host, dc)) ENGINE=metric WITH (on_physical_table='phy')"
)]
#[tokio::test(flavor = "multi_thread")]
async fn test_partial_rejection_blocks_following_ddl(#[case] sql: &str) {
    let table = MetricTable::new("partial_rejection").await;
    let fe = table.cluster.fe_instance();
    execute_sql(fe, CREATE_CPU).await;
    execute_sql(fe, &CREATE_CPU.replace("cpu", "mem")).await;
    execute_sql(fe, ADD_AZ).await;
    // One leader rejects the assigned ID while its peer applies the request.
    table.add_tag(0, "rack", 4).await;
    let err = try_execute_sql(fe, sql).await.unwrap_err();
    assert!(
        common_error::root_source(&err)
            .unwrap_or(&err)
            .to_string()
            .contains("Conflicting physical column ID"),
        "{err:?}"
    );
    let ids = table.mappings(table.id).await;
    assert_eq!(ids[0]["rack"], 4);
    assert_eq!(ids[1]["dc"], 4);
    assert_eq!(table.physical_table_info().await.meta.next_column_id, 4);
    // Rollback forces the next DDL to recalibrate both leaders.
    table
        .assert_rejected(
            "ALTER TABLE mem ADD COLUMN site STRING PRIMARY KEY",
            "Inconsistent physical regions",
        )
        .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn test_catalog_id_mismatch() {
    let table = MetricTable::new("catalog_id_mismatch").await;
    execute_sql(table.cluster.fe_instance(), CREATE_CPU).await;
    let mut info = table.physical_table_info().await;
    let host = info.meta.schema.column_index_by_name("host").unwrap();
    info.meta.column_ids[host] = 7;
    table.restore_legacy_catalog(info).await;
    table
        .assert_rejected(ADD_DC, "differs from the catalog")
        .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn test_unsubmitted_alter_releases_poison() {
    let mut table = MetricTable::new("unsubmitted_alter").await;
    let fe = table.cluster.fe_instance().clone();
    execute_sql(&fe, CREATE_CPU).await;
    execute_sql(&fe, ADD_AZ).await;
    let mut offline = Vec::new();
    for &(node, _) in &table.regions {
        let dn = table
            .builder
            .disconnect_datanode(&mut table.cluster, node)
            .await;
        offline.push((node, dn));
    }
    try_execute_sql(&fe, ADD_DC).await.unwrap_err();
    for (node, mut dn) in offline {
        dn.shutdown().await.unwrap();
        drop(dn);
        table.builder.start_datanode(&mut table.cluster, node).await;
    }
    table.assert_columns(4, &[("az", 3)]).await;
    execute_sql(&fe, ADD_DC).await;
    table.assert_columns(5, &[("dc", 4)]).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn test_logical_create_rejects_identity_columns() {
    let table = MetricTable::new("identity_columns").await;
    for (name, ty) in [
        ("__table_id", "INT UNSIGNED"),
        ("__tsid", "BIGINT UNSIGNED"),
    ] {
        let sql = format!("CREATE TABLE cpu (ts TIMESTAMP TIME INDEX, val DOUBLE, host STRING,
            {name} {ty} NOT NULL, PRIMARY KEY (host, {name})) ENGINE=metric WITH (on_physical_table='phy')");
        table.assert_rejected(&sql, "internal column").await;
    }
    execute_sql(table.cluster.fe_instance(), CREATE_CPU).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn test_rejection_with_missing_catalog_column() {
    let table = MetricTable::new("reject_missing_catalog").await;
    let fe = table.cluster.fe_instance();
    execute_sql(fe, CREATE_CPU).await;
    table
        .restore_legacy_catalog(table.physical_table_info().await)
        .await;
    for index in 0..table.regions.len() {
        table.add_tag(index, "az", 3).await;
    }
    table
        .assert_rejected(
            "ALTER TABLE cpu ADD COLUMN bad DOUBLE",
            "Adding field column",
        )
        .await;
    execute_sql(fe, ADD_DC).await;
    table.assert_columns(5, &[("az", 3), ("dc", 4)]).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn test_mixed_rejection_releases_poison() {
    let mut table = MetricTable::new("mixed_rejection").await;
    let fe = table.cluster.fe_instance().clone();
    execute_sql(&fe, CREATE_CPU).await;
    execute_sql(&fe, ADD_AZ).await;
    let dn = table.disconnect_second_leader().await;
    let err = try_execute_sql(&fe, "ALTER TABLE cpu ADD COLUMN bad DOUBLE")
        .await
        .unwrap_err();
    assert!(
        common_error::root_source(&err)
            .unwrap_or(&err)
            .to_string()
            .contains("Adding field column"),
        "{err:?}"
    );
    table.restart_second_leader(dn).await;
    table.assert_columns(4, &[("az", 3)]).await;
    execute_sql(&fe, ADD_DC).await;
    table.assert_columns(5, &[("dc", 4)]).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn test_invalid_physical_table_does_not_poison_mito() {
    let cluster = GreptimeDbClusterBuilder::new("invalid_metric_base")
        .await
        .with_datanodes(2)
        .build(false)
        .await;
    let fe = cluster.fe_instance();
    execute_sql(fe, "CREATE TABLE base (ts TIMESTAMP TIME INDEX, val DOUBLE, host STRING PRIMARY KEY) ENGINE=mito").await;
    let err = try_execute_sql(fe, &CREATE_CPU.replace("'phy'", "'base'"))
        .await
        .unwrap_err();
    execute_sql(fe, "ALTER TABLE base ADD COLUMN rack STRING").await;
    assert!(
        common_error::root_source(&err)
            .unwrap_or(&err)
            .to_string()
            .contains("physical metric table"),
        "{err:?}"
    );
}
