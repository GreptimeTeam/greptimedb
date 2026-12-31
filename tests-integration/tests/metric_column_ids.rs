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
use common_meta::DatanodeId;
use common_meta::ddl::alter_logical_tables::AlterLogicalTablesProcedure;
use common_meta::key::table_info::{TableInfoKey, TableInfoValue};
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
use tests_integration::test_util::{execute_sql, get_table_id, try_execute_sql};

const CREATE_CPU: &str =
    "CREATE TABLE cpu (ts TIMESTAMP TIME INDEX, val DOUBLE, host STRING PRIMARY KEY)
    ENGINE=metric WITH (on_physical_table='phy')";
const ADD_AZ: &str = "ALTER TABLE cpu ADD COLUMN az STRING PRIMARY KEY";
const ADD_DC: &str = "ALTER TABLE cpu ADD COLUMN dc STRING PRIMARY KEY";
const ADD_RACK: &str = "ALTER TABLE cpu ADD COLUMN rack STRING PRIMARY KEY";

fn assert_root_error_contains(err: &servers::error::Error, reason: &str) {
    let root = common_error::root_source(err).unwrap_or(err);
    assert!(root.to_string().contains(reason), "{err:?}");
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
        let id = get_table_id(&cluster.metasrv, "phy").await;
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

    async fn with_cpu_and_az(name: &str) -> Self {
        let table = Self::new(name).await;
        let fe = table.cluster.fe_instance();
        execute_sql(fe, CREATE_CPU).await;
        execute_sql(fe, ADD_AZ).await;
        table
    }

    async fn disconnect_leader(&mut self, index: usize) -> (DatanodeId, Datanode) {
        let node = self.regions[index].0;
        let dn = self
            .builder
            .disconnect_datanode(&mut self.cluster, node)
            .await;
        (node, dn)
    }

    async fn restart_leader(&mut self, (node, mut dn): (DatanodeId, Datanode)) {
        dn.shutdown().await.unwrap();
        drop(dn);
        self.builder.start_datanode(&mut self.cluster, node).await;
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
    async fn restore_unverified_table_info(&self, info: TableInfo) {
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

    async fn assert_rejected_without_schema_change(&self, sql: &str, reason: &str) {
        let before = self.mappings(self.id).await;
        let table_info = self.physical_table_info().await;
        let err = try_execute_sql(self.cluster.fe_instance(), sql)
            .await
            .unwrap_err();
        assert_eq!(self.mappings(self.id).await, before);
        assert_eq!(self.physical_table_info().await, table_info);
        assert_root_error_contains(&err, reason);
    }
}

#[rstest]
#[case::stale(2, 3)]
#[case::gap(8, 8)]
#[tokio::test(flavor = "multi_thread")]
async fn test_create_logical_tables_with_unverified_column_ids(
    #[case] catalog_next_id: ColumnId,
    #[case] expected_first_new_id: ColumnId,
) {
    let table = MetricTable::new("unverified_column_ids").await;
    let mut info = table.physical_table_info().await;
    info.meta.next_column_id = catalog_next_id;
    table.restore_unverified_table_info(info).await;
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
        for mapping in table
            .mappings(get_table_id(&table.cluster.metasrv, name).await)
            .await
        {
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
        .restore_unverified_table_info(table.physical_table_info().await)
        .await;
    table.add_tag(0, "az", 3).await;
    table
        .assert_rejected_without_schema_change(ADD_DC, "Inconsistent physical regions")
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
        .assert_rejected_without_schema_change(CREATE_CPU, "Inconsistent physical regions")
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
    table.restore_unverified_table_info(info).await;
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
    let mut table = MetricTable::with_cpu_and_az("retry_partial_alter").await;
    let fe = table.cluster.fe_instance().clone();
    let (online, region) = table.regions[0];
    let offline = table.disconnect_leader(1).await;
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
        table.restart_leader(offline).await;
    };
    let (result, ()) = tokio::join!(alter, recover);
    result.unwrap();
    table.assert_columns(5, &[("az", 3), ("dc", 4)]).await;
    execute_sql(&fe, ADD_RACK).await;
    table.assert_columns(6, &[("dc", 4), ("rack", 5)]).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn test_recover_after_retry_exhaustion() {
    let mut table = MetricTable::with_cpu_and_az("retry_exhaustion").await;
    let fe = table.cluster.fe_instance().clone();
    let offline = table.disconnect_leader(1).await;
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
    table.restart_leader(offline).await;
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

    table
        .assert_rejected_without_schema_change(ADD_RACK, "Inconsistent physical regions")
        .await;
    table.reconcile().await;
    table.assert_columns(5, &[("dc", 4)]).await;
    table
        .assert_rejected_without_schema_change(ADD_RACK, "poison")
        .await;

    store.delete_poison(key, token).await.unwrap();
    execute_sql(&fe, ADD_RACK).await;
    table.assert_columns(6, &[("dc", 4), ("rack", 5)]).await;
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
    assert_root_error_contains(&err, "Conflicting physical column ID");
    let ids = table.mappings(table.id).await;
    assert_eq!(ids[0]["rack"], 4);
    assert_eq!(ids[1]["dc"], 4);
    assert_eq!(table.physical_table_info().await.meta.next_column_id, 4);
    // Rollback forces the next DDL to recalibrate both leaders.
    table
        .assert_rejected_without_schema_change(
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
    table.restore_unverified_table_info(info).await;
    table
        .assert_rejected_without_schema_change(ADD_DC, "differs from the catalog")
        .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn test_unsubmitted_alter_releases_poison() {
    let mut table = MetricTable::with_cpu_and_az("unsubmitted_alter").await;
    let fe = table.cluster.fe_instance().clone();
    let mut offline = Vec::new();
    for index in 0..table.regions.len() {
        offline.push(table.disconnect_leader(index).await);
    }
    try_execute_sql(&fe, ADD_DC).await.unwrap_err();
    for leader in offline {
        table.restart_leader(leader).await;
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
        table
            .assert_rejected_without_schema_change(&sql, "internal column")
            .await;
    }
    execute_sql(table.cluster.fe_instance(), CREATE_CPU).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn test_rejection_with_missing_catalog_column() {
    let table = MetricTable::new("reject_missing_catalog").await;
    let fe = table.cluster.fe_instance();
    execute_sql(fe, CREATE_CPU).await;
    table
        .restore_unverified_table_info(table.physical_table_info().await)
        .await;
    for index in 0..table.regions.len() {
        table.add_tag(index, "az", 3).await;
    }
    table
        .assert_rejected_without_schema_change(
            "ALTER TABLE cpu ADD COLUMN bad DOUBLE",
            "Adding field column",
        )
        .await;
    execute_sql(fe, ADD_DC).await;
    table.assert_columns(5, &[("az", 3), ("dc", 4)]).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn test_mixed_rejection_releases_poison() {
    let mut table = MetricTable::with_cpu_and_az("mixed_rejection").await;
    let fe = table.cluster.fe_instance().clone();
    let offline = table.disconnect_leader(1).await;
    let err = try_execute_sql(&fe, "ALTER TABLE cpu ADD COLUMN bad DOUBLE")
        .await
        .unwrap_err();
    assert_root_error_contains(&err, "Adding field column");
    table.restart_leader(offline).await;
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
    assert_root_error_contains(&err, "physical metric table");
}

fn strip_legacy_checkpoint_fields(json: &str) -> String {
    let mut data: serde_json::Value = serde_json::from_str(json).unwrap();
    let fields = data.as_object_mut().unwrap();
    fields.remove("updated_on");
    fields.remove("column_ids");
    data.to_string()
}

fn make_add_tag_task(table_name: &str, col_name: &str) -> common_meta::rpc::ddl::AlterTableTask {
    use api::v1::{
        AddColumn, AddColumns, AlterTableExpr, ColumnDataType, ColumnDef, alter_table_expr,
    };
    use common_catalog::consts::{DEFAULT_CATALOG_NAME, DEFAULT_SCHEMA_NAME};
    let column_def = ColumnDef {
        name: col_name.to_string(),
        data_type: ColumnDataType::String as i32,
        is_nullable: true,
        semantic_type: SemanticType::Tag as i32,
        ..Default::default()
    };
    let alter_table = AlterTableExpr {
        catalog_name: DEFAULT_CATALOG_NAME.to_string(),
        schema_name: DEFAULT_SCHEMA_NAME.to_string(),
        table_name: table_name.to_string(),
        kind: Some(alter_table_expr::Kind::AddColumns(AddColumns {
            add_columns: vec![AddColumn {
                column_def: Some(column_def),
                add_if_not_exists: true,
                ..Default::default()
            }],
        })),
    };
    common_meta::rpc::ddl::AlterTableTask { alter_table }
}

fn make_create_logical_task(
    table_name: &str,
    extra_tag: Option<&str>,
    create_if_not_exists: bool,
) -> common_meta::rpc::ddl::CreateTableTask {
    use std::sync::Arc;

    use api::v1::{ColumnDataType, ColumnDef, CreateTableExpr};
    use common_catalog::consts::{DEFAULT_CATALOG_NAME, DEFAULT_SCHEMA_NAME, METRIC_ENGINE};
    use datatypes::schema::Schema;
    use store_api::metric_engine_consts::LOGICAL_TABLE_METADATA_KEY;
    use table::metadata::{TableIdent, TableInfo, TableMeta, TableType};
    use table::requests::TableOptions;

    let mut column_defs = vec![
        ColumnDef {
            name: "ts".to_string(),
            data_type: ColumnDataType::TimestampMillisecond as i32,
            is_nullable: false,
            semantic_type: SemanticType::Timestamp as i32,
            ..Default::default()
        },
        ColumnDef {
            name: "val".to_string(),
            data_type: ColumnDataType::Float64 as i32,
            is_nullable: true,
            semantic_type: SemanticType::Field as i32,
            ..Default::default()
        },
        ColumnDef {
            name: "host".to_string(),
            data_type: ColumnDataType::String as i32,
            is_nullable: true,
            semantic_type: SemanticType::Tag as i32,
            ..Default::default()
        },
    ];
    let mut column_schemas = vec![
        ColumnSchema::new(
            "ts",
            ConcreteDataType::timestamp_millisecond_datatype(),
            false,
        )
        .with_time_index(true),
        ColumnSchema::new("val", ConcreteDataType::float64_datatype(), true),
        ColumnSchema::new("host", ConcreteDataType::string_datatype(), true),
    ];
    let mut primary_keys = vec!["host".to_string()];
    let mut primary_key_indices = vec![2usize];
    if let Some(tag) = extra_tag {
        column_defs.push(ColumnDef {
            name: tag.to_string(),
            data_type: ColumnDataType::String as i32,
            is_nullable: true,
            semantic_type: SemanticType::Tag as i32,
            ..Default::default()
        });
        column_schemas.push(ColumnSchema::new(
            tag,
            ConcreteDataType::string_datatype(),
            true,
        ));
        primary_keys.push(tag.to_string());
        primary_key_indices.push(3);
    }
    let table_options =
        HashMap::from([(LOGICAL_TABLE_METADATA_KEY.to_string(), "phy".to_string())]);
    let expr = CreateTableExpr {
        catalog_name: DEFAULT_CATALOG_NAME.to_string(),
        schema_name: DEFAULT_SCHEMA_NAME.to_string(),
        table_name: table_name.to_string(),
        column_defs,
        time_index: "ts".to_string(),
        primary_keys,
        create_if_not_exists,
        engine: METRIC_ENGINE.to_string(),
        table_options: table_options.clone(),
        ..Default::default()
    };
    let table_info = TableInfo {
        ident: TableIdent {
            table_id: 0,
            version: 1,
        },
        name: table_name.to_string(),
        desc: None,
        catalog_name: DEFAULT_CATALOG_NAME.to_string(),
        schema_name: DEFAULT_SCHEMA_NAME.to_string(),
        meta: TableMeta {
            schema: Arc::new(Schema::new(column_schemas)),
            primary_key_indices,
            value_indices: vec![1],
            engine: METRIC_ENGINE.to_string(),
            next_column_id: 0,
            options: TableOptions {
                extra_options: table_options,
                ..Default::default()
            },
            created_on: Default::default(),
            updated_on: Default::default(),
            partition_key_indices: vec![],
            column_ids: vec![],
        },
        table_type: TableType::Base,
    };
    common_meta::rpc::ddl::CreateTableTask::new(expr, vec![], table_info)
}

impl MetricTable {
    async fn prepare_legacy_alter_checkpoint(&self, table: &str, col: &str) -> String {
        use common_procedure::Procedure;
        let logical_id = get_table_id(&self.cluster.metasrv, table).await;
        let ddl = self.cluster.metasrv.ddl_manager().create_context();
        let mut proc = AlterLogicalTablesProcedure::new(
            vec![make_add_tag_task(table, col)],
            self.id,
            vec![logical_id],
            ddl,
        );
        proc.execute(&common_procedure_test::new_test_procedure_context())
            .await
            .unwrap();
        strip_legacy_checkpoint_fields(&proc.dump().unwrap())
    }

    async fn prepare_legacy_create_checkpoint(
        &self,
        tasks: Vec<common_meta::rpc::ddl::CreateTableTask>,
    ) -> (String, serde_json::Value) {
        use common_meta::ddl::create_logical_tables::CreateLogicalTablesProcedure;
        use common_procedure::Procedure;
        let ddl = self.cluster.metasrv.ddl_manager().create_context();
        let mut proc = CreateLogicalTablesProcedure::new(tasks, self.id, ddl);
        proc.execute(&common_procedure_test::new_test_procedure_context())
            .await
            .unwrap();
        let raw = proc.dump().unwrap();
        let value = serde_json::from_str(&raw).unwrap();
        (strip_legacy_checkpoint_fields(&raw), value)
    }

    async fn submit_and_wait(
        &self,
        proc: Box<dyn common_procedure::Procedure>,
    ) -> Result<Option<common_procedure::Output>, common_procedure::Error> {
        let manager = self.cluster.metasrv.procedure_manager();
        let proc_with_id = common_procedure::ProcedureWithId::with_random_id(proc);
        let id = proc_with_id.id;
        manager.submit(proc_with_id).await?;
        let mut w = manager.procedure_watcher(id).unwrap();
        watcher::wait(&mut w).await
    }
}

/// Real 2-datanode (+ etcd when GT_ETCD_ENDPOINTS is set) reproduction of #11820 for ALTER:
/// pre-#11755 checkpoint missing `column_ids` must reject divergent regions before mutation.
#[tokio::test(flavor = "multi_thread")]
async fn test_legacy_alter_checkpoint_divergent_rejected() {
    let table = MetricTable::with_cpu_and_az("legacy_alter_divergent").await;
    let legacy_json = table.prepare_legacy_alter_checkpoint("cpu", "dc").await;

    // Model an earlier partial ALTER before upgrade.
    table.add_tag(0, "rack", 4).await;
    let before = table.mappings(table.id).await;
    assert_eq!(before[0]["rack"], 4);
    assert!(!before[1].contains_key("rack"));

    let ddl = table.cluster.metasrv.ddl_manager().create_context();
    let restored = AlterLogicalTablesProcedure::from_json(&legacy_json, ddl).unwrap();
    let err = table.submit_and_wait(Box::new(restored)).await.unwrap_err();
    assert!(
        format!("{err:?}").contains("Inconsistent physical regions"),
        "{err:?}"
    );
    let after = table.mappings(table.id).await;
    assert_eq!(after, before);
    assert!(!after[0].contains_key("dc"));
    assert!(!after[1].contains_key("dc"));
    assert_eq!(table.physical_table_info().await.meta.next_column_id, 4);
    let store = KvStateStore::new(
        table
            .cluster
            .metasrv
            .table_metadata_manager()
            .kv_backend()
            .clone(),
    );
    assert!(
        store
            .get_poison(&table_poison_key(table.id).to_string())
            .await
            .unwrap()
            .is_none()
    );
}

/// Real 2-datanode reproduction of #11820 for CREATE:
/// pre-#11755 checkpoint missing `column_ids` must reject divergent regions before mutation.
#[tokio::test(flavor = "multi_thread")]
async fn test_legacy_create_checkpoint_divergent_rejected() {
    use common_meta::ddl::create_logical_tables::CreateLogicalTablesProcedure;
    let table = MetricTable::with_cpu_and_az("legacy_create_divergent").await;
    let (legacy_json, _) = table
        .prepare_legacy_create_checkpoint(vec![make_create_logical_task("disk", Some("dc"), false)])
        .await;

    table.add_tag(0, "rack", 4).await;
    let before = table.mappings(table.id).await;

    let ddl = table.cluster.metasrv.ddl_manager().create_context();
    let restored = CreateLogicalTablesProcedure::from_json(&legacy_json, ddl).unwrap();
    let err = table.submit_and_wait(Box::new(restored)).await.unwrap_err();
    assert!(
        format!("{err:?}").contains("Inconsistent physical regions"),
        "{err:?}"
    );
    let after = table.mappings(table.id).await;
    assert_eq!(after, before);
    assert!(!after[0].contains_key("dc"));
    assert!(!after[1].contains_key("dc"));
    assert_eq!(table.physical_table_info().await.meta.next_column_id, 4);
}

/// Consistent real 2-datanode recovery for legacy ALTER assigns dc=4 across both regions
/// and preserves SQL insert/select correctness across both partitions.
#[tokio::test(flavor = "multi_thread")]
async fn test_legacy_alter_checkpoint_consistent_recovers_and_queries() {
    use tests_integration::test_util::execute_sql_and_expect;
    let table = MetricTable::with_cpu_and_az("legacy_alter_consistent").await;
    let legacy_json = table.prepare_legacy_alter_checkpoint("cpu", "dc").await;

    let ddl = table.cluster.metasrv.ddl_manager().create_context();
    let restored = AlterLogicalTablesProcedure::from_json(&legacy_json, ddl).unwrap();
    table.submit_and_wait(Box::new(restored)).await.unwrap();
    table.assert_columns(5, &[("az", 3), ("dc", 4)]).await;

    let fe = table.cluster.fe_instance();
    execute_sql(
        fe,
        "INSERT INTO cpu (ts, val, host, az, dc) VALUES (1000, 1.5, 'a', 'z1', 'dc0'), (2000, 2.5, 'z', 'z2', 'dc1')",
    )
    .await;
    execute_sql_and_expect(
        fe,
        "SELECT host, az, dc, val FROM cpu ORDER BY host",
        "+------+----+-----+-----+\n| host | az | dc  | val |\n+------+----+-----+-----+\n| a    | z1 | dc0 | 1.5 |\n| z    | z2 | dc1 | 2.5 |\n+------+----+-----+-----+",
    )
    .await;
}

/// Consistent real 2-datanode recovery for legacy CREATE with mixed existing (`cpu`)
/// and new (`disk`) logical tables preserves table IDs and assigns dc=4 consistently.
#[tokio::test(flavor = "multi_thread")]
async fn test_legacy_create_checkpoint_mixed_recovers_and_queries() {
    use common_meta::ddl::create_logical_tables::CreateLogicalTablesProcedure;
    use tests_integration::test_util::execute_sql_and_expect;
    let table = MetricTable::with_cpu_and_az("legacy_create_mixed").await;
    let cpu_id = get_table_id(&table.cluster.metasrv, "cpu").await;
    let (legacy_json, prepared) = table
        .prepare_legacy_create_checkpoint(vec![
            make_create_logical_task("cpu", None, true),
            make_create_logical_task("disk", Some("dc"), false),
        ])
        .await;
    let disk_task_before = prepared["tasks"][1].clone();
    assert_eq!(
        prepared["table_ids_already_exists"][0].as_u64(),
        Some(cpu_id as u64)
    );
    assert!(prepared["table_ids_already_exists"][1].is_null());

    let ddl = table.cluster.metasrv.ddl_manager().create_context();
    let mut restored = CreateLogicalTablesProcedure::from_json(&legacy_json, ddl).unwrap();
    // First execute reconstructs and persists column_ids before any write.
    use common_procedure::Procedure;
    restored
        .execute(&common_procedure_test::new_test_procedure_context())
        .await
        .unwrap();
    let persisted: serde_json::Value = serde_json::from_str(&restored.dump().unwrap()).unwrap();
    assert_eq!(persisted["tasks"][1], disk_task_before);
    assert_eq!(persisted["column_ids"]["ids"]["dc"].as_u64(), Some(4));
    assert!(!table.mappings(table.id).await[0].contains_key("dc"));

    table.submit_and_wait(Box::new(restored)).await.unwrap();
    table.assert_columns(5, &[("az", 3), ("dc", 4)]).await;
    let disk_id = get_table_id(&table.cluster.metasrv, "disk").await;
    for mapping in table.mappings(disk_id).await {
        assert_eq!(mapping["dc"], 4);
    }

    let fe = table.cluster.fe_instance();
    execute_sql(
        fe,
        "INSERT INTO disk (ts, val, host, dc) VALUES (1000, 3.0, 'a', 'dc0'), (2000, 4.0, 'z', 'dc1')",
    )
    .await;
    execute_sql_and_expect(
        fe,
        "SELECT host, dc, val FROM disk ORDER BY host",
        "+------+-----+-----+\n| host | dc  | val |\n+------+-----+-----+\n| a    | dc0 | 3.0 |\n| z    | dc1 | 4.0 |\n+------+-----+-----+",
    )
    .await;
}

/// Real 2-datanode partial failure after reconstruction persists `dc=4`:
/// 1. If a leader is unreachable immediately after restart, `check_leader_compatibility`
///    blocks dispatch (retryably) without mutating the healthy leader, and completes once
///    the leader returns.
/// 2. If leader 0 already wrote `dc=4` before crash, restarting from the persisted
///    checkpoint converges leader 1 to `dc=4` as well.
#[tokio::test(flavor = "multi_thread")]
async fn test_legacy_alter_checkpoint_partial_failure_after_reconstruction_converges() {
    use common_procedure::Procedure;
    use tests_integration::test_util::execute_sql_and_expect;
    let mut table = MetricTable::with_cpu_and_az("legacy_alter_partial_retry").await;
    let legacy_json = table.prepare_legacy_alter_checkpoint("cpu", "dc").await;

    let ddl = table.cluster.metasrv.ddl_manager().create_context();
    let mut restored = AlterLogicalTablesProcedure::from_json(&legacy_json, ddl.clone()).unwrap();
    restored
        .execute(&common_procedure_test::new_test_procedure_context())
        .await
        .unwrap();
    let persisted = restored.dump().unwrap();
    assert!(persisted.contains("\"dc\":4"), "{persisted}");

    // Case 1: Crash after persist, leader 1 unreachable on restart -> does not mutate leader 0
    // until leader 1 returns for compatibility check.
    let offline = table.disconnect_leader(1).await;
    let manager = table.cluster.metasrv.procedure_manager().clone();
    let after_persist = AlterLogicalTablesProcedure::from_json(&persisted, ddl.clone()).unwrap();
    let proc_with_id = common_procedure::ProcedureWithId::with_random_id(Box::new(after_persist));
    let id = proc_with_id.id;
    let (online, region) = table.regions[0];
    let engine = table.engine(online);
    manager.submit(proc_with_id).await.unwrap();
    let mut watch = manager.procedure_watcher(id).unwrap();
    // Deterministically wait until check_leader_compatibility fails and enters Retrying.
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            match watch.borrow().clone() {
                ProcedureState::Retrying { .. } => break,
                ProcedureState::Running => {}
                other => panic!("expected Retrying while leader 1 is offline, got {other:?}"),
            }
            watch.changed().await.unwrap();
        }
    })
    .await
    .unwrap();
    // Leader 1 was unreachable, so check_leader_compatibility blocked dispatch to leader 0.
    assert!(
        engine
            .get_metadata(region)
            .await
            .unwrap()
            .column_by_name("dc")
            .is_none()
    );
    // Simulate dc=4 already having landed on leader 0 before the crash.
    table.add_tag(0, "dc", 4).await;
    table.restart_leader(offline).await;
    watcher::wait(&mut watch).await.unwrap();
    table.assert_columns(5, &[("az", 3), ("dc", 4)]).await;

    let fe = table.cluster.fe_instance();
    execute_sql(
        fe,
        "INSERT INTO cpu (ts, val, host, az, dc) VALUES (1000, 1.0, 'a', 'z1', 'dc0'), (2000, 2.0, 'z', 'z2', 'dc1')",
    )
    .await;
    execute_sql_and_expect(
        fe,
        "SELECT host, dc FROM cpu ORDER BY host",
        "+------+-----+\n| host | dc  |\n+------+-----+\n| a    | dc0 |\n| z    | dc1 |\n+------+-----+",
    )
    .await;
}

/// Real 2-datanode repeated recovery from the same legacy checkpoint reconstructs
/// the identical mapping and converges idempotently without reassigning column IDs.
#[tokio::test(flavor = "multi_thread")]
async fn test_legacy_alter_checkpoint_repeated_recovery_idempotent() {
    use common_procedure::Procedure;
    use tests_integration::test_util::execute_sql_and_expect;
    let table = MetricTable::with_cpu_and_az("legacy_alter_idempotent").await;
    let legacy_json = table.prepare_legacy_alter_checkpoint("cpu", "dc").await;

    let ddl = table.cluster.metasrv.ddl_manager().create_context();
    for iter in 0..2 {
        let mut restored =
            AlterLogicalTablesProcedure::from_json(&legacy_json, ddl.clone()).unwrap();
        // Step 1: reconstructs without writing to datanodes.
        restored
            .execute(&common_procedure_test::new_test_procedure_context())
            .await
            .unwrap();
        assert!(restored.dump().unwrap().contains("\"dc\":4"));
        if iter == 0 {
            assert!(!table.mappings(table.id).await[0].contains_key("dc"));
        }
        // Step 2: dispatches dc=4 to both regions; second pass is an idempotent no-op.
        restored
            .execute(&common_procedure_test::new_test_procedure_context())
            .await
            .unwrap();
        for mapping in table.mappings(table.id).await {
            assert_eq!(mapping["dc"], 4);
        }
    }

    // Final commit via ProcedureManager succeeds with dc=4 and catalog next_column_id=5.
    let restored = AlterLogicalTablesProcedure::from_json(&legacy_json, ddl).unwrap();
    table.submit_and_wait(Box::new(restored)).await.unwrap();
    table.assert_columns(5, &[("az", 3), ("dc", 4)]).await;

    let fe = table.cluster.fe_instance();
    execute_sql(
        fe,
        "INSERT INTO cpu (ts, val, host, az, dc) VALUES (1000, 7.0, 'a', 'z1', 'dc0'), (2000, 8.0, 'z', 'z2', 'dc1')",
    )
    .await;
    execute_sql_and_expect(
        fe,
        "SELECT host, dc, val FROM cpu ORDER BY host",
        "+------+-----+-----+\n| host | dc  | val |\n+------+-----+-----+\n| a    | dc0 | 7.0 |\n| z    | dc1 | 8.0 |\n+------+-----+-----+",
    )
    .await;
}

/// Real 2-datanode stale `column_ids_verified = true` with a fresh catalog gap (`next_column_id = 8`)
/// still calibrates and allocates from the fresh watermark (`dc = 8`).
#[tokio::test(flavor = "multi_thread")]
async fn test_legacy_alter_checkpoint_stale_verified_and_gap_recovery() {
    use tests_integration::test_util::execute_sql_and_expect;
    let table = MetricTable::with_cpu_and_az("legacy_alter_gap").await;
    let legacy_json = table.prepare_legacy_alter_checkpoint("cpu", "dc").await;

    // Note: advancing catalog next_column_id after prepare causes CAS conflict in UpdateMetadata,
    // while reconstruction still allocates dc=8 from the fresh catalog snapshot.
    let manager = table.cluster.metasrv.table_metadata_manager();
    let current = manager
        .table_info_manager()
        .get(table.id)
        .await
        .unwrap()
        .unwrap();
    let mut new_table_info = current.table_info.clone();
    new_table_info.meta.next_column_id = 8;
    let updated = current.update(new_table_info);
    let request = PutRequest::new()
        .with_key(TableInfoKey::new(table.id).to_bytes())
        .with_value(updated.try_as_raw_value().unwrap());
    manager.kv_backend().put(request).await.unwrap();

    // Update the checkpoint's CAS base to match current catalog so UpdateMetadata succeeds cleanly.
    let mut legacy_value: serde_json::Value = serde_json::from_str(&legacy_json).unwrap();
    let fresh_info = manager
        .table_info_manager()
        .get(table.id)
        .await
        .unwrap()
        .unwrap();
    legacy_value["physical_table_info"] = serde_json::to_value(fresh_info).unwrap();

    let ddl = table.cluster.metasrv.ddl_manager().create_context();
    let restored = AlterLogicalTablesProcedure::from_json(&legacy_value.to_string(), ddl).unwrap();
    table.submit_and_wait(Box::new(restored)).await.unwrap();
    table.assert_columns(9, &[("az", 3), ("dc", 8)]).await;

    let fe = table.cluster.fe_instance();
    execute_sql(
        fe,
        "INSERT INTO cpu (ts, val, host, az, dc) VALUES (1000, 9.0, 'a', 'z1', 'dc0'), (2000, 10.0, 'z', 'z2', 'dc1')",
    )
    .await;
    execute_sql_and_expect(
        fe,
        "SELECT host, dc, val FROM cpu ORDER BY host",
        "+------+-----+------+\n| host | dc  | val  |\n+------+-----+------+\n| a    | dc0 | 9.0  |\n| z    | dc1 | 10.0 |\n+------+-----+------+",
    )
    .await;
}
