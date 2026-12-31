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

use std::assert_matches;
use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use api::region::RegionResponse;
use api::v1::alter_table_expr::Kind;
use api::v1::region::sync_request::ManifestInfo;
use api::v1::region::{RegionRequest, alter_request, region_request};
use api::v1::{
    AddColumn, AddColumns, AlterTableExpr, ColumnDataType, ColumnDef as PbColumnDef, DropColumn,
    DropColumns, SemanticType, SetTableOptions,
};
use common_catalog::consts::{DEFAULT_CATALOG_NAME, DEFAULT_SCHEMA_NAME, FILE_ENGINE};
use common_error::ext::ErrorExt;
use common_error::status_code::StatusCode;
use common_procedure::store::poison_store::PoisonStore;
use common_procedure::{Procedure, ProcedureId, Status, StringKey};
use common_procedure_test::{MockContextProvider, execute_procedure_until_done};
use common_wal::options::{KafkaWalOptions, ObjectStoreWalOptions, WalOptions};
use datatypes::prelude::ConcreteDataType;
use datatypes::schema::{ColumnDefaultConstraint, ColumnSchema};
use datatypes::value::Value;
use store_api::metadata::ColumnMetadata;
use store_api::metric_engine_consts::{
    MANIFEST_INFO_EXTENSION_KEY, PRIMARY_KEY_ENCODING, TABLE_COLUMN_METADATA_EXTENSION_KEY,
};
use store_api::region_engine::RegionManifestInfo;
use store_api::storage::RegionId;
use table::requests::{SKIP_WAL_KEY, TTL_KEY};
use tokio::sync::mpsc::{self};

use crate::ddl::DdlContext;
use crate::ddl::alter_table::{AlterTableProcedure, RegionRouteChanged};
use crate::ddl::test_util::alter_table::TestAlterTableExprBuilder;
use crate::ddl::test_util::create_table::test_create_table_task;
use crate::ddl::test_util::datanode_handler::{
    AllFailureDatanodeHandler, DatanodeWatcher, PartialSuccessDatanodeHandler,
    RequestOutdatedErrorDatanodeHandler,
};
use crate::ddl::test_util::{
    assert_column_name, assert_column_name_and_id, create_logical_table, create_physical_table,
    create_physical_table_metadata,
};
use crate::error::{Error, Result};
use crate::key::datanode_table::DatanodeTableKey;
use crate::key::table_name::TableNameKey;
use crate::key::table_route::TableRouteValue;
use crate::lock_key::{RegionLock, TableLock};
use crate::node_manager::NodeManagerRef;
use crate::peer::Peer;
use crate::poison_key::table_poison_key;
use crate::rpc::ddl::AlterTableTask;
use crate::rpc::router::{Region, RegionRoute, region_distribution};
use crate::test_util::{MockDatanodeManager, new_ddl_context};

fn prepare_table_route(table_id: u32) -> TableRouteValue {
    TableRouteValue::physical(vec![
        RegionRoute {
            region: Region::new_test(RegionId::new(table_id, 1)),
            leader_peer: Some(Peer::empty(1)),
            follower_peers: vec![Peer::empty(5)],
            leader_state: None,
            leader_down_since: None,
            write_route_policy: None,
            ..Default::default()
        },
        RegionRoute {
            region: Region::new_test(RegionId::new(table_id, 2)),
            leader_peer: Some(Peer::empty(2)),
            follower_peers: vec![Peer::empty(4)],
            leader_state: None,
            leader_down_since: None,
            write_route_policy: None,
            ..Default::default()
        },
        RegionRoute {
            region: Region::new_test(RegionId::new(table_id, 3)),
            leader_peer: Some(Peer::empty(3)),
            follower_peers: vec![],
            leader_state: None,
            leader_down_since: None,
            write_route_policy: None,
            ..Default::default()
        },
    ])
}

fn test_rename_alter_table_task(table_name: &str, new_table_name: &str) -> AlterTableTask {
    let builder = TestAlterTableExprBuilder::default()
        .table_name(table_name)
        .new_table_name(new_table_name)
        .build()
        .unwrap();

    AlterTableTask {
        alter_table: builder.into(),
    }
}

/// Builds `ALTER TABLE ... ADD COLUMN <column_name> STRING DEFAULT 'east'`
/// where the new column is a tag.
fn sparse_tag_default_alter_task(table_name: &str, column_name: &str) -> AlterTableTask {
    AlterTableTask {
        alter_table: AlterTableExpr {
            catalog_name: DEFAULT_CATALOG_NAME.to_string(),
            schema_name: DEFAULT_SCHEMA_NAME.to_string(),
            table_name: table_name.to_string(),
            kind: Some(Kind::AddColumns(AddColumns {
                add_columns: vec![AddColumn {
                    column_def: Some(PbColumnDef {
                        name: column_name.to_string(),
                        data_type: ColumnDataType::String as i32,
                        semantic_type: SemanticType::Tag as i32,
                        is_nullable: true,
                        default_constraint: ColumnDefaultConstraint::Value(Value::String(
                            "east".into(),
                        ))
                        .try_into()
                        .unwrap(),
                        ..Default::default()
                    }),
                    location: None,
                    add_if_not_exists: false,
                }],
            })),
        },
    }
}

/// Creates a sparse Mito table from `test_create_table_task` and returns its route.
async fn create_sparse_test_table(
    ddl_context: &DdlContext,
    table_name: &str,
    table_id: u32,
) -> TableRouteValue {
    let mut create_task = test_create_table_task(table_name, table_id);
    create_task
        .table_info
        .meta
        .options
        .extra_options
        .insert(PRIMARY_KEY_ENCODING.to_string(), "sparse".to_string());
    let table_route = prepare_table_route(table_id);
    ddl_context
        .table_metadata_manager
        .create_table_metadata(
            create_task.table_info.clone(),
            table_route.clone(),
            HashMap::new(),
        )
        .await
        .unwrap();
    table_route
}

#[tokio::test]
async fn test_on_prepare_rejects_sparse_tag_default() {
    common_telemetry::init_default_ut_logging();
    let ddl_context = new_ddl_context(Arc::new(MockDatanodeManager::new(())));
    let table_name = "sparse_prepare";
    let table_id = 1024;
    create_sparse_test_table(&ddl_context, table_name, table_id).await;

    let mut procedure = AlterTableProcedure::new(
        table_id,
        sparse_tag_default_alter_task(table_name, "site"),
        ddl_context,
    )
    .unwrap();

    let error = procedure.on_prepare().await.unwrap_err();
    match error {
        Error::Table { source, .. } => {
            assert!(source.to_string().contains("Non-NULL default"), "{source}");
        }
        _ => panic!("unexpected error: {error:?}"),
    }
}

#[tokio::test]
async fn test_on_prepare_rejects_metric_physical_exemplar_and_reserved_renames() {
    use common_query::prelude::GREPTIME_PHYSICAL_TABLE;
    use store_api::metric_engine_consts::{METRIC_ENGINE_NAME, PHYSICAL_TABLE_METADATA_KEY};
    use table::requests::{TABLE_DATA_MODEL, TABLE_DATA_MODEL_METRICS_EXEMPLAR_V1};

    common_telemetry::init_default_ut_logging();
    let ddl_context = new_ddl_context(Arc::new(MockDatanodeManager::new(())));

    let register = |ddl_context: &DdlContext,
                    table_id: u32,
                    name: &str,
                    engine: &str,
                    opts: &[(&str, &str)]| {
        let mut create_task = test_create_table_task(name, table_id);
        create_task.table_info.meta.engine = engine.to_string();
        for (k, v) in opts {
            create_task
                .table_info
                .meta
                .options
                .extra_options
                .insert(k.to_string(), v.to_string());
        }
        let table_route = prepare_table_route(table_id);
        let manager = ddl_context.table_metadata_manager.clone();
        async move {
            manager
                .create_table_metadata(create_task.table_info, table_route, HashMap::new())
                .await
                .unwrap();
        }
    };

    // Metric physical tables (default, custom, Narthex companion) are rejected.
    for (table_id, name) in [
        (1024, GREPTIME_PHYSICAL_TABLE),
        (1025, "custom_phy"),
        (1026, "custom_phy_metrics_native_histogram"),
    ] {
        register(
            &ddl_context,
            table_id,
            name,
            METRIC_ENGINE_NAME,
            &[(PHYSICAL_TABLE_METADATA_KEY, "")],
        )
        .await;
        let mut procedure = AlterTableProcedure::new(
            table_id,
            test_rename_alter_table_task(name, "renamed_phy"),
            ddl_context.clone(),
        )
        .unwrap();
        let err = procedure.on_prepare().await.unwrap_err();
        assert_eq!(err.status_code(), StatusCode::Unsupported, "{name}: {err}");
    }

    // Stamped exemplar companion table is rejected.
    register(
        &ddl_context,
        1027,
        "custom_phy_metrics_exemplar",
        "mito",
        &[(TABLE_DATA_MODEL, TABLE_DATA_MODEL_METRICS_EXEMPLAR_V1)],
    )
    .await;
    let mut procedure = AlterTableProcedure::new(
        1027,
        test_rename_alter_table_task("custom_phy_metrics_exemplar", "renamed_exemplar"),
        ddl_context.clone(),
    )
    .unwrap();
    let err = procedure.on_prepare().await.unwrap_err();
    assert_eq!(err.status_code(), StatusCode::Unsupported, "{err}");

    // Renaming an ordinary table into reserved metric names is rejected.
    register(&ddl_context, 1028, "ordinary", "mito", &[]).await;
    for reserved in ["other_metrics_exemplar", "other_metrics_native_histogram"] {
        let mut procedure = AlterTableProcedure::new(
            1028,
            test_rename_alter_table_task("ordinary", reserved),
            ddl_context.clone(),
        )
        .unwrap();
        let err = procedure.on_prepare().await.unwrap_err();
        assert_eq!(
            err.status_code(),
            StatusCode::Unsupported,
            "{reserved}: {err}"
        );
    }

    // Renaming into `greptime_physical_table` in a clean context (where it does not yet exist)
    // is rejected with Unsupported.
    let fresh_ctx = new_ddl_context(Arc::new(MockDatanodeManager::new(())));
    register(&fresh_ctx, 1028, "ordinary", "mito", &[]).await;
    let mut procedure = AlterTableProcedure::new(
        1028,
        test_rename_alter_table_task("ordinary", GREPTIME_PHYSICAL_TABLE),
        fresh_ctx,
    )
    .unwrap();
    let err = procedure.on_prepare().await.unwrap_err();
    assert_eq!(err.status_code(), StatusCode::Unsupported, "{err}");

    // `CREATE TABLE ... LIKE` clone (ordinary name carrying exemplar model) and unstamped
    // colliding ordinary tables remain renameable.
    for (table_id, name, opts, target) in [
        (
            1029,
            "exemplar_backup",
            &[(TABLE_DATA_MODEL, TABLE_DATA_MODEL_METRICS_EXEMPLAR_V1)][..],
            "exemplar_backup_old",
        ),
        (
            1030,
            "colliding_metrics_exemplar",
            &[][..],
            "colliding_exemplar_recovered",
        ),
        (
            1031,
            "colliding_metrics_native_histogram",
            &[][..],
            "colliding_hist_recovered",
        ),
    ] {
        register(&ddl_context, table_id, name, "mito", opts).await;
        let mut procedure = AlterTableProcedure::new(
            table_id,
            test_rename_alter_table_task(name, target),
            ddl_context.clone(),
        )
        .unwrap();
        let status = procedure.on_prepare().await.unwrap();
        assert!(matches!(status, Status::Executing { persist: true, .. }));
    }
}

#[tokio::test]
async fn test_on_prepare_table_exists_err() {
    let node_manager = Arc::new(MockDatanodeManager::new(()));
    let ddl_context = new_ddl_context(node_manager);
    let task = test_create_table_task("foo", 1024);
    // Puts a value to table name key.
    ddl_context
        .table_metadata_manager
        .create_table_metadata(
            task.table_info.clone(),
            TableRouteValue::physical(vec![]),
            HashMap::new(),
        )
        .await
        .unwrap();

    let task = test_rename_alter_table_task("non-exists", "foo");
    let mut procedure = AlterTableProcedure::new(1024, task, ddl_context).unwrap();
    let err = procedure.on_prepare().await.unwrap_err();
    assert_matches!(err.status_code(), StatusCode::TableAlreadyExists);
}

#[tokio::test]
async fn test_on_prepare_table_not_exists_err() {
    let node_manager = Arc::new(MockDatanodeManager::new(()));
    let ddl_context = new_ddl_context(node_manager);
    let task = test_rename_alter_table_task("non-exists", "foo");
    let mut procedure = AlterTableProcedure::new(1024, task, ddl_context).unwrap();
    let err = procedure.on_prepare().await.unwrap_err();
    assert_matches!(err.status_code(), StatusCode::TableNotFound);
}

pub(crate) fn test_alter_table_task(table_name: &str) -> AlterTableTask {
    AlterTableTask {
        alter_table: AlterTableExpr {
            catalog_name: DEFAULT_CATALOG_NAME.to_string(),
            schema_name: DEFAULT_SCHEMA_NAME.to_string(),
            table_name: table_name.to_string(),
            kind: Some(Kind::DropColumns(DropColumns {
                drop_columns: vec![DropColumn {
                    name: "cpu".to_string(),
                }],
            })),
        },
    }
}

fn assert_alter_request(
    peer: Peer,
    request: RegionRequest,
    expected_peer_id: u64,
    expected_region_id: RegionId,
) {
    assert_eq!(peer.id, expected_peer_id);
    let Some(region_request::Body::Alter(req)) = request.body else {
        unreachable!();
    };
    assert_eq!(req.region_id, expected_region_id);
}

fn assert_skip_wal_alter_request(
    peer: Peer,
    request: RegionRequest,
    expected_peer_id: u64,
    expected_region_id: RegionId,
    expected_skip_wal: bool,
) {
    assert_eq!(peer.id, expected_peer_id);
    let Some(region_request::Body::Alter(req)) = request.body else {
        unreachable!();
    };
    assert_eq!(req.region_id, expected_region_id);
    let Some(alter_request::Kind::SetTableOptions(options)) = req.kind else {
        unreachable!();
    };
    assert_eq!(1, options.table_options.len());
    assert_eq!(SKIP_WAL_KEY, options.table_options[0].key);
    assert_eq!(
        expected_skip_wal.to_string(),
        options.table_options[0].value
    );
}

fn assert_sync_request(
    peer: Peer,
    request: RegionRequest,
    expected_peer_id: u64,
    expected_region_id: RegionId,
    expected_manifest_version: u64,
) {
    assert_eq!(peer.id, expected_peer_id);
    let Some(region_request::Body::Sync(req)) = request.body else {
        unreachable!();
    };
    let Some(ManifestInfo::MitoManifestInfo(info)) = req.manifest_info else {
        unreachable!();
    };
    assert_eq!(info.data_manifest_version, expected_manifest_version);
    assert_eq!(req.region_id, expected_region_id);
}

fn alter_request_handler(_peer: Peer, request: RegionRequest) -> Result<RegionResponse> {
    if let region_request::Body::Alter(req) = request.body.unwrap() {
        let mut response = RegionResponse::new(0);
        let region_id = RegionId::from(req.region_id);
        response.extensions.insert(
            MANIFEST_INFO_EXTENSION_KEY.to_string(),
            RegionManifestInfo::encode_list(&[(region_id, RegionManifestInfo::mito(1, 1, 0))])
                .unwrap(),
        );
        response.extensions.insert(
            TABLE_COLUMN_METADATA_EXTENSION_KEY.to_string(),
            ColumnMetadata::encode_list(&[
                ColumnMetadata {
                    column_schema: ColumnSchema::new(
                        "ts",
                        ConcreteDataType::timestamp_millisecond_datatype(),
                        false,
                    ),
                    semantic_type: SemanticType::Timestamp,
                    column_id: 0,
                },
                ColumnMetadata {
                    column_schema: ColumnSchema::new(
                        "host",
                        ConcreteDataType::float64_datatype(),
                        false,
                    ),
                    semantic_type: SemanticType::Tag,
                    column_id: 1,
                },
            ])
            .unwrap(),
        );
        return Ok(response);
    }

    Ok(RegionResponse::new(0))
}

#[tokio::test]
async fn test_on_submit_alter_request() {
    common_telemetry::init_default_ut_logging();
    let (tx, mut rx) = mpsc::channel(8);
    let datanode_handler = DatanodeWatcher::new(tx).with_handler(alter_request_handler);
    let node_manager = Arc::new(MockDatanodeManager::new(datanode_handler));
    let ddl_context = new_ddl_context(node_manager);
    let table_id = 1024;
    let table_name = "foo";
    let task = test_create_table_task(table_name, table_id);
    // Puts a value to table name key.
    ddl_context
        .table_metadata_manager
        .create_table_metadata(
            task.table_info.clone(),
            prepare_table_route(table_id),
            HashMap::new(),
        )
        .await
        .unwrap();

    let alter_table_task = test_alter_table_task(table_name);
    let procedure_id = ProcedureId::random();
    let provider = Arc::new(MockContextProvider::default());
    let mut procedure =
        AlterTableProcedure::new(table_id, alter_table_task, ddl_context.clone()).unwrap();
    procedure.on_prepare().await.unwrap();
    procedure
        .submit_alter_region_requests(procedure_id, provider.as_ref())
        .await
        .unwrap();

    let mut results = Vec::new();
    for _ in 0..5 {
        let result = rx.try_recv().unwrap();
        results.push(result);
    }
    rx.try_recv().unwrap_err();
    results.sort_unstable_by_key(|(a, _)| a.id);

    let (peer, request) = results.remove(0);
    assert_alter_request(peer, request, 1, RegionId::new(table_id, 1));
    let (peer, request) = results.remove(0);
    assert_alter_request(peer, request, 2, RegionId::new(table_id, 2));
    let (peer, request) = results.remove(0);
    assert_alter_request(peer, request, 3, RegionId::new(table_id, 3));
    let (peer, request) = results.remove(0);
    assert_sync_request(peer, request, 4, RegionId::new(table_id, 2), 1);
    let (peer, request) = results.remove(0);
    assert_sync_request(peer, request, 5, RegionId::new(table_id, 1), 1);
    let column_metadatas = procedure.data().column_metadatas();
    assert_column_name_and_id(column_metadatas, &[("ts", 0), ("host", 1)]);
}

#[tokio::test]
async fn test_on_submit_alter_request_without_sync_request() {
    let (tx, mut rx) = mpsc::channel(8);
    // without use `alter_request_handler`, so no sync request will be sent.
    let datanode_handler = DatanodeWatcher::new(tx);
    let node_manager = Arc::new(MockDatanodeManager::new(datanode_handler));
    let ddl_context = new_ddl_context(node_manager);
    let table_id = 1024;
    let table_name = "foo";
    let task = test_create_table_task(table_name, table_id);
    // Puts a value to table name key.
    ddl_context
        .table_metadata_manager
        .create_table_metadata(
            task.table_info.clone(),
            prepare_table_route(table_id),
            HashMap::new(),
        )
        .await
        .unwrap();

    let alter_table_task = test_alter_table_task(table_name);
    let procedure_id = ProcedureId::random();
    let provider = Arc::new(MockContextProvider::default());
    let mut procedure =
        AlterTableProcedure::new(table_id, alter_table_task, ddl_context.clone()).unwrap();
    procedure.on_prepare().await.unwrap();
    procedure
        .submit_alter_region_requests(procedure_id, provider.as_ref())
        .await
        .unwrap();

    let mut results = Vec::new();
    for _ in 0..3 {
        let result = rx.try_recv().unwrap();
        results.push(result);
    }
    rx.try_recv().unwrap_err();
    results.sort_unstable_by_key(|(a, _)| a.id);

    let (peer, request) = results.remove(0);
    assert_alter_request(peer, request, 1, RegionId::new(table_id, 1));
    let (peer, request) = results.remove(0);
    assert_alter_request(peer, request, 2, RegionId::new(table_id, 2));
    let (peer, request) = results.remove(0);
    assert_alter_request(peer, request, 3, RegionId::new(table_id, 3));
}

#[tokio::test]
async fn test_on_submit_alter_request_with_outdated_request() {
    let node_manager = Arc::new(MockDatanodeManager::new(
        RequestOutdatedErrorDatanodeHandler,
    ));
    let ddl_context = new_ddl_context(node_manager);
    let table_id = 1024;
    let table_name = "foo";
    let task = test_create_table_task(table_name, table_id);
    // Puts a value to table name key.
    ddl_context
        .table_metadata_manager
        .create_table_metadata(
            task.table_info.clone(),
            prepare_table_route(table_id),
            HashMap::new(),
        )
        .await
        .unwrap();

    let alter_table_task = AlterTableTask {
        alter_table: AlterTableExpr {
            catalog_name: DEFAULT_CATALOG_NAME.to_string(),
            schema_name: DEFAULT_SCHEMA_NAME.to_string(),
            table_name: table_name.to_string(),
            kind: Some(Kind::DropColumns(DropColumns {
                drop_columns: vec![DropColumn {
                    name: "cpu".to_string(),
                }],
            })),
        },
    };
    let procedure_id = ProcedureId::random();
    let provider = Arc::new(MockContextProvider::default());
    let mut procedure = AlterTableProcedure::new(table_id, alter_table_task, ddl_context).unwrap();
    procedure.on_prepare().await.unwrap();
    let err = procedure
        .submit_alter_region_requests(procedure_id, provider.as_ref())
        .await
        .unwrap_err();
    assert!(!err.is_retry_later());
}

#[tokio::test]
async fn test_on_update_metadata_rename() {
    let node_manager = Arc::new(MockDatanodeManager::new(()));
    let ddl_context = new_ddl_context(node_manager);
    let table_name = "foo";
    let new_table_name = "bar";
    let table_id = 1024;
    let task = test_create_table_task(table_name, table_id);
    // Puts a value to table name key.
    ddl_context
        .table_metadata_manager
        .create_table_metadata(
            task.table_info.clone(),
            TableRouteValue::physical(vec![]),
            HashMap::new(),
        )
        .await
        .unwrap();

    let task = test_rename_alter_table_task(table_name, new_table_name);
    let mut procedure = AlterTableProcedure::new(table_id, task, ddl_context.clone()).unwrap();
    procedure.on_prepare().await.unwrap();
    procedure.on_update_metadata().await.unwrap();

    let old_table_name_exists = ddl_context
        .table_metadata_manager
        .table_name_manager()
        .exists(TableNameKey::new(
            DEFAULT_CATALOG_NAME,
            DEFAULT_SCHEMA_NAME,
            table_name,
        ))
        .await
        .unwrap();
    assert!(!old_table_name_exists);
    let value = ddl_context
        .table_metadata_manager
        .table_name_manager()
        .get(TableNameKey::new(
            DEFAULT_CATALOG_NAME,
            DEFAULT_SCHEMA_NAME,
            new_table_name,
        ))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(value.table_id(), table_id);
}

#[tokio::test]
async fn test_on_update_metadata_add_columns() {
    common_telemetry::init_default_ut_logging();
    let node_manager = Arc::new(MockDatanodeManager::new(()));
    let ddl_context = new_ddl_context(node_manager);
    let table_name = "foo";
    let table_id = 1024;
    let task = test_create_table_task(table_name, table_id);

    let region_id = RegionId::new(table_id, 0);
    let mock_table_routes = vec![RegionRoute {
        region: Region::new_test(region_id),
        leader_peer: Some(Peer::default()),
        follower_peers: vec![],
        leader_state: None,
        leader_down_since: None,
        write_route_policy: None,
        ..Default::default()
    }];
    // Puts a value to table name key.
    ddl_context
        .table_metadata_manager
        .create_table_metadata(
            task.table_info.clone(),
            TableRouteValue::physical(mock_table_routes),
            HashMap::new(),
        )
        .await
        .unwrap();

    let task = AlterTableTask {
        alter_table: AlterTableExpr {
            catalog_name: DEFAULT_CATALOG_NAME.to_string(),
            schema_name: DEFAULT_SCHEMA_NAME.to_string(),
            table_name: table_name.to_string(),
            kind: Some(Kind::AddColumns(AddColumns {
                add_columns: vec![AddColumn {
                    column_def: Some(PbColumnDef {
                        name: "my_tag3".to_string(),
                        data_type: ColumnDataType::String as i32,
                        semantic_type: SemanticType::Tag as i32,
                        is_nullable: true,
                        ..Default::default()
                    }),
                    location: None,
                    add_if_not_exists: false,
                }],
            })),
        },
    };
    let procedure_id = ProcedureId::random();
    let provider = Arc::new(MockContextProvider::default());
    let mut procedure = AlterTableProcedure::new(table_id, task, ddl_context.clone()).unwrap();
    procedure.on_prepare().await.unwrap();
    procedure
        .submit_alter_region_requests(procedure_id, provider.as_ref())
        .await
        .unwrap();
    // Returned column metadatas is empty.
    assert!(procedure.data().column_metadatas().is_empty());
    procedure.mut_data().set_column_metadatas(vec![
        ColumnMetadata {
            column_schema: ColumnSchema::new(
                "ts",
                ConcreteDataType::timestamp_millisecond_datatype(),
                false,
            ),
            semantic_type: SemanticType::Timestamp,
            column_id: 0,
        },
        ColumnMetadata {
            column_schema: ColumnSchema::new("host", ConcreteDataType::float64_datatype(), false),
            semantic_type: SemanticType::Tag,
            column_id: 1,
        },
        ColumnMetadata {
            column_schema: ColumnSchema::new("cpu", ConcreteDataType::float64_datatype(), false),
            semantic_type: SemanticType::Tag,
            column_id: 2,
        },
        ColumnMetadata {
            column_schema: ColumnSchema::new("my_tag3", ConcreteDataType::string_datatype(), true),
            semantic_type: SemanticType::Tag,
            column_id: 3,
        },
    ]);
    procedure.on_update_metadata().await.unwrap();

    let table_info = ddl_context
        .table_metadata_manager
        .table_info_manager()
        .get(table_id)
        .await
        .unwrap()
        .unwrap()
        .into_inner()
        .table_info;

    assert_eq!(
        table_info.meta.schema.column_schemas().len() as u32,
        table_info.meta.next_column_id
    );
    assert_column_name(&table_info, &["ts", "host", "cpu", "my_tag3"]);
    assert_eq!(table_info.meta.column_ids, vec![0, 1, 2, 3]);
}

#[tokio::test]
async fn test_on_update_metadata_resumes_sparse_tag_default_alter() {
    common_telemetry::init_default_ut_logging();
    let node_manager = Arc::new(MockDatanodeManager::new(()));
    let ddl_context = new_ddl_context(node_manager);
    let table_name = "sparse_recovery";
    let table_id = 1024;

    // A sparse Mito table that doesn't have the new tag yet.
    let table_route = create_sparse_test_table(&ddl_context, table_name, table_id).await;

    // An old metasrv accepted this non-NULL tag default on a sparse table,
    // altered the regions, and persisted the procedure at `UpdateMetadata`
    // before updating the catalog.
    let alter_task = sparse_tag_default_alter_task(table_name, "site");

    // Resumes the persisted state with `new_table_info` unset, forcing the
    // procedure to rebuild it. The catalog update must complete even though the
    // new tag carries a non-NULL default.
    let table_info_value = ddl_context
        .table_metadata_manager
        .table_info_manager()
        .get(table_id)
        .await
        .unwrap()
        .unwrap();
    let region_distribution = region_distribution(table_route.region_routes().unwrap());
    let persisted = serde_json::json!({
        "state": "UpdateMetadata",
        "task": serde_json::to_value(&alter_task).unwrap(),
        "table_id": table_id,
        "table_info_value": serde_json::to_value(&table_info_value).unwrap(),
        "region_distribution": serde_json::to_value(&region_distribution).unwrap(),
    });
    let mut procedure = AlterTableProcedure::from_json(
        &serde_json::to_string(&persisted).unwrap(),
        ddl_context.clone(),
    )
    .unwrap();

    procedure.on_update_metadata().await.unwrap();

    let table_info = ddl_context
        .table_metadata_manager
        .table_info_manager()
        .get(table_id)
        .await
        .unwrap()
        .unwrap()
        .into_inner()
        .table_info;
    assert_column_name(&table_info, &["ts", "host", "cpu", "site"]);
    let site = table_info
        .meta
        .schema
        .column_schema_by_name("site")
        .unwrap();
    assert_eq!(
        Some(&ColumnDefaultConstraint::Value(Value::String(
            "east".into()
        ))),
        site.default_constraint()
    );
}

#[tokio::test]
async fn test_on_update_table_options() {
    let node_manager = Arc::new(MockDatanodeManager::new(()));
    let ddl_context = new_ddl_context(node_manager);
    let table_name = "foo";
    let table_id = 1024;
    let task = test_create_table_task(table_name, table_id);

    let region_id = RegionId::new(table_id, 0);
    let mock_table_routes = vec![RegionRoute {
        region: Region::new_test(region_id),
        leader_peer: Some(Peer::default()),
        follower_peers: vec![],
        leader_state: None,
        leader_down_since: None,
        write_route_policy: None,
        ..Default::default()
    }];
    // Puts a value to table name key.
    ddl_context
        .table_metadata_manager
        .create_table_metadata(
            task.table_info.clone(),
            TableRouteValue::physical(mock_table_routes),
            HashMap::new(),
        )
        .await
        .unwrap();

    let task = AlterTableTask {
        alter_table: AlterTableExpr {
            catalog_name: DEFAULT_CATALOG_NAME.to_string(),
            schema_name: DEFAULT_SCHEMA_NAME.to_string(),
            table_name: table_name.to_string(),
            kind: Some(Kind::SetTableOptions(SetTableOptions {
                table_options: vec![api::v1::Option {
                    key: TTL_KEY.to_string(),
                    value: "1d".to_string(),
                }],
            })),
        },
    };
    let procedure_id = ProcedureId::random();
    let provider = Arc::new(MockContextProvider::default());
    let mut procedure = AlterTableProcedure::new(table_id, task, ddl_context.clone()).unwrap();
    procedure.on_prepare().await.unwrap();
    procedure
        .submit_alter_region_requests(procedure_id, provider.as_ref())
        .await
        .unwrap();
    procedure.on_update_metadata().await.unwrap();

    let table_info = ddl_context
        .table_metadata_manager
        .table_info_manager()
        .get(table_id)
        .await
        .unwrap()
        .unwrap()
        .into_inner()
        .table_info;

    let datanode_key = DatanodeTableKey::new(0, table_id);
    let region_info = ddl_context
        .table_metadata_manager
        .datanode_table_manager()
        .get(&datanode_key)
        .await
        .unwrap()
        .unwrap()
        .region_info;

    assert_eq!(
        region_info.region_options,
        HashMap::from(&table_info.meta.options)
    );
}

#[tokio::test]
async fn test_skip_wal_rejects_mixed_table_options() {
    let ddl_context = new_ddl_context(Arc::new(MockDatanodeManager::new(())));
    let table_name = "foo";
    let table_id = 1024;
    let task = test_create_table_task(table_name, table_id);
    ddl_context
        .table_metadata_manager
        .create_table_metadata(
            task.table_info,
            prepare_table_route(table_id),
            HashMap::new(),
        )
        .await
        .unwrap();

    let mut procedure = AlterTableProcedure::new(
        table_id,
        AlterTableTask {
            alter_table: AlterTableExpr {
                catalog_name: DEFAULT_CATALOG_NAME.to_string(),
                schema_name: DEFAULT_SCHEMA_NAME.to_string(),
                table_name: table_name.to_string(),
                kind: Some(Kind::SetTableOptions(SetTableOptions {
                    table_options: vec![
                        api::v1::Option {
                            key: SKIP_WAL_KEY.to_string(),
                            value: "true".to_string(),
                        },
                        api::v1::Option {
                            key: TTL_KEY.to_string(),
                            value: "1d".to_string(),
                        },
                    ],
                })),
            },
        },
        ddl_context,
    )
    .unwrap();

    let error = procedure.on_prepare().await.unwrap_err();
    assert_matches!(error, Error::Unsupported { .. });
}

#[tokio::test]
async fn test_skip_wal_rejects_logical_table() {
    let ddl_context = new_ddl_context(Arc::new(MockDatanodeManager::new(())));
    let physical_table_id = create_physical_table(&ddl_context, "physical").await;
    let logical_table_id =
        create_logical_table(ddl_context.clone(), physical_table_id, "logical").await;
    let task = AlterTableTask {
        alter_table: AlterTableExpr {
            catalog_name: DEFAULT_CATALOG_NAME.to_string(),
            schema_name: DEFAULT_SCHEMA_NAME.to_string(),
            table_name: "logical".to_string(),
            kind: Some(Kind::SetTableOptions(SetTableOptions {
                table_options: vec![api::v1::Option {
                    key: SKIP_WAL_KEY.to_string(),
                    value: "true".to_string(),
                }],
            })),
        },
    };

    let mut procedure =
        AlterTableProcedure::new(logical_table_id, task, ddl_context.clone()).unwrap();
    let error = procedure.on_prepare().await.unwrap_err();
    assert_matches!(error, Error::Unsupported { .. });

    let table_info = ddl_context
        .table_metadata_manager
        .table_info_manager()
        .get(logical_table_id)
        .await
        .unwrap()
        .unwrap()
        .into_inner()
        .table_info;
    assert!(!table_info.meta.options.skip_wal);
}

#[tokio::test]
async fn test_skip_wal_rejects_file_engine_table() {
    let ddl_context = new_ddl_context(Arc::new(MockDatanodeManager::new(())));
    let table_name = "file_table";
    let table_id = 1024;
    let mut create_task = test_create_table_task(table_name, table_id);
    create_task.table_info.meta.engine = FILE_ENGINE.to_string();
    ddl_context
        .table_metadata_manager
        .create_table_metadata(
            create_task.table_info,
            prepare_table_route(table_id),
            HashMap::new(),
        )
        .await
        .unwrap();
    let task = AlterTableTask {
        alter_table: AlterTableExpr {
            catalog_name: DEFAULT_CATALOG_NAME.to_string(),
            schema_name: DEFAULT_SCHEMA_NAME.to_string(),
            table_name: table_name.to_string(),
            kind: Some(Kind::SetTableOptions(SetTableOptions {
                table_options: vec![api::v1::Option {
                    key: SKIP_WAL_KEY.to_string(),
                    value: "true".to_string(),
                }],
            })),
        },
    };

    let mut procedure = AlterTableProcedure::new(table_id, task, ddl_context.clone()).unwrap();
    let error = procedure.on_prepare().await.unwrap_err();
    assert_matches!(error, Error::Unsupported { .. });

    let table_info = ddl_context
        .table_metadata_manager
        .table_info_manager()
        .get(table_id)
        .await
        .unwrap()
        .unwrap()
        .into_inner()
        .table_info;
    assert!(!table_info.meta.options.skip_wal);
}

#[test]
fn test_skip_wal_locks_table_before_regions() {
    let table_id = 1024;
    let region_ids = vec![RegionId::new(table_id, 2), RegionId::new(table_id, 1)];
    let context = new_ddl_context(Arc::new(MockDatanodeManager::new(())));
    for value in ["true", "false"] {
        let task = AlterTableTask {
            alter_table: AlterTableExpr {
                catalog_name: DEFAULT_CATALOG_NAME.to_string(),
                schema_name: DEFAULT_SCHEMA_NAME.to_string(),
                table_name: "foo".to_string(),
                kind: Some(Kind::SetTableOptions(SetTableOptions {
                    table_options: vec![api::v1::Option {
                        key: SKIP_WAL_KEY.to_string(),
                        value: value.to_string(),
                    }],
                })),
            },
        };
        let procedure = AlterTableProcedure::new_with_region_locks(
            table_id,
            task,
            region_ids.clone(),
            context.clone(),
        )
        .unwrap();

        let lock_key = procedure.lock_key();
        let write_locks = lock_key
            .keys_to_lock()
            .filter(|key| matches!(key, StringKey::Exclusive(_)))
            .cloned()
            .collect::<Vec<_>>();
        assert_eq!(
            write_locks,
            vec![
                TableLock::Write(table_id).into(),
                RegionLock::Write(region_ids[1]).into(),
                RegionLock::Write(region_ids[0]).into(),
            ]
        );

        let recovered =
            AlterTableProcedure::from_json(&procedure.dump().unwrap(), context.clone()).unwrap();
        assert_eq!(lock_key, recovered.lock_key());
    }
}

#[tokio::test]
async fn test_skip_wal_detects_region_route_change() {
    let ddl_context = new_ddl_context(Arc::new(MockDatanodeManager::new(())));
    let table_name = "foo";
    let table_id = 1024;
    let task = test_create_table_task(table_name, table_id);
    ddl_context
        .table_metadata_manager
        .create_table_metadata(
            task.table_info,
            prepare_table_route(table_id),
            HashMap::new(),
        )
        .await
        .unwrap();

    let alter_task = AlterTableTask {
        alter_table: AlterTableExpr {
            catalog_name: DEFAULT_CATALOG_NAME.to_string(),
            schema_name: DEFAULT_SCHEMA_NAME.to_string(),
            table_name: table_name.to_string(),
            kind: Some(Kind::SetTableOptions(SetTableOptions {
                table_options: vec![api::v1::Option {
                    key: SKIP_WAL_KEY.to_string(),
                    value: "true".to_string(),
                }],
            })),
        },
    };
    let stale_region_locks = vec![RegionId::new(table_id, 4)];
    let mut procedure = AlterTableProcedure::new_with_region_locks(
        table_id,
        alter_task,
        stale_region_locks,
        ddl_context.clone(),
    )
    .unwrap();

    let status = procedure.on_prepare().await.unwrap();
    assert!(status.downcast_output_ref::<RegionRouteChanged>().is_some());
    let table_info = ddl_context
        .table_metadata_manager
        .table_info_manager()
        .get(table_id)
        .await
        .unwrap()
        .unwrap()
        .into_inner()
        .table_info;
    assert!(!table_info.meta.options.skip_wal);
}

#[tokio::test]
async fn test_skip_wal_rejects_no_leader_before_updating_metadata() {
    let ddl_context = new_ddl_context(Arc::new(MockDatanodeManager::new(())));
    let table_name = "foo";
    let table_id = 1024;
    let task = test_create_table_task(table_name, table_id);
    let mut region_routes = prepare_table_route(table_id)
        .region_routes()
        .unwrap()
        .clone();
    for route in &mut region_routes {
        route.leader_peer = None;
    }
    let region_locks = region_routes.iter().map(|route| route.region.id).collect();
    ddl_context
        .table_metadata_manager
        .create_table_metadata(
            task.table_info,
            TableRouteValue::physical(region_routes),
            HashMap::new(),
        )
        .await
        .unwrap();

    let alter_task = AlterTableTask {
        alter_table: AlterTableExpr {
            catalog_name: DEFAULT_CATALOG_NAME.to_string(),
            schema_name: DEFAULT_SCHEMA_NAME.to_string(),
            table_name: table_name.to_string(),
            kind: Some(Kind::SetTableOptions(SetTableOptions {
                table_options: vec![api::v1::Option {
                    key: SKIP_WAL_KEY.to_string(),
                    value: "true".to_string(),
                }],
            })),
        },
    };
    let mut procedure = AlterTableProcedure::new_with_region_locks(
        table_id,
        alter_task,
        region_locks,
        ddl_context.clone(),
    )
    .unwrap();

    let error = procedure.on_prepare().await.unwrap_err();
    assert_matches!(error, Error::NoLeader { .. });
    let table_info = ddl_context
        .table_metadata_manager
        .table_info_manager()
        .get(table_id)
        .await
        .unwrap()
        .unwrap()
        .into_inner()
        .table_info;
    assert!(!table_info.meta.options.skip_wal);
}

#[tokio::test]
async fn test_enable_wal_rejects_noop_provider_before_updating_metadata() {
    let ddl_context = new_ddl_context(Arc::new(MockDatanodeManager::new(())));
    let table_name = "foo";
    let table_id = 1024;
    let mut task = test_create_table_task(table_name, table_id);
    task.table_info.meta.options.skip_wal = true;
    task.table_info
        .meta
        .options
        .extra_options
        .insert(SKIP_WAL_KEY.to_string(), "true".to_string());
    let table_route = prepare_table_route(table_id);
    let region_locks = table_route
        .region_routes()
        .unwrap()
        .iter()
        .map(|route| route.region.id)
        .collect();
    let region_wal_options = HashMap::from([
        (1, WalOptions::Noop),
        (2, WalOptions::Noop),
        (3, WalOptions::Noop),
    ]);
    ddl_context
        .table_metadata_manager
        .create_table_metadata(task.table_info, table_route, region_wal_options)
        .await
        .unwrap();

    let alter_task = AlterTableTask {
        alter_table: AlterTableExpr {
            catalog_name: DEFAULT_CATALOG_NAME.to_string(),
            schema_name: DEFAULT_SCHEMA_NAME.to_string(),
            table_name: table_name.to_string(),
            kind: Some(Kind::SetTableOptions(SetTableOptions {
                table_options: vec![api::v1::Option {
                    key: SKIP_WAL_KEY.to_string(),
                    value: "false".to_string(),
                }],
            })),
        },
    };
    let mut procedure = AlterTableProcedure::new_with_region_locks(
        table_id,
        alter_task,
        region_locks,
        ddl_context.clone(),
    )
    .unwrap();

    let error = procedure.on_prepare().await.unwrap_err();
    assert_matches!(error, Error::Unsupported { .. });
    assert!(
        error
            .to_string()
            .contains("without an existing WAL provider")
    );
    let table_info = ddl_context
        .table_metadata_manager
        .table_info_manager()
        .get(table_id)
        .await
        .unwrap()
        .unwrap()
        .into_inner()
        .table_info;
    assert!(table_info.meta.options.skip_wal);
}

#[tokio::test]
async fn test_enable_wal_accepts_legacy_raft_regions_without_wal_options() {
    let ddl_context = new_ddl_context(Arc::new(MockDatanodeManager::new(())));
    let table_name = "legacy_raft";
    let table_id = 1024;
    let mut task = test_create_table_task(table_name, table_id);
    task.table_info.meta.options.skip_wal = true;
    task.table_info
        .meta
        .options
        .extra_options
        .insert(SKIP_WAL_KEY.to_string(), "true".to_string());
    let table_route = prepare_table_route(table_id);
    let region_locks = table_route
        .region_routes()
        .unwrap()
        .iter()
        .map(|route| route.region.id)
        .collect();
    ddl_context
        .table_metadata_manager
        .create_table_metadata(task.table_info, table_route, HashMap::new())
        .await
        .unwrap();

    let alter_task = AlterTableTask {
        alter_table: AlterTableExpr {
            catalog_name: DEFAULT_CATALOG_NAME.to_string(),
            schema_name: DEFAULT_SCHEMA_NAME.to_string(),
            table_name: table_name.to_string(),
            kind: Some(Kind::SetTableOptions(SetTableOptions {
                table_options: vec![api::v1::Option {
                    key: SKIP_WAL_KEY.to_string(),
                    value: "false".to_string(),
                }],
            })),
        },
    };
    let mut procedure = AlterTableProcedure::new_with_region_locks(
        table_id,
        alter_task,
        region_locks,
        ddl_context.clone(),
    )
    .unwrap();

    procedure.on_prepare().await.unwrap();
    procedure.on_update_metadata().await.unwrap();
    let table_info = ddl_context
        .table_metadata_manager
        .table_info_manager()
        .get(table_id)
        .await
        .unwrap()
        .unwrap()
        .into_inner()
        .table_info;
    assert!(!table_info.meta.options.skip_wal);
}

#[tokio::test]
async fn test_enable_wal_updates_metadata_and_region_request() {
    let (tx, mut rx) = mpsc::channel(8);
    let node_manager = Arc::new(MockDatanodeManager::new(DatanodeWatcher::new(tx)));
    let ddl_context = new_ddl_context(node_manager);
    let table_name = "foo";
    let table_id = 1024;
    let mut task = test_create_table_task(table_name, table_id);
    task.table_info.meta.options.skip_wal = true;
    task.table_info
        .meta
        .options
        .extra_options
        .insert(SKIP_WAL_KEY.to_string(), "true".to_string());
    let table_route = prepare_table_route(table_id);
    let region_locks = table_route
        .region_routes()
        .unwrap()
        .iter()
        .map(|route| route.region.id)
        .collect();
    let region_wal_options = HashMap::from([
        (1, WalOptions::RaftEngine),
        (
            2,
            WalOptions::Kafka(KafkaWalOptions::new("topic-2".to_string())),
        ),
        (
            3,
            WalOptions::ObjectStore(ObjectStoreWalOptions::new("wal".to_string())),
        ),
    ]);
    ddl_context
        .table_metadata_manager
        .create_table_metadata(task.table_info, table_route, region_wal_options)
        .await
        .unwrap();

    let alter_task = AlterTableTask {
        alter_table: AlterTableExpr {
            catalog_name: DEFAULT_CATALOG_NAME.to_string(),
            schema_name: DEFAULT_SCHEMA_NAME.to_string(),
            table_name: table_name.to_string(),
            kind: Some(Kind::SetTableOptions(SetTableOptions {
                table_options: vec![api::v1::Option {
                    key: SKIP_WAL_KEY.to_string(),
                    value: "false".to_string(),
                }],
            })),
        },
    };
    let mut procedure = AlterTableProcedure::new_with_region_locks(
        table_id,
        alter_task,
        region_locks,
        ddl_context.clone(),
    )
    .unwrap();

    procedure.on_prepare().await.unwrap();
    let persisted: serde_json::Value = serde_json::from_str(&procedure.dump().unwrap()).unwrap();
    assert_eq!("UpdateMetadata", persisted["state"]);

    let Some(alter_request::Kind::SetTableOptions(options)) =
        procedure.make_region_alter_kind().unwrap()
    else {
        unreachable!();
    };
    assert_eq!(1, options.table_options.len());
    assert_eq!(SKIP_WAL_KEY, options.table_options[0].key);
    assert_eq!("false", options.table_options[0].value);

    procedure.on_update_metadata().await.unwrap();
    let table_info = ddl_context
        .table_metadata_manager
        .table_info_manager()
        .get(table_id)
        .await
        .unwrap()
        .unwrap()
        .into_inner()
        .table_info;
    assert!(!table_info.meta.options.skip_wal);
    assert_eq!(
        Some("false"),
        table_info
            .meta
            .options
            .extra_options
            .get(SKIP_WAL_KEY)
            .map(String::as_str)
    );

    let provider = Arc::new(MockContextProvider::default());
    procedure
        .submit_alter_region_requests(ProcedureId::random(), provider.as_ref())
        .await
        .unwrap();
    let mut requests = Vec::new();
    while let Ok(request) = rx.try_recv() {
        requests.push(request);
    }
    requests.sort_unstable_by_key(|(peer, _)| peer.id);
    let expected = [
        (1, RegionId::new(table_id, 1)),
        (2, RegionId::new(table_id, 2)),
        (3, RegionId::new(table_id, 3)),
        (4, RegionId::new(table_id, 2)),
        (5, RegionId::new(table_id, 1)),
    ];
    assert_eq!(expected.len(), requests.len());
    for ((peer, request), (peer_id, region_id)) in requests.into_iter().zip(expected) {
        assert_skip_wal_alter_request(peer, request, peer_id, region_id, false);
    }
}

#[tokio::test]
async fn test_skip_wal_updates_metadata_before_all_replicas() {
    let (tx, mut rx) = mpsc::channel(8);
    let node_manager = Arc::new(MockDatanodeManager::new(DatanodeWatcher::new(tx)));
    let ddl_context = new_ddl_context(node_manager);
    let table_name = "foo";
    let table_id = 1024;
    let task = test_create_table_task(table_name, table_id);
    ddl_context
        .table_metadata_manager
        .create_table_metadata(
            task.table_info,
            prepare_table_route(table_id),
            HashMap::new(),
        )
        .await
        .unwrap();

    let alter_task = AlterTableTask {
        alter_table: AlterTableExpr {
            catalog_name: DEFAULT_CATALOG_NAME.to_string(),
            schema_name: DEFAULT_SCHEMA_NAME.to_string(),
            table_name: table_name.to_string(),
            kind: Some(Kind::SetTableOptions(SetTableOptions {
                table_options: vec![api::v1::Option {
                    key: SKIP_WAL_KEY.to_string(),
                    value: "true".to_string(),
                }],
            })),
        },
    };

    let region_locks = prepare_table_route(table_id)
        .region_routes()
        .unwrap()
        .iter()
        .map(|route| route.region.id)
        .collect();
    let mut procedure = AlterTableProcedure::new_with_region_locks(
        table_id,
        alter_task,
        region_locks,
        ddl_context.clone(),
    )
    .unwrap();
    procedure.on_prepare().await.unwrap();
    let persisted: serde_json::Value = serde_json::from_str(&procedure.dump().unwrap()).unwrap();
    assert_eq!("UpdateMetadata", persisted["state"]);
    assert!(persisted.get("alter_regions_after_metadata").is_none());

    procedure.on_update_metadata().await.unwrap();
    // A crash can happen after the metadata transaction commits but before
    // the procedure state is persisted. Replaying this step must be safe.
    procedure.on_update_metadata().await.unwrap();
    let table_info = ddl_context
        .table_metadata_manager
        .table_info_manager()
        .get(table_id)
        .await
        .unwrap()
        .unwrap()
        .into_inner()
        .table_info;
    assert!(table_info.meta.options.skip_wal);
    let persisted: serde_json::Value = serde_json::from_str(&procedure.dump().unwrap()).unwrap();
    assert_eq!("SubmitAlterRegionRequests", persisted["state"]);

    let provider = Arc::new(MockContextProvider::default());
    procedure
        .submit_alter_region_requests(ProcedureId::random(), provider.as_ref())
        .await
        .unwrap();
    let mut requests = Vec::new();
    while let Ok(request) = rx.try_recv() {
        requests.push(request);
    }
    requests.sort_unstable_by_key(|(peer, _)| peer.id);
    assert_eq!(5, requests.len());
    let expected = [
        (1, RegionId::new(table_id, 1)),
        (2, RegionId::new(table_id, 2)),
        (3, RegionId::new(table_id, 3)),
        (4, RegionId::new(table_id, 2)),
        (5, RegionId::new(table_id, 1)),
    ];
    for ((peer, request), (peer_id, region_id)) in requests.into_iter().zip(expected) {
        assert_alter_request(peer, request, peer_id, region_id);
    }
}

async fn prepare_alter_table_procedure(
    node_manager: NodeManagerRef,
) -> (AlterTableProcedure, ProcedureId) {
    prepare_alter_table_procedure_in_context(new_ddl_context(node_manager)).await
}

async fn prepare_alter_table_procedure_in_context(
    ddl_context: DdlContext,
) -> (AlterTableProcedure, ProcedureId) {
    common_telemetry::init_default_ut_logging();
    let table_id = 1024;
    let table_name = "foo";
    let task = test_create_table_task(table_name, table_id);
    // Puts a value to table name key.
    ddl_context
        .table_metadata_manager
        .create_table_metadata(
            task.table_info.clone(),
            prepare_table_route(table_id),
            HashMap::new(),
        )
        .await
        .unwrap();

    let alter_table_task = AlterTableTask {
        alter_table: AlterTableExpr {
            catalog_name: DEFAULT_CATALOG_NAME.to_string(),
            schema_name: DEFAULT_SCHEMA_NAME.to_string(),
            table_name: table_name.to_string(),
            kind: Some(Kind::DropColumns(DropColumns {
                drop_columns: vec![DropColumn {
                    name: "cpu".to_string(),
                }],
            })),
        },
    };
    let procedure_id = ProcedureId::random();
    let mut procedure =
        AlterTableProcedure::new(table_id, alter_table_task, ddl_context.clone()).unwrap();
    procedure.on_prepare().await.unwrap();
    (procedure, procedure_id)
}

#[tokio::test]
async fn test_on_submit_alter_request_with_partial_success_retryable() {
    let node_manager = Arc::new(MockDatanodeManager::new(PartialSuccessDatanodeHandler {
        retryable: true,
    }));
    let provider = Arc::new(MockContextProvider::default());
    let (mut procedure, procedure_id) = prepare_alter_table_procedure(node_manager).await;
    let result = procedure
        .submit_alter_region_requests(procedure_id, provider.as_ref())
        .await
        .unwrap_err();
    assert!(result.is_retry_later());
    assert!(!result.need_clean_poisons());

    // Submits again
    let result = procedure
        .submit_alter_region_requests(procedure_id, provider.as_ref())
        .await
        .unwrap_err();
    assert!(result.is_retry_later());
    assert!(!result.need_clean_poisons());
}

#[tokio::test]
async fn test_alter_keeps_poison_after_partial_success() {
    let (tx, _rx) = mpsc::channel(8);
    // Only the first region succeeds. All regions fail on the next attempt.
    let first = AtomicBool::new(true);
    let handler = DatanodeWatcher::new(tx).with_handler(move |_, _| {
        if first.swap(false, Ordering::Relaxed) {
            return Ok(RegionResponse::new(0));
        }
        Err(Error::retry_later(
            crate::error::UnexpectedSnafu {
                err_msg: "region unavailable",
            }
            .build(),
        ))
    });
    let mut ddl = new_ddl_context(Arc::new(MockDatanodeManager::new(handler)));
    let table = test_create_table_task("foo", 1024);
    create_physical_table_metadata(&ddl, table.table_info, prepare_table_route(1024)).await;
    let mut procedure =
        AlterTableProcedure::new(1024, test_alter_table_task("foo"), ddl.clone()).unwrap();
    procedure.on_prepare().await.unwrap();
    let checkpoint = procedure.dump().unwrap();
    let id = ProcedureId::random();
    let provider = MockContextProvider::default();
    for _ in 0..2 {
        let err = procedure
            .submit_alter_region_requests(id, &provider)
            .await
            .unwrap_err();
        assert!(err.is_retry_later());
        assert!(!err.need_clean_poisons());
    }

    // Recovery resumes from the checkpoint taken before the first dispatch.
    for retryable in [true, false] {
        ddl.node_manager = Arc::new(MockDatanodeManager::new(AllFailureDatanodeHandler {
            retryable,
        }));
        let mut recovered = AlterTableProcedure::from_json(&checkpoint, ddl.clone()).unwrap();
        let err = recovered
            .submit_alter_region_requests(id, &provider)
            .await
            .unwrap_err();
        assert_eq!(retryable, err.is_retry_later());
        assert!(!err.need_clean_poisons());
    }
}

#[tokio::test]
async fn test_on_submit_alter_request_with_partial_success_non_retryable() {
    let node_manager = Arc::new(MockDatanodeManager::new(PartialSuccessDatanodeHandler {
        retryable: false,
    }));
    let provider = Arc::new(MockContextProvider::default());
    let (mut procedure, procedure_id) = prepare_alter_table_procedure(node_manager).await;
    let result = procedure
        .submit_alter_region_requests(procedure_id, provider.as_ref())
        .await
        .unwrap();
    assert_matches!(result, Status::Poisoned { .. });

    // submits again
    let result = procedure
        .submit_alter_region_requests(procedure_id, provider.as_ref())
        .await
        .unwrap();
    assert_matches!(result, Status::Poisoned { .. });
}

#[tokio::test]
async fn test_on_submit_alter_request_with_all_failure_retrybale() {
    common_telemetry::init_default_ut_logging();
    let node_manager = Arc::new(MockDatanodeManager::new(AllFailureDatanodeHandler {
        retryable: true,
    }));
    let provider = Arc::new(MockContextProvider::default());
    let (mut procedure, procedure_id) = prepare_alter_table_procedure(node_manager).await;
    let err = procedure
        .submit_alter_region_requests(procedure_id, provider.as_ref())
        .await
        .unwrap_err();
    assert!(err.is_retry_later());
    // Potentially submitted errors must keep the poison in case a datanode applied the alter.
    assert!(!err.need_clean_poisons());
    // submits again
    let err = procedure
        .submit_alter_region_requests(procedure_id, provider.as_ref())
        .await
        .unwrap_err();
    assert!(err.is_retry_later());
    assert!(!err.need_clean_poisons());
}

#[tokio::test]
async fn test_on_submit_alter_request_with_all_failure_non_retrybale() {
    common_telemetry::init_default_ut_logging();
    let node_manager = Arc::new(MockDatanodeManager::new(AllFailureDatanodeHandler {
        retryable: false,
    }));
    let provider = Arc::new(MockContextProvider::default());
    let (mut procedure, procedure_id) = prepare_alter_table_procedure(node_manager).await;
    let err = procedure
        .submit_alter_region_requests(procedure_id, provider.as_ref())
        .await
        .unwrap_err();
    assert_matches!(err, Error::AbortProcedure { .. });
    assert!(!err.is_retry_later());
    assert!(!err.need_clean_poisons());

    // submits again
    let err = procedure
        .submit_alter_region_requests(procedure_id, provider.as_ref())
        .await
        .unwrap_err();
    assert_matches!(err, Error::AbortProcedure { .. });
    assert!(!err.is_retry_later());
    assert!(!err.need_clean_poisons());
}

#[derive(Debug)]
struct NotSubmittedError {
    retryable: bool,
    may_have_been_submitted: bool,
}

impl std::fmt::Display for NotSubmittedError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "request not submitted")
    }
}

impl std::error::Error for NotSubmittedError {}

impl common_error::ext::StackError for NotSubmittedError {
    fn debug_fmt(&self, _layer: usize, buf: &mut Vec<String>) {
        buf.push(self.to_string());
    }

    fn next(&self) -> Option<&dyn common_error::ext::StackError> {
        None
    }
}

impl ErrorExt for NotSubmittedError {
    fn status_code(&self) -> StatusCode {
        if self.retryable {
            StatusCode::Internal
        } else {
            StatusCode::InvalidArguments
        }
    }

    fn as_any(&self) -> &dyn std::any::Any {
        self
    }

    fn retry_hint(&self) -> common_error::ext::RetryHint {
        if self.retryable {
            common_error::ext::RetryHint::Retryable
        } else {
            common_error::ext::RetryHint::NonRetryable
        }
    }

    fn submission_disposition(&self) -> common_error::ext::SubmissionDisposition {
        if self.may_have_been_submitted {
            common_error::ext::SubmissionDisposition::PotentiallySubmitted
        } else {
            common_error::ext::SubmissionDisposition::NotSubmitted
        }
    }
}

#[derive(Clone)]
struct AllUnsubmittedDatanodeHandler {
    retryable: bool,
    first_attempt_uncertain: Option<Arc<AtomicBool>>,
    /// When set, only this peer returns `NotSubmitted`; other peers return `PotentiallySubmitted`.
    unsubmitted_peer_id: Option<u64>,
}

#[async_trait::async_trait]
impl crate::test_util::MockDatanodeHandler for AllUnsubmittedDatanodeHandler {
    async fn handle(&self, peer: &Peer, _request: RegionRequest) -> Result<RegionResponse> {
        let may_have_been_submitted = self
            .first_attempt_uncertain
            .as_ref()
            .is_some_and(|flag| flag.load(Ordering::Relaxed))
            || self
                .unsubmitted_peer_id
                .is_some_and(|only_id| peer.id != only_id);
        Err(Error::External {
            source: common_error::ext::BoxedError::new(NotSubmittedError {
                retryable: self.retryable,
                may_have_been_submitted,
            }),
            location: snafu::Location::default(),
        })
    }

    async fn handle_query(
        &self,
        _peer: &Peer,
        _request: common_query::request::QueryRequest,
    ) -> Result<common_recordbatch::SendableRecordBatchStream> {
        unreachable!()
    }
}

#[tokio::test]
async fn test_on_submit_alter_request_all_unsubmitted_cleans_poisons() {
    for retryable in [true, false] {
        let node_manager = Arc::new(MockDatanodeManager::new(AllUnsubmittedDatanodeHandler {
            retryable,
            first_attempt_uncertain: None,
            unsubmitted_peer_id: None,
        }));
        let provider = Arc::new(MockContextProvider::default());
        let (mut procedure, procedure_id) = prepare_alter_table_procedure(node_manager).await;
        let err = procedure
            .submit_alter_region_requests(procedure_id, provider.as_ref())
            .await
            .unwrap_err();
        assert_eq!(err.is_retry_later(), retryable);
        assert!(err.need_clean_poisons());
    }
}

#[tokio::test]
async fn test_mixed_unsubmitted_and_potentially_submitted_keeps_poison() {
    for retryable in [true, false] {
        let node_manager = Arc::new(MockDatanodeManager::new(AllUnsubmittedDatanodeHandler {
            retryable,
            first_attempt_uncertain: None,
            unsubmitted_peer_id: Some(1),
        }));
        let provider = Arc::new(MockContextProvider::default());
        let (mut procedure, procedure_id) = prepare_alter_table_procedure(node_manager).await;
        let err = procedure
            .submit_alter_region_requests(procedure_id, provider.as_ref())
            .await
            .unwrap_err();
        assert_eq!(err.is_retry_later(), retryable);
        assert!(!err.need_clean_poisons());
    }
}

#[tokio::test]
async fn test_unsubmitted_retry_keeps_poison_after_ambiguous_dispatch() {
    for retryable in [true, false] {
        let uncertain = Arc::new(AtomicBool::new(true));
        let node_manager = Arc::new(MockDatanodeManager::new(AllUnsubmittedDatanodeHandler {
            retryable,
            first_attempt_uncertain: Some(uncertain.clone()),
            unsubmitted_peer_id: None,
        }));
        let ddl_context = new_ddl_context(node_manager);
        let provider = MockContextProvider::default();
        let (mut procedure, procedure_id) =
            prepare_alter_table_procedure_in_context(ddl_context.clone()).await;

        for _ in 0..2 {
            let err = procedure
                .submit_alter_region_requests(procedure_id, &provider)
                .await
                .unwrap_err();
            assert_eq!(err.is_retry_later(), retryable);
            assert!(!err.need_clean_poisons());
            uncertain.store(false, Ordering::Relaxed);
        }

        let mut restored =
            AlterTableProcedure::from_json(&procedure.dump().unwrap(), ddl_context).unwrap();
        let err = restored
            .submit_alter_region_requests(procedure_id, &provider)
            .await
            .unwrap_err();
        assert_eq!(err.is_retry_later(), retryable);
        assert!(!err.need_clean_poisons());
    }
}

#[tokio::test]
async fn test_region_first_alter_defers_poison_cleanup_until_metadata_commits() {
    let node_manager = Arc::new(MockDatanodeManager::new(
        crate::ddl::test_util::datanode_handler::NaiveDatanodeHandler,
    ));
    let provider = Arc::new(MockContextProvider::default());
    let (mut procedure, procedure_id) = prepare_alter_table_procedure(node_manager).await;
    let status = procedure
        .submit_alter_region_requests(procedure_id, provider.as_ref())
        .await
        .unwrap();
    assert_matches!(
        status,
        Status::Executing {
            persist: true,
            clean_poisons: false,
        }
    );
    let status = procedure.on_update_metadata().await.unwrap();
    assert_matches!(
        status,
        Status::Executing {
            persist: true,
            clean_poisons: true,
        }
    );
}

#[tokio::test]
async fn test_region_first_alter_keeps_poison_when_catalog_write_fails() {
    use crate::kv_backend::memory::MemoryKvBackend;
    use crate::kv_backend::read_only::ReadOnlyKvBackend;
    use crate::test_util::new_ddl_context_with_kv_backend;

    let nodes = Arc::new(MockDatanodeManager::new(
        crate::ddl::test_util::datanode_handler::NaiveDatanodeHandler,
    ));
    let kv = Arc::new(MemoryKvBackend::new());
    let writable = new_ddl_context_with_kv_backend(nodes.clone(), kv.clone());
    let (mut procedure, procedure_id) =
        prepare_alter_table_procedure_in_context(writable.clone()).await;
    let before_dispatch = procedure.dump().unwrap();
    let provider = MockContextProvider::default();
    let status = procedure
        .submit_alter_region_requests(procedure_id, &provider)
        .await
        .unwrap();
    assert!(!status.need_clean_poisons());

    let readonly = new_ddl_context_with_kv_backend(nodes, Arc::new(ReadOnlyKvBackend::new(kv)));
    let mut restored =
        AlterTableProcedure::from_json(&procedure.dump().unwrap(), readonly).unwrap();
    let err = restored.on_update_metadata().await.unwrap_err();
    assert_matches!(err, Error::ReadOnlyKvBackend { .. });
    assert!(!err.need_clean_poisons());
    let key = table_poison_key(1024).to_string();
    assert_eq!(
        provider.poison_manager().get_poison(&key).await.unwrap(),
        Some(procedure_id.to_string())
    );
    let catalog = writable
        .table_metadata_manager
        .table_info_manager()
        .get(1024)
        .await
        .unwrap()
        .unwrap();
    assert!(
        catalog
            .table_info
            .meta
            .schema
            .column_schema_by_name("cpu")
            .is_some()
    );

    let mut competing = AlterTableProcedure::from_json(&before_dispatch, writable).unwrap();
    let err = competing
        .submit_alter_region_requests(ProcedureId::random(), &provider)
        .await
        .unwrap_err();
    assert_matches!(err, Error::PutPoison { .. });
}

#[tokio::test]
async fn test_on_submit_alter_request_with_exist_poison() {
    common_telemetry::init_default_ut_logging();
    let node_manager = Arc::new(MockDatanodeManager::new(AllFailureDatanodeHandler {
        retryable: false,
    }));
    let provider = Arc::new(MockContextProvider::default());
    let (mut procedure, procedure_id) = prepare_alter_table_procedure(node_manager).await;

    let table_id = 1024;
    let key = table_poison_key(table_id).to_string();
    let another_procedure_id = ProcedureId::random();
    provider
        .poison_manager()
        .try_put_poison(key, another_procedure_id.to_string())
        .await
        .unwrap();

    procedure.on_prepare().await.unwrap();
    let err = procedure
        .submit_alter_region_requests(procedure_id, provider.as_ref())
        .await
        .unwrap_err();
    assert_matches!(err, Error::PutPoison { .. });
}

#[tokio::test]
async fn test_annotation_alter_is_metadata_only() {
    for (key, value) in [
        ("greptime.semantic.signal_type", "metric"),
        (table::requests::REPARTITION_PARTITION_NUM_HINT_KEY, "8"),
    ] {
        let (tx, mut rx) = mpsc::channel(8);
        let node_manager = Arc::new(MockDatanodeManager::new(DatanodeWatcher::new(tx)));
        let ddl_context = new_ddl_context(node_manager);
        let table_id = 1024;
        let table_name = "foo";
        let task = test_create_table_task(table_name, table_id);
        ddl_context
            .table_metadata_manager
            .create_table_metadata(
                task.table_info.clone(),
                prepare_table_route(table_id),
                HashMap::new(),
            )
            .await
            .unwrap();

        let alter_table_task = AlterTableTask {
            alter_table: AlterTableExpr {
                catalog_name: DEFAULT_CATALOG_NAME.to_string(),
                schema_name: DEFAULT_SCHEMA_NAME.to_string(),
                table_name: table_name.to_string(),
                kind: Some(Kind::SetTableOptions(SetTableOptions {
                    table_options: vec![api::v1::Option {
                        key: key.to_string(),
                        value: value.to_string(),
                    }],
                })),
            },
        };
        let mut procedure =
            AlterTableProcedure::new(table_id, alter_table_task, ddl_context.clone()).unwrap();
        execute_procedure_until_done(&mut procedure).await;

        // Metadata-only: no region request reaches any datanode.
        rx.try_recv().unwrap_err();

        let table_info = ddl_context
            .table_metadata_manager
            .table_info_manager()
            .get(table_id)
            .await
            .unwrap()
            .unwrap()
            .into_inner()
            .table_info;
        assert_eq!(
            table_info.meta.options.extra_options.get(key),
            Some(&value.to_string())
        );
        for _ in 0..2 {
            let task = AlterTableTask {
                alter_table: AlterTableExpr {
                    catalog_name: DEFAULT_CATALOG_NAME.to_string(),
                    schema_name: DEFAULT_SCHEMA_NAME.to_string(),
                    table_name: table_name.to_string(),
                    kind: Some(Kind::UnsetTableOptions(api::v1::UnsetTableOptions {
                        keys: vec![key.to_string()],
                    })),
                },
            };
            let mut procedure =
                AlterTableProcedure::new(table_id, task, ddl_context.clone()).unwrap();
            execute_procedure_until_done(&mut procedure).await;
            rx.try_recv().unwrap_err();
            let info = ddl_context
                .table_metadata_manager
                .table_info_manager()
                .get(table_id)
                .await
                .unwrap()
                .unwrap()
                .into_inner()
                .table_info;
            assert!(!info.meta.options.extra_options.contains_key(key));
        }
    }
}

/// Builds the persisted partition expression `ts < <millis>` in the format the
/// partition crate writes to region metadata.
fn test_ts_partition_bound(millis: i64) -> String {
    format!(
        r#"{{"Expr":{{"lhs":{{"Column":"ts"}},"op":"Lt","rhs":{{"Value":{{"Timestamp":{{"value":{millis},"unit":"Millisecond"}}}}}}}}}}"#
    )
}

fn test_partitioned_table_route(table_id: u32, region_bounds: &[i64]) -> TableRouteValue {
    TableRouteValue::physical(
        region_bounds
            .iter()
            .enumerate()
            .map(|(index, bound)| RegionRoute {
                region: Region {
                    id: RegionId::new(table_id, index as u32 + 1),
                    partition_expr: test_ts_partition_bound(*bound),
                    ..Default::default()
                },
                leader_peer: Some(Peer::empty(index as u64 + 1)),
                ..Default::default()
            })
            .collect(),
    )
}

fn test_widen_ts_unit_task(table_name: &str, target_type: ColumnDataType) -> AlterTableTask {
    AlterTableTask {
        alter_table: AlterTableExpr {
            catalog_name: DEFAULT_CATALOG_NAME.to_string(),
            schema_name: DEFAULT_SCHEMA_NAME.to_string(),
            table_name: table_name.to_string(),
            kind: Some(Kind::ModifyColumnTypes(api::v1::ModifyColumnTypes {
                modify_column_types: vec![api::v1::ModifyColumnType {
                    column_name: "ts".to_string(),
                    target_type: target_type as i32,
                    target_type_extension: None,
                }],
            })),
        },
    }
}

#[tokio::test]
async fn test_widen_ts_unit_rejects_incompatible_partition_bounds_before_altering() {
    let node_manager = Arc::new(MockDatanodeManager::new(()));
    let ddl_context = new_ddl_context(node_manager);
    let table_name = "foo";
    let table_id = 1024;
    let task = test_create_table_task(table_name, table_id);

    // Region 1 holds 2024-01-01, which fits nanoseconds. Region 2 holds 3000-01-01,
    // which fits milliseconds but overflows nanoseconds.
    let routes = test_partitioned_table_route(table_id, &[1_704_067_200_000, 32_503_680_000_000]);
    ddl_context
        .table_metadata_manager
        .create_table_metadata(task.table_info.clone(), routes.clone(), HashMap::new())
        .await
        .unwrap();

    let task = test_widen_ts_unit_task(table_name, ColumnDataType::TimestampNanosecond);
    let mut procedure = AlterTableProcedure::new(table_id, task, ddl_context.clone()).unwrap();
    let err = procedure.on_prepare().await.unwrap_err();

    assert_matches!(err, Error::PartitionExprIncompatible { .. });
    assert_eq!(err.status_code(), StatusCode::InvalidArguments);
    // The rejection names the offending region and column.
    assert!(
        err.to_string().contains("4398046511106"),
        "unexpected error: {err}"
    );
    assert!(err.to_string().contains("'ts'"), "unexpected error: {err}");

    // The rejected ALTER left the table schema and the whole route unchanged.
    let table_info = ddl_context
        .table_metadata_manager
        .table_info_manager()
        .get(table_id)
        .await
        .unwrap()
        .unwrap()
        .into_inner()
        .table_info;
    assert_eq!(
        table_info
            .meta
            .schema
            .column_schema_by_name("ts")
            .unwrap()
            .data_type,
        ConcreteDataType::timestamp_millisecond_datatype()
    );
    let (physical_table_id, physical_table_route) = ddl_context
        .table_metadata_manager
        .table_route_manager()
        .get_physical_table_route(table_id)
        .await
        .unwrap();
    assert_eq!(physical_table_id, table_id);
    assert_eq!(
        routes,
        TableRouteValue::physical(physical_table_route.region_routes)
    );
}

#[tokio::test]
async fn test_widen_ts_unit_with_compatible_partition_bounds_completes() {
    let node_manager = Arc::new(MockDatanodeManager::new(()));
    let ddl_context = new_ddl_context(node_manager);
    let table_name = "foo";
    let table_id = 1024;
    let task = test_create_table_task(table_name, table_id);

    // Both persisted bounds fit nanoseconds.
    let routes = test_partitioned_table_route(table_id, &[0, 1_704_067_200_000]);
    ddl_context
        .table_metadata_manager
        .create_table_metadata(task.table_info.clone(), routes, HashMap::new())
        .await
        .unwrap();

    let task = test_widen_ts_unit_task(table_name, ColumnDataType::TimestampNanosecond);
    let procedure_id = ProcedureId::random();
    let provider = Arc::new(MockContextProvider::default());
    let mut procedure = AlterTableProcedure::new(table_id, task, ddl_context.clone()).unwrap();
    procedure.on_prepare().await.unwrap();
    procedure
        .submit_alter_region_requests(procedure_id, provider.as_ref())
        .await
        .unwrap();
    procedure.mut_data().set_column_metadatas(vec![
        ColumnMetadata {
            column_schema: ColumnSchema::new(
                "ts",
                ConcreteDataType::timestamp_nanosecond_datatype(),
                false,
            ),
            semantic_type: SemanticType::Timestamp,
            column_id: 0,
        },
        ColumnMetadata {
            column_schema: ColumnSchema::new("host", ConcreteDataType::string_datatype(), false),
            semantic_type: SemanticType::Tag,
            column_id: 1,
        },
        ColumnMetadata {
            column_schema: ColumnSchema::new("cpu", ConcreteDataType::float64_datatype(), false),
            semantic_type: SemanticType::Field,
            column_id: 2,
        },
    ]);
    procedure.on_update_metadata().await.unwrap();

    let table_info = ddl_context
        .table_metadata_manager
        .table_info_manager()
        .get(table_id)
        .await
        .unwrap()
        .unwrap()
        .into_inner()
        .table_info;
    assert_eq!(
        table_info
            .meta
            .schema
            .column_schema_by_name("ts")
            .unwrap()
            .data_type,
        ConcreteDataType::timestamp_nanosecond_datatype()
    );
}

#[tokio::test]
async fn test_alter_physical_metric_table_sync_and_visible_column_ids() {
    use store_api::metric_engine_consts::{
        DATA_SCHEMA_TABLE_ID_COLUMN_NAME, DATA_SCHEMA_TSID_COLUMN_NAME,
    };
    use store_api::storage::consts::ReservedColumnId;

    use crate::ddl::test_util::test_create_physical_table_task;

    let (tx, mut rx) = mpsc::channel(8);
    let datanode_handler =
        DatanodeWatcher::new(tx).with_handler(|_peer: Peer, request: RegionRequest| {
            if let region_request::Body::Alter(req) = request.body.unwrap() {
                let mut response = RegionResponse::new(0);
                let region_id = RegionId::from(req.region_id);
                response.extensions.insert(
                    MANIFEST_INFO_EXTENSION_KEY.to_string(),
                    RegionManifestInfo::encode_list(&[(
                        region_id,
                        RegionManifestInfo::metric(3, 1, 2, 1),
                    )])
                    .unwrap(),
                );
                response.extensions.insert(
                    TABLE_COLUMN_METADATA_EXTENSION_KEY.to_string(),
                    ColumnMetadata::encode_list(&[
                        ColumnMetadata {
                            column_schema: ColumnSchema::new(
                                "ts",
                                ConcreteDataType::timestamp_millisecond_datatype(),
                                false,
                            ),
                            semantic_type: SemanticType::Timestamp,
                            column_id: 0,
                        },
                        ColumnMetadata {
                            column_schema: ColumnSchema::new(
                                "value",
                                ConcreteDataType::float64_datatype(),
                                false,
                            ),
                            semantic_type: SemanticType::Field,
                            column_id: 1,
                        },
                        ColumnMetadata {
                            column_schema: ColumnSchema::new(
                                DATA_SCHEMA_TABLE_ID_COLUMN_NAME,
                                ConcreteDataType::uint32_datatype(),
                                false,
                            ),
                            semantic_type: SemanticType::Tag,
                            column_id: ReservedColumnId::table_id(),
                        },
                        ColumnMetadata {
                            column_schema: ColumnSchema::new(
                                DATA_SCHEMA_TSID_COLUMN_NAME,
                                ConcreteDataType::uint64_datatype(),
                                false,
                            ),
                            semantic_type: SemanticType::Tag,
                            column_id: ReservedColumnId::tsid(),
                        },
                    ])
                    .unwrap(),
                );
                return Ok(response);
            }
            Ok(RegionResponse::new(0))
        });
    let node_manager = Arc::new(MockDatanodeManager::new(datanode_handler));
    let ddl_context = new_ddl_context(node_manager);
    let table_id = 1024;
    let table_name = "phy_metric";
    let mut create_task = test_create_physical_table_task(table_name);
    create_task.set_table_id(table_id);
    ddl_context
        .table_metadata_manager
        .create_table_metadata(
            create_task.table_info.clone(),
            prepare_table_route(table_id),
            HashMap::new(),
        )
        .await
        .unwrap();

    let alter_task = AlterTableTask {
        alter_table: AlterTableExpr {
            catalog_name: DEFAULT_CATALOG_NAME.to_string(),
            schema_name: DEFAULT_SCHEMA_NAME.to_string(),
            table_name: table_name.to_string(),
            kind: Some(Kind::SetTableOptions(SetTableOptions {
                table_options: vec![api::v1::Option {
                    key: TTL_KEY.to_string(),
                    value: "30d".to_string(),
                }],
            })),
        },
    };
    let procedure_id = ProcedureId::random();
    let provider = Arc::new(MockContextProvider::default());
    let mut procedure =
        AlterTableProcedure::new(table_id, alter_task, ddl_context.clone()).unwrap();
    procedure.on_prepare().await.unwrap();
    procedure
        .submit_alter_region_requests(procedure_id, provider.as_ref())
        .await
        .unwrap();

    let mut sent = Vec::new();
    for _ in 0..5 {
        sent.push(rx.try_recv().unwrap());
    }
    rx.try_recv().unwrap_err();
    sent.sort_unstable_by_key(|(peer, _)| peer.id);

    // Peers 4 and 5 are followers of regions 2 and 1 respectively; both must
    // receive MetricManifestInfo sync requests after the physical alter.
    let assert_metric_sync = |(peer, req): (Peer, RegionRequest), peer_id: u64, region_seq: u32| {
        assert_eq!(peer.id, peer_id);
        let Some(region_request::Body::Sync(sync)) = req.body else {
            panic!("expected Sync request, got {:?}", req.body);
        };
        assert_eq!(sync.region_id, RegionId::new(table_id, region_seq));
        let Some(ManifestInfo::MetricManifestInfo(info)) = sync.manifest_info else {
            panic!("expected MetricManifestInfo, got {:?}", sync.manifest_info);
        };
        assert_eq!(info.data_manifest_version, 3);
        assert_eq!(info.metadata_manifest_version, 2);
    };
    assert_metric_sync(sent.remove(4), 5, 1);
    assert_metric_sync(sent.remove(3), 4, 2);

    procedure.on_update_metadata().await.unwrap();

    let table_info = ddl_context
        .table_metadata_manager
        .table_info_manager()
        .get(table_id)
        .await
        .unwrap()
        .unwrap()
        .into_inner()
        .table_info;
    // Only visible schema columns belong in TableInfo::column_ids before any
    // logical table expands the physical schema with __table_id / __tsid.
    assert_eq!(table_info.meta.column_ids, vec![0, 1]);
}
