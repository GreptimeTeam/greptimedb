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
use std::sync::Arc;

use api::region::RegionResponse;
use api::v1::meta::Peer;
use api::v1::region::sync_request::ManifestInfo;
use api::v1::region::{MetricManifestInfo, RegionRequest, SyncRequest, region_request};
use api::v1::{ColumnDataType, SemanticType};
use common_catalog::consts::{DEFAULT_CATALOG_NAME, DEFAULT_SCHEMA_NAME};
use common_procedure::store::poison_store::PoisonStore;
use common_procedure::{Procedure, Status};
use common_procedure_test::{
    MockContextProvider, execute_procedure_until_done, new_test_procedure_context,
};
use datatypes::schema::COMMENT_KEY;
use store_api::metadata::ColumnMetadata;
use store_api::metric_engine_consts::{ALTER_PHYSICAL_EXTENSION_KEY, MANIFEST_INFO_EXTENSION_KEY};
use store_api::region_engine::RegionManifestInfo;
use store_api::storage::RegionId;
use store_api::storage::consts::ReservedColumnId;
use tokio::sync::mpsc;

use crate::ddl::alter_logical_tables::AlterLogicalTablesProcedure;
use crate::ddl::comment_on::CommentOnProcedure;
use crate::ddl::test_util::alter_table::TestAlterTableExprBuilder;
use crate::ddl::test_util::columns::TestColumnDefBuilder;
use crate::ddl::test_util::datanode_handler::DatanodeWatcher;
use crate::ddl::test_util::region_metadata::build_region_metadata;
use crate::ddl::test_util::{
    assert_column_name, create_logical_table, create_physical_table,
    create_physical_table_metadata, get_raw_table_info, test_column_metadatas,
    test_create_physical_table_task,
};
use crate::ddl::utils::metric_column_ids::invalidate_calibration;
use crate::error::Error::{AlterLogicalTablesInvalidArguments, TableNotFound};
use crate::error::Result;
use crate::key::table_name::TableNameKey;
use crate::key::table_route::{PhysicalTableRouteValue, TableRouteValue};
use crate::lock_key::TableLock;
use crate::rpc::ddl::{AlterTableTask, CommentObjectType, CommentOnTask};
use crate::rpc::router::{Region, RegionRoute};
use crate::test_util::{MockDatanodeManager, new_ddl_context};

pub(crate) fn make_alter_logical_table_add_column_task(
    schema: Option<&str>,
    table: &str,
    add_columns: Vec<String>,
) -> AlterTableTask {
    let add_columns = add_columns
        .into_iter()
        .map(|name| {
            TestColumnDefBuilder::default()
                .name(name)
                .data_type(ColumnDataType::String)
                .is_nullable(true)
                .semantic_type(SemanticType::Tag)
                .comment("new column".to_string())
                .build()
                .unwrap()
                .into()
        })
        .collect::<Vec<_>>();
    let mut alter_table = TestAlterTableExprBuilder::default();
    if let Some(schema) = schema {
        alter_table.schema_name(schema.to_string());
    }
    let alter_table = alter_table
        .table_name(table.to_string())
        .add_columns(add_columns)
        .add_if_not_exists(true)
        .build()
        .unwrap();

    AlterTableTask {
        alter_table: alter_table.into(),
    }
}

fn make_alter_logical_table_rename_task(
    schema: &str,
    table: &str,
    new_table_name: &str,
) -> AlterTableTask {
    let alter_table = TestAlterTableExprBuilder::default()
        .schema_name(schema.to_string())
        .table_name(table.to_string())
        .new_table_name(new_table_name.to_string())
        .build()
        .unwrap();

    AlterTableTask {
        alter_table: alter_table.into(),
    }
}

fn make_alters_request_handler(
    column_metadatas: Vec<ColumnMetadata>,
) -> impl Fn(Peer, RegionRequest) -> Result<RegionResponse> {
    move |_peer: Peer, request: RegionRequest| {
        if let region_request::Body::Alters(_) = request.body.unwrap() {
            let mut response = RegionResponse::new(0);
            // Default region id for physical table.
            let region_id = RegionId::new(1000, 1);
            response.extensions.insert(
                MANIFEST_INFO_EXTENSION_KEY.to_string(),
                RegionManifestInfo::encode_list(&[(
                    region_id,
                    RegionManifestInfo::metric(1, 0, 2, 0),
                )])
                .unwrap(),
            );
            response.extensions.insert(
                ALTER_PHYSICAL_EXTENSION_KEY.to_string(),
                ColumnMetadata::encode_list(&column_metadatas).unwrap(),
            );
            return Ok(response);
        }
        Ok(RegionResponse::new(0))
    }
}

fn assert_alters_request(
    peer: Peer,
    request: RegionRequest,
    expected_peer_id: u64,
    expected_region_ids: &[RegionId],
) {
    assert_eq!(peer.id, expected_peer_id,);
    let Some(region_request::Body::Alters(req)) = request.body else {
        unreachable!();
    };
    for (i, region_id) in expected_region_ids.iter().enumerate() {
        assert_eq!(
            req.requests[i].region_id,
            *region_id,
            "actual region id: {}",
            RegionId::from_u64(req.requests[i].region_id)
        );
    }
}

#[tokio::test]
async fn test_on_prepare_check_schema() {
    let node_manager = Arc::new(MockDatanodeManager::new(()));
    let ddl_context = new_ddl_context(node_manager);
    let tasks = vec![
        make_alter_logical_table_add_column_task(
            Some("schema1"),
            "table1",
            vec!["column1".to_string()],
        ),
        make_alter_logical_table_add_column_task(
            Some("schema2"),
            "table2",
            vec!["column2".to_string()],
        ),
    ];
    let physical_table_id = 1024u32;
    let mut procedure =
        AlterLogicalTablesProcedure::new(tasks, physical_table_id, vec![], ddl_context);
    let err = procedure.on_prepare().await.unwrap_err();
    assert_matches!(err, AlterLogicalTablesInvalidArguments { .. });
}

#[tokio::test]
async fn test_on_prepare_check_alter_kind() {
    let node_manager = Arc::new(MockDatanodeManager::new(()));
    let ddl_context = new_ddl_context(node_manager);
    let tasks = vec![make_alter_logical_table_rename_task(
        "schema1",
        "table1",
        "new_table1",
    )];
    let physical_table_id = 1024u32;
    let mut procedure =
        AlterLogicalTablesProcedure::new(tasks, physical_table_id, vec![], ddl_context);
    let err = procedure.on_prepare().await.unwrap_err();
    assert_matches!(err, AlterLogicalTablesInvalidArguments { .. });
}

#[tokio::test]
async fn test_on_prepare_different_physical_table() {
    let node_manager = Arc::new(MockDatanodeManager::new(()));
    let ddl_context = new_ddl_context(node_manager);

    let phy1_id = create_physical_table(&ddl_context, "phy1").await;
    create_logical_table(ddl_context.clone(), phy1_id, "table1").await;
    let phy2_id = create_physical_table(&ddl_context, "phy2").await;
    create_logical_table(ddl_context.clone(), phy2_id, "table2").await;

    let tasks = vec![
        make_alter_logical_table_add_column_task(None, "table1", vec!["column1".to_string()]),
        make_alter_logical_table_add_column_task(None, "table2", vec!["column2".to_string()]),
    ];

    let mut procedure = AlterLogicalTablesProcedure::new(tasks, phy1_id, vec![], ddl_context);
    let err = procedure.on_prepare().await.unwrap_err();
    assert_matches!(err, AlterLogicalTablesInvalidArguments { .. });
}

#[tokio::test]
async fn test_on_prepare_logical_table_not_exists() {
    let node_manager = Arc::new(MockDatanodeManager::new(()));
    let ddl_context = new_ddl_context(node_manager);

    // Creates physical table
    let phy_id = create_physical_table(&ddl_context, "phy").await;
    // Creates 3 logical tables
    create_logical_table(ddl_context.clone(), phy_id, "table1").await;

    let tasks = vec![
        make_alter_logical_table_add_column_task(None, "table1", vec!["column1".to_string()]),
        // table2 not exists
        make_alter_logical_table_add_column_task(None, "table2", vec!["column2".to_string()]),
    ];

    let mut procedure = AlterLogicalTablesProcedure::new(tasks, phy_id, vec![], ddl_context);
    let err = procedure.on_prepare().await.unwrap_err();
    assert_matches!(err, TableNotFound { .. });
}

#[tokio::test]
async fn test_overlapping_alter_rejected_before_dispatch() {
    let ddl = new_ddl_context(Arc::new(MockDatanodeManager::new(())));
    let id = create_physical_table(&ddl, "phy").await;
    let logical = create_logical_table(ddl.clone(), id, "cpu").await;
    // Another ALTER installed host after the frontend validated this batch.
    let mut task =
        make_alter_logical_table_add_column_task(None, "cpu", vec!["host".into(), "rack".into()]);
    let Some(api::v1::alter_table_expr::Kind::AddColumns(add)) = &mut task.alter_table.kind else {
        unreachable!()
    };
    add.add_columns[0].add_if_not_exists = false;
    let mut procedure = AlterLogicalTablesProcedure::new(vec![task], id, vec![logical], ddl);
    let err = procedure.on_prepare().await.unwrap_err();
    assert_matches!(
        err,
        crate::error::Error::Table {
            source: table::error::Error::ColumnExists { .. },
            ..
        }
    );
}

#[tokio::test]
async fn test_on_prepare() {
    let node_manager = Arc::new(MockDatanodeManager::new(()));
    let ddl_context = new_ddl_context(node_manager);

    // Creates physical table
    let phy_id = create_physical_table(&ddl_context, "phy").await;
    // Creates 3 logical tables
    create_logical_table(ddl_context.clone(), phy_id, "table1").await;
    create_logical_table(ddl_context.clone(), phy_id, "table2").await;
    create_logical_table(ddl_context.clone(), phy_id, "table3").await;

    let tasks = vec![
        make_alter_logical_table_add_column_task(None, "table1", vec!["column1".to_string()]),
        make_alter_logical_table_add_column_task(None, "table2", vec!["column2".to_string()]),
        make_alter_logical_table_add_column_task(None, "table3", vec!["column3".to_string()]),
    ];

    let mut procedure = AlterLogicalTablesProcedure::new(tasks, phy_id, vec![], ddl_context);
    let result = procedure.on_prepare().await;
    assert_matches!(
        result,
        Ok(Status::Executing {
            persist: true,
            clean_poisons: false
        })
    );
}

#[test]
fn test_restore_update_metadata_without_updated_on() {
    let ddl = new_ddl_context(Arc::new(MockDatanodeManager::new(())));
    // This UpdateMetadata checkpoint already has column IDs. It only exercises
    // the fallback for a missing batch timestamp.
    let json = include_str!(
        "../../../../../../tests/compatibility/meta/metric_column_ids/alter_logical_tables.json"
    );
    let procedure = AlterLogicalTablesProcedure::from_json(json, ddl.clone()).unwrap();
    let restored = AlterLogicalTablesProcedure::from_json(&procedure.dump().unwrap(), ddl).unwrap();
    let updates = |p: &AlterLogicalTablesProcedure| {
        p.build_update_metadata()
            .unwrap()
            .into_iter()
            .map(|(_, table)| table)
            .collect::<Vec<_>>()
    };
    assert_eq!(updates(&procedure), updates(&restored));
}

#[tokio::test]
async fn test_on_update_metadata() {
    common_telemetry::init_default_ut_logging();
    let (tx, mut rx) = mpsc::channel(8);
    let test_column_metadatas = test_column_metadatas(&["new_col", "mew_col"]);
    let datanode_handler =
        DatanodeWatcher::new(tx).with_handler(make_alters_request_handler(test_column_metadatas));
    let node_manager = Arc::new(MockDatanodeManager::new(datanode_handler));
    let ddl_context = new_ddl_context(node_manager);

    // Creates physical table
    let phy_id = create_physical_table(&ddl_context, "phy").await;
    // Creates 3 logical tables
    let logical_table1_id = create_logical_table(ddl_context.clone(), phy_id, "table1").await;
    let logical_table2_id = create_logical_table(ddl_context.clone(), phy_id, "table2").await;
    let logical_table3_id = create_logical_table(ddl_context.clone(), phy_id, "table3").await;
    create_logical_table(ddl_context.clone(), phy_id, "table4").await;
    create_logical_table(ddl_context.clone(), phy_id, "table5").await;

    let tasks = vec![
        make_alter_logical_table_add_column_task(None, "table1", vec!["new_col".to_string()]),
        make_alter_logical_table_add_column_task(None, "table2", vec!["mew_col".to_string()]),
        make_alter_logical_table_add_column_task(None, "table3", vec!["new_col".to_string()]),
    ];

    let mut procedure =
        AlterLogicalTablesProcedure::new(tasks, phy_id, vec![], ddl_context.clone());
    let mut status = procedure.on_prepare().await.unwrap();
    assert_matches!(
        status,
        Status::Executing {
            persist: true,
            clean_poisons: false
        }
    );

    let ctx = new_test_procedure_context();
    // on_submit_alter_region_requests
    status = procedure.execute(&ctx).await.unwrap();
    assert_matches!(
        status,
        Status::Executing {
            persist: true,
            clean_poisons: false
        }
    );
    // Replay a committed batch before the next checkpoint, both live and after recovery.
    let checkpoint = procedure.dump().unwrap();
    procedure.update_physical_table_metadata().await.unwrap();
    procedure.update_logical_tables_metadata().await.unwrap();
    let recovered =
        AlterLogicalTablesProcedure::from_json(&checkpoint, ddl_context.clone()).unwrap();
    for mut replay in [recovered, procedure] {
        status = replay.execute(&ctx).await.unwrap();
        assert_matches!(
            status,
            Status::Executing {
                persist: true,
                clean_poisons: true
            }
        );
    }
    let (peer, request) = rx.try_recv().unwrap();
    rx.try_recv().unwrap_err();
    assert_alters_request(
        peer,
        request,
        0,
        &[
            RegionId::new(logical_table1_id, 0),
            RegionId::new(logical_table2_id, 0),
            RegionId::new(logical_table3_id, 0),
        ],
    );

    let table_info = get_raw_table_info(&ddl_context, phy_id).await;
    assert_column_name(
        &table_info,
        &["ts", "value", "__table_id", "__tsid", "new_col", "mew_col"],
    );
    assert_eq!(
        table_info.meta.column_ids,
        vec![
            0,
            1,
            ReservedColumnId::table_id(),
            ReservedColumnId::tsid(),
            2,
            3
        ]
    );
}

/// Comments `value` on a physical table, adds a column through a logical table,
/// and returns the comment of `value` in the physical table info afterwards.
///
/// `region_comments` holds the comment each physical region reports for `value`.
async fn physical_comment_after_logical_alter(
    region_comments: &[Option<&'static str>],
) -> Option<String> {
    let (tx, _rx) = mpsc::channel(8);
    let comments = region_comments.to_vec();
    let handler = DatanodeWatcher::new(tx).with_handler(move |peer: Peer, request| {
        let mut columns = test_column_metadatas(&["new_col"]);
        if let Some(comment) = comments[peer.id as usize - 1] {
            columns[1]
                .column_schema
                .mut_metadata()
                .insert(COMMENT_KEY.to_string(), comment.to_string());
        }
        make_alters_request_handler(columns)(peer, request)
    });
    let node_manager = Arc::new(MockDatanodeManager::new(handler));
    let ddl_context = new_ddl_context(node_manager);

    let phy_id = 1000u32;
    let region_routes = (1..=region_comments.len() as u32)
        .map(|number| RegionRoute {
            region: Region::new_test(RegionId::new(phy_id, number)),
            leader_peer: Some(Peer::empty(number as u64)),
            ..Default::default()
        })
        .collect();
    let mut physical_task = test_create_physical_table_task("phy");
    physical_task.set_table_id(phy_id);
    create_physical_table_metadata(
        &ddl_context,
        physical_task.table_info.clone(),
        TableRouteValue::Physical(PhysicalTableRouteValue::new(region_routes)),
    )
    .await;
    create_logical_table(ddl_context.clone(), phy_id, "table1").await;

    let comment_task = CommentOnTask {
        catalog_name: DEFAULT_CATALOG_NAME.to_string(),
        schema_name: DEFAULT_SCHEMA_NAME.to_string(),
        object_type: CommentObjectType::Column,
        object_name: "phy".to_string(),
        column_name: Some("value".to_string()),
        object_id: None,
        comment: Some("stored".to_string()),
    };
    let mut comment_on = CommentOnProcedure::new(comment_task, ddl_context.clone());
    execute_procedure_until_done(&mut comment_on).await;

    let tasks = vec![make_alter_logical_table_add_column_task(
        None,
        "table1",
        vec!["new_col".to_string()],
    )];
    let mut procedure =
        AlterLogicalTablesProcedure::new(tasks, phy_id, vec![], ddl_context.clone());
    procedure.on_prepare().await.unwrap();
    procedure
        .execute(&new_test_procedure_context())
        .await
        .unwrap();
    procedure.update_physical_table_metadata().await.unwrap();

    let table_info = get_raw_table_info(&ddl_context, phy_id).await;
    table_info
        .meta
        .schema
        .column_schema_by_name("value")
        .unwrap()
        .column_comment()
        .cloned()
}

#[tokio::test]
async fn test_logical_alter_keeps_physical_column_comment() {
    // `COMMENT ON COLUMN` never reaches the region, no repartition involved.
    let comment = physical_comment_after_logical_alter(&[None]).await;
    assert_eq!(comment.as_deref(), Some("stored"));
}

#[tokio::test]
async fn test_logical_alter_with_different_region_comments() {
    // The second region was created by a split, after `COMMENT ON COLUMN`.
    let comment = physical_comment_after_logical_alter(&[None, Some("stored")]).await;
    assert_eq!(comment.as_deref(), Some("stored"));
}

#[tokio::test]
async fn test_on_part_duplicate_alter_request() {
    common_telemetry::init_default_ut_logging();
    let (tx, mut rx) = mpsc::channel(8);
    let column_metadatas = test_column_metadatas(&["col_0"]);
    let handler =
        DatanodeWatcher::new(tx).with_handler(make_alters_request_handler(column_metadatas));
    let node_manager = Arc::new(MockDatanodeManager::new(handler));
    let mut ddl_context = new_ddl_context(node_manager);

    // Creates physical table
    let phy_id = create_physical_table(&ddl_context, "phy").await;
    // Creates 3 logical tables
    let logical_table1_id = create_logical_table(ddl_context.clone(), phy_id, "table1").await;
    let logical_table2_id = create_logical_table(ddl_context.clone(), phy_id, "table2").await;

    let tasks = vec![
        make_alter_logical_table_add_column_task(None, "table1", vec!["col_0".to_string()]),
        make_alter_logical_table_add_column_task(None, "table2", vec!["col_0".to_string()]),
    ];

    let mut procedure =
        AlterLogicalTablesProcedure::new(tasks, phy_id, vec![], ddl_context.clone());
    let mut status = procedure.on_prepare().await.unwrap();
    assert_matches!(
        status,
        Status::Executing {
            persist: true,
            clean_poisons: false
        }
    );

    let ctx = new_test_procedure_context();
    // on_submit_alter_region_requests
    status = procedure.execute(&ctx).await.unwrap();
    assert_matches!(
        status,
        Status::Executing {
            persist: true,
            clean_poisons: false
        }
    );
    // on_update_metadata
    status = procedure.execute(&ctx).await.unwrap();
    assert_matches!(
        status,
        Status::Executing {
            persist: true,
            clean_poisons: true
        }
    );
    let (peer, request) = rx.try_recv().unwrap();
    rx.try_recv().unwrap_err();
    assert_alters_request(
        peer,
        request,
        0,
        &[
            RegionId::new(logical_table1_id, 0),
            RegionId::new(logical_table2_id, 0),
        ],
    );

    let table_info = get_raw_table_info(&ddl_context, phy_id).await;
    assert_column_name(
        &table_info,
        &["ts", "value", "__table_id", "__tsid", "col_0"],
    );
    assert_eq!(
        table_info.meta.column_ids,
        vec![
            0,
            1,
            ReservedColumnId::table_id(),
            ReservedColumnId::tsid(),
            2
        ]
    );

    let (tx, mut rx) = mpsc::channel(8);
    let column_metadatas = test_column_metadatas(&["col_0", "new_col_1", "new_col_2"]);
    let handler =
        DatanodeWatcher::new(tx).with_handler(make_alters_request_handler(column_metadatas));
    let node_manager = Arc::new(MockDatanodeManager::new(handler));
    ddl_context.node_manager = node_manager;

    // re-alter
    let tasks = vec![
        make_alter_logical_table_add_column_task(
            None,
            "table1",
            vec!["col_0".to_string(), "new_col_1".to_string()],
        ),
        make_alter_logical_table_add_column_task(
            None,
            "table2",
            vec![
                "col_0".to_string(),
                "new_col_2".to_string(),
                "new_col_1".to_string(),
            ],
        ),
    ];

    let mut procedure =
        AlterLogicalTablesProcedure::new(tasks, phy_id, vec![], ddl_context.clone());
    let mut status = procedure.on_prepare().await.unwrap();
    assert_matches!(
        status,
        Status::Executing {
            persist: true,
            clean_poisons: false
        }
    );

    let ctx = new_test_procedure_context();
    // on_submit_alter_region_requests
    status = procedure.execute(&ctx).await.unwrap();
    assert_matches!(
        status,
        Status::Executing {
            persist: true,
            clean_poisons: false
        }
    );
    // on_update_metadata
    status = procedure.execute(&ctx).await.unwrap();
    assert_matches!(
        status,
        Status::Executing {
            persist: true,
            clean_poisons: true
        }
    );

    let (peer, request) = rx.try_recv().unwrap();
    rx.try_recv().unwrap_err();
    assert_alters_request(
        peer,
        request,
        0,
        &[
            RegionId::new(logical_table1_id, 0),
            RegionId::new(logical_table2_id, 0),
        ],
    );

    let table_info = get_raw_table_info(&ddl_context, phy_id).await;
    assert_column_name(
        &table_info,
        &[
            "ts",
            "value",
            "__table_id",
            "__tsid",
            "col_0",
            "new_col_1",
            "new_col_2",
        ],
    );
    assert_eq!(
        table_info.meta.column_ids,
        vec![
            0,
            1,
            ReservedColumnId::table_id(),
            ReservedColumnId::tsid(),
            2,
            3,
            4,
        ]
    );

    let table_name_keys = vec![
        TableNameKey::new(DEFAULT_CATALOG_NAME, DEFAULT_SCHEMA_NAME, "table1"),
        TableNameKey::new(DEFAULT_CATALOG_NAME, DEFAULT_SCHEMA_NAME, "table2"),
    ];
    let table_ids = ddl_context
        .table_metadata_manager
        .table_name_manager()
        .batch_get(table_name_keys)
        .await
        .unwrap()
        .into_iter()
        .map(|x| x.unwrap().table_id())
        .collect::<Vec<_>>();
    let tables = ddl_context
        .table_metadata_manager
        .table_info_manager()
        .batch_get(&table_ids)
        .await
        .unwrap();

    let table1 = tables.get(&table_ids[0]).unwrap();
    let table2 = tables.get(&table_ids[1]).unwrap();
    assert_eq!(table1.table_info.name, "table1");
    assert_eq!(table2.table_info.name, "table2");

    let table1_cols = table1
        .table_info
        .meta
        .schema
        .column_schemas()
        .iter()
        .map(|x| x.name.clone())
        .collect::<Vec<_>>();
    assert_eq!(
        table1_cols,
        vec![
            "col_0".to_string(),
            "cpu".to_string(),
            "host".to_string(),
            "new_col_1".to_string(),
            "ts".to_string()
        ]
    );

    let table2_cols = table2
        .table_info
        .meta
        .schema
        .column_schemas()
        .iter()
        .map(|x| x.name.clone())
        .collect::<Vec<_>>();
    assert_eq!(
        table2_cols,
        vec![
            "col_0".to_string(),
            "cpu".to_string(),
            "host".to_string(),
            "new_col_1".to_string(),
            "new_col_2".to_string(),
            "ts".to_string()
        ]
    );
}

#[tokio::test]
async fn test_prepare_retry_with_partial_skip_does_not_poison_on_missing_leader() {
    let (tx, mut rx) = mpsc::channel(4);
    let handler = DatanodeWatcher::new(tx).with_handler(|_, req| {
        let Some(region_request::Body::ListMetadata(list)) = req.body else {
            panic!("unexpected write before preflight");
        };
        let id = RegionId::from_u64(list.region_ids[0]);
        let metadata = build_region_metadata(id, &test_column_metadatas(&[]));
        Ok(RegionResponse::from_metadata(
            serde_json::to_vec(&[metadata]).unwrap(),
        ))
    });
    let ddl = new_ddl_context(Arc::new(MockDatanodeManager::new(handler)));
    let id = create_physical_table(&ddl, "phy").await;
    let a = create_logical_table(ddl.clone(), id, "a").await;
    let b = create_logical_table(ddl.clone(), id, "b").await;
    invalidate_calibration(&ddl, id).await.unwrap();
    let tasks = vec![
        make_alter_logical_table_add_column_task(None, "a", vec!["host".into()]),
        make_alter_logical_table_add_column_task(None, "b", vec!["az".into()]),
    ];
    let mut procedure = AlterLogicalTablesProcedure::new(tasks, id, vec![a, b], ddl);
    let nodes = procedure.context.node_manager.clone();
    let (tx, _rx) = mpsc::channel(1);
    let unavailable = DatanodeWatcher::new(tx)
        .with_handler(move |_, _| crate::error::NoLeaderSnafu { table_id: id }.fail());
    procedure.context.node_manager = Arc::new(MockDatanodeManager::new(unavailable));
    assert!(procedure.on_prepare().await.is_err());
    procedure.context.node_manager = nodes;
    procedure.on_prepare().await.unwrap();
    rx.try_recv().unwrap();

    // Leadership is lost after calibration but before the first dispatch.
    procedure
        .physical_table_route
        .as_mut()
        .unwrap()
        .region_routes[0]
        .leader_peer = None;
    let provider = Arc::new(MockContextProvider::default());
    let ctx = common_procedure::Context {
        provider: provider.clone(),
        ..new_test_procedure_context()
    };
    assert!(procedure.execute(&ctx).await.is_err());
    let key = crate::poison_key::table_poison_key(id).to_string();
    assert!(
        provider
            .poison_manager()
            .get_poison(&key)
            .await
            .unwrap()
            .is_none()
    );
    assert!(rx.is_empty());
}

#[tokio::test]
async fn test_on_submit_alter_region_request() {
    common_telemetry::init_default_ut_logging();
    let (tx, mut rx) = mpsc::channel(8);
    let column_metadatas = test_column_metadatas(&["new_col", "mew_col"]);
    let handler =
        DatanodeWatcher::new(tx).with_handler(make_alters_request_handler(column_metadatas));
    let node_manager = Arc::new(MockDatanodeManager::new(handler));
    let ddl_context = new_ddl_context(node_manager);

    let mut create_physical_table_task = test_create_physical_table_task("phy");
    let phy_id = 1000u32;
    let region_routes = vec![RegionRoute {
        region: Region::new_test(RegionId::new(phy_id, 1)),
        leader_peer: Some(Peer::empty(1)),
        follower_peers: vec![Peer::empty(5)],
        leader_state: None,
        leader_down_since: None,
        write_route_policy: None,
        ..Default::default()
    }];
    create_physical_table_task.set_table_id(phy_id);
    create_physical_table_metadata(
        &ddl_context,
        create_physical_table_task.table_info.clone(),
        TableRouteValue::Physical(PhysicalTableRouteValue::new(region_routes)),
    )
    .await;
    create_logical_table(ddl_context.clone(), phy_id, "table1").await;
    create_logical_table(ddl_context.clone(), phy_id, "table2").await;

    let tasks = vec![
        make_alter_logical_table_add_column_task(None, "table1", vec!["new_col".to_string()]),
        make_alter_logical_table_add_column_task(
            None,
            "table2",
            vec!["mew_col".to_string(), "new_col".to_string()],
        ),
    ];

    let mut procedure = AlterLogicalTablesProcedure::new(tasks, phy_id, vec![], ddl_context);
    procedure.on_prepare().await.unwrap();
    procedure
        .execute(&new_test_procedure_context())
        .await
        .unwrap();
    let mut results = Vec::new();
    for _ in 0..2 {
        let result = rx.try_recv().unwrap();
        results.push(result);
    }
    rx.try_recv().unwrap_err();
    let (peer, request) = results.remove(0);
    assert_eq!(peer.id, 1);
    let Some(region_request::Body::Alters(batch)) = request.body else {
        panic!("expected a batch of logical alters");
    };
    let ids = batch
        .requests
        .iter()
        .map(|request| {
            let Some(api::v1::region::alter_request::Kind::AddColumns(columns)) = &request.kind
            else {
                panic!("expected ADD COLUMNS");
            };
            columns
                .add_columns
                .iter()
                .map(|c| c.column_def.as_ref().unwrap().column_id)
                .collect::<Vec<_>>()
        })
        .collect::<Vec<_>>();
    assert_eq!(ids, [vec![2], vec![3, 2]]);
    let (peer, request) = results.remove(0);
    assert_eq!(peer.id, 5);
    assert_matches!(
        request.body.unwrap(),
        region_request::Body::Sync(SyncRequest {
            manifest_info: Some(ManifestInfo::MetricManifestInfo(MetricManifestInfo {
                data_manifest_version: 1,
                metadata_manifest_version: 2,
                ..
            })),
            ..
        })
    );
}

#[test]
fn test_lock_key_covers_submission_resolved_logical_tables() {
    let node_manager = Arc::new(MockDatanodeManager::new(()));
    let ddl_context = new_ddl_context(node_manager);
    let tasks = vec![make_alter_logical_table_add_column_task(
        None,
        "table1",
        vec!["column1".to_string()],
    )];
    let procedure = AlterLogicalTablesProcedure::new(tasks, 1024, vec![1025, 1026], ddl_context);
    let keys = procedure.lock_key();
    let keys = keys.keys_to_lock().collect::<Vec<_>>();
    for table_id in [1024u32, 1025, 1026] {
        let expected: common_procedure::StringKey = TableLock::Write(table_id).into();
        assert!(keys.contains(&&expected), "missing lock for {table_id}");
    }
}

#[tokio::test]
async fn test_from_json_without_logical_table_ids() {
    let node_manager = Arc::new(MockDatanodeManager::new(()));
    let ddl_context = new_ddl_context(node_manager);
    let phy_id = create_physical_table(&ddl_context, "phy").await;
    let logical_id = create_logical_table(ddl_context.clone(), phy_id, "table1").await;
    let tasks = vec![make_alter_logical_table_add_column_task(
        None,
        "table1",
        vec!["column1".to_string()],
    )];
    let mut procedure =
        AlterLogicalTablesProcedure::new(tasks, phy_id, vec![logical_id], ddl_context.clone());
    procedure.on_prepare().await.unwrap();
    let json = procedure.dump().unwrap();

    // Pre-upgrade procedure state carries no `logical_table_ids`, but a
    // post-Prepare dump still holds the resolved table snapshots.
    let mut value: serde_json::Value = serde_json::from_str(&json).unwrap();
    value
        .as_object_mut()
        .unwrap()
        .remove("logical_table_ids")
        .unwrap();
    let restored = AlterLogicalTablesProcedure::from_json(&value.to_string(), ddl_context).unwrap();

    let keys = restored.lock_key();
    let keys = keys.keys_to_lock().collect::<Vec<_>>();
    for table_id in [phy_id, logical_id] {
        let expected: common_procedure::StringKey = TableLock::Write(table_id).into();
        assert!(keys.contains(&&expected), "missing lock for {table_id}");
    }
}

#[tokio::test]
async fn test_on_prepare_rejects_table_outside_locked_set() {
    let node_manager = Arc::new(MockDatanodeManager::new(()));
    let ddl_context = new_ddl_context(node_manager);

    let phy_id = create_physical_table(&ddl_context, "phy").await;
    create_logical_table(ddl_context.clone(), phy_id, "table1").await;

    // The table resolved at prepare time is not in the locked set, as if it
    // had been dropped and recreated after submission.
    let stale_locked_id = phy_id + 1000;
    // A completed ADD must also reject rebinding, even when no schema changes are needed.
    for column in ["column1", "host"] {
        let tasks = vec![make_alter_logical_table_add_column_task(
            None,
            "table1",
            vec![column.into()],
        )];
        let mut procedure = AlterLogicalTablesProcedure::new(
            tasks,
            phy_id,
            vec![stale_locked_id],
            ddl_context.clone(),
        );
        let err = procedure.on_prepare().await.unwrap_err();
        assert!(
            err.to_string()
                .contains("not covered by the procedure locks"),
            "{err}"
        );
    }
}
