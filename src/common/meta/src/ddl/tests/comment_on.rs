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
use std::sync::Arc;

use common_catalog::consts::{DEFAULT_CATALOG_NAME, DEFAULT_SCHEMA_NAME};
use common_procedure::{Procedure, Status};
use common_procedure_test::new_test_procedure_context;
use datatypes::schema::COMMENT_KEY;
use table::table_name::TableName;

use crate::ddl::DdlContext;
use crate::ddl::comment_on::CommentOnProcedure;
use crate::ddl::test_util::create_table::test_create_table_task;
use crate::ddl::test_util::flownode_handler::NaiveFlownodeHandler;
use crate::ddl::tests::create_flow::create_test_flow;
use crate::key::table_route::TableRouteValue;
use crate::rpc::ddl::{CommentObjectType, CommentOnTask};
use crate::test_util::{MockFlownodeManager, new_ddl_context};

fn comment_task(
    object_type: CommentObjectType,
    object_name: &str,
    column_name: Option<&str>,
) -> CommentOnTask {
    CommentOnTask {
        catalog_name: DEFAULT_CATALOG_NAME.to_string(),
        schema_name: DEFAULT_SCHEMA_NAME.to_string(),
        object_type,
        object_name: object_name.to_string(),
        column_name: column_name.map(str::to_string),
        object_id: None,
        comment: Some("recovered".to_string()),
    }
}

/// Runs the prepare step, then restores the procedure from its persisted
/// state, as a metasrv restart between the two steps would.
async fn prepare_then_recover(ddl_context: &DdlContext, task: CommentOnTask) -> CommentOnProcedure {
    let ctx = new_test_procedure_context();
    let mut procedure = CommentOnProcedure::new(task, ddl_context.clone());
    let status = procedure.execute(&ctx).await.unwrap();
    assert!(matches!(status, Status::Executing { persist: true, .. }));
    let json = procedure.dump().unwrap();
    CommentOnProcedure::from_json(&json, ddl_context.clone()).unwrap()
}

async fn create_table(ddl_context: &DdlContext, name: &str, table_id: u32) {
    let task = test_create_table_task(name, table_id);
    ddl_context
        .table_metadata_manager
        .create_table_metadata(
            task.table_info,
            TableRouteValue::physical(vec![]),
            HashMap::new(),
        )
        .await
        .unwrap();
}

#[tokio::test]
async fn test_comment_on_table_and_column_survive_recovery() {
    let node_manager = Arc::new(MockFlownodeManager::new(NaiveFlownodeHandler));
    let ddl_context = new_ddl_context(node_manager);
    let table_id = 1024;
    create_table(&ddl_context, "foo", table_id).await;
    let ctx = new_test_procedure_context();

    let mut procedure = prepare_then_recover(
        &ddl_context,
        comment_task(CommentObjectType::Table, "foo", None),
    )
    .await;
    procedure.execute(&ctx).await.unwrap();

    let mut procedure = prepare_then_recover(
        &ddl_context,
        comment_task(CommentObjectType::Column, "foo", Some("cpu")),
    )
    .await;
    procedure.execute(&ctx).await.unwrap();

    let table_info = ddl_context
        .table_metadata_manager
        .table_info_manager()
        .get(table_id)
        .await
        .unwrap()
        .unwrap()
        .into_inner()
        .table_info;
    assert_eq!(table_info.desc.as_deref(), Some("recovered"));
    let cpu = table_info.meta.schema.column_schema_by_name("cpu").unwrap();
    assert_eq!(
        cpu.metadata().get(COMMENT_KEY).map(String::as_str),
        Some("recovered")
    );
}

#[tokio::test]
async fn test_comment_on_flow_survives_recovery() {
    let node_manager = Arc::new(MockFlownodeManager::new(NaiveFlownodeHandler));
    let ddl_context = new_ddl_context(node_manager);
    create_table(&ddl_context, "source", 1024).await;
    let flow_id = create_test_flow(
        &ddl_context,
        "my_flow",
        vec![TableName::new(
            DEFAULT_CATALOG_NAME,
            DEFAULT_SCHEMA_NAME,
            "source",
        )],
        TableName::new(DEFAULT_CATALOG_NAME, DEFAULT_SCHEMA_NAME, "sink"),
    )
    .await;

    let mut procedure = prepare_then_recover(
        &ddl_context,
        comment_task(CommentObjectType::Flow, "my_flow", None),
    )
    .await;
    procedure
        .execute(&new_test_procedure_context())
        .await
        .unwrap();

    let flow_info = ddl_context
        .flow_metadata_manager
        .flow_info_manager()
        .get(flow_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(flow_info.comment, "recovered");
}

/// Replays `UpdateMetadata` after its put committed, as a metasrv restart before
/// the next state is persisted would.
#[tokio::test]
async fn test_comment_on_replay_after_commit_keeps_metadata() {
    let node_manager = Arc::new(MockFlownodeManager::new(NaiveFlownodeHandler));
    let ddl_context = new_ddl_context(node_manager);
    let table_id = 1024;
    create_table(&ddl_context, "foo", table_id).await;
    let flow_id = create_test_flow(
        &ddl_context,
        "my_flow",
        vec![TableName::new(
            DEFAULT_CATALOG_NAME,
            DEFAULT_SCHEMA_NAME,
            "foo",
        )],
        TableName::new(DEFAULT_CATALOG_NAME, DEFAULT_SCHEMA_NAME, "sink"),
    )
    .await;
    let table_info = || async {
        ddl_context
            .table_metadata_manager
            .table_info_manager()
            .get(table_id)
            .await
            .unwrap()
            .unwrap()
            .into_inner()
    };
    let flow_info = || async {
        ddl_context
            .flow_metadata_manager
            .flow_info_manager()
            .get(flow_id)
            .await
            .unwrap()
            .unwrap()
    };

    for task in [
        comment_task(CommentObjectType::Table, "foo", None),
        comment_task(CommentObjectType::Column, "foo", Some("cpu")),
        comment_task(CommentObjectType::Flow, "my_flow", None),
    ] {
        let ctx = new_test_procedure_context();
        let mut procedure = CommentOnProcedure::new(task, ddl_context.clone());
        procedure.execute(&ctx).await.unwrap();
        let before_update = procedure.dump().unwrap();
        procedure.execute(&ctx).await.unwrap();
        let (table, flow) = (table_info().await, flow_info().await);

        let mut replay =
            CommentOnProcedure::from_json(&before_update, ddl_context.clone()).unwrap();
        let status = replay.execute(&ctx).await.unwrap();
        assert!(matches!(status, Status::Executing { persist: true, .. }));
        assert_eq!(table_info().await, table);
        assert_eq!(flow_info().await, flow);
    }
}

/// gRPC decodes an empty column name of a column comment to `None`.
#[tokio::test]
async fn test_comment_on_column_without_name_is_rejected() {
    let node_manager = Arc::new(MockFlownodeManager::new(NaiveFlownodeHandler));
    let ddl_context = new_ddl_context(node_manager);
    create_table(&ddl_context, "foo", 1024).await;

    let mut procedure = CommentOnProcedure::new(
        comment_task(CommentObjectType::Column, "foo", None),
        ddl_context.clone(),
    );
    let err = procedure
        .execute(&new_test_procedure_context())
        .await
        .unwrap_err();
    assert!(!err.is_retry_later(), "{err:?}");
}
