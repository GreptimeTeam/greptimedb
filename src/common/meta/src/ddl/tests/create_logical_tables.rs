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

use std::any::Any;
use std::assert_matches;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::task::Poll;

use api::region::RegionResponse;
use api::v1::meta::Peer;
use api::v1::region::sync_request::ManifestInfo;
use api::v1::region::{MetricManifestInfo, RegionRequest, SyncRequest, region_request};
use common_error::ext::ErrorExt;
use common_error::status_code::StatusCode;
use common_procedure::{Procedure, Status};
use common_procedure_test::new_test_procedure_context;
use datatypes::prelude::ConcreteDataType;
use datatypes::schema::{ColumnSchema, Schema};
use store_api::metadata::ColumnMetadata;
use store_api::metric_engine_consts::{
    ALTER_PHYSICAL_EXTENSION_KEY, DATA_SCHEMA_TABLE_ID_COLUMN_NAME, MANIFEST_INFO_EXTENSION_KEY,
    is_metric_engine_internal_column,
};
use store_api::region_engine::RegionManifestInfo;
use store_api::storage::RegionId;
use store_api::storage::consts::ReservedColumnId;
use table::metadata::{TableId, TableInfo};
use tokio::sync::{Semaphore, mpsc};

use crate::ddl::TableMetadata;
use crate::ddl::create_logical_tables::{
    CreateLogicalTablesProcedure, MAX_CONCURRENT_LOGICAL_TABLE_METADATA_TXN_CHUNKS,
};
use crate::ddl::test_util::datanode_handler::{
    DatanodeWatcher, ListMetadataDatanodeHandler, RetryErrorDatanodeHandler,
};
use crate::ddl::test_util::region_metadata::build_region_metadata;
use crate::ddl::test_util::{
    assert_column_name, create_default_schema, create_physical_table,
    create_physical_table_metadata, get_raw_table_info, test_column_metadatas,
    test_create_logical_table_task, test_create_physical_table_task,
};
use crate::error::{Error, Result};
use crate::key::table_route::{PhysicalTableRouteValue, TableRouteValue};
use crate::kv_backend::memory::MemoryKvBackend;
use crate::kv_backend::txn::{Txn, TxnOp, TxnResponse};
use crate::kv_backend::{
    KvBackend, KvBackendCapabilities, KvBackendRef, TxnCapability, TxnService,
};
use crate::rpc::router::{Region, RegionRoute};
use crate::rpc::store::{
    BatchDeleteRequest, BatchDeleteResponse, BatchGetRequest, BatchGetResponse, BatchPutRequest,
    BatchPutResponse, DeleteRangeRequest, DeleteRangeResponse, PutRequest, PutResponse,
    RangeRequest, RangeResponse,
};
use crate::test_util::{MockDatanodeManager, new_ddl_context, new_ddl_context_with_kv_backend};

fn make_creates_request_handler(
    column_metadatas: Vec<ColumnMetadata>,
) -> impl Fn(Peer, RegionRequest) -> Result<RegionResponse> {
    move |_peer, request| {
        let _ = _peer;
        if let region_request::Body::Creates(_) = request.body.unwrap() {
            let mut response = RegionResponse::new(0);
            // Default region id for physical table.
            let region_id = RegionId::new(1024, 1);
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

fn assert_creates_request(
    peer: Peer,
    request: RegionRequest,
    expected_peer_id: u64,
    expected_region_ids: &[RegionId],
) {
    assert_eq!(peer.id, expected_peer_id,);
    let Some(region_request::Body::Creates(req)) = request.body else {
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
async fn test_on_prepare_rejects_missing_schema() {
    for if_not_exists in [false, true] {
        let context = new_ddl_context(Arc::new(MockDatanodeManager::new(())));
        let mut task = test_create_logical_table_task("foo");
        task.create_table.create_if_not_exists = if_not_exists;
        let mut procedure = CreateLogicalTablesProcedure::new(vec![task], 1024, context);
        assert_matches!(
            procedure.on_prepare().await,
            Err(Error::SchemaNotFound { .. })
        );
    }
}

#[tokio::test]
async fn test_on_prepare_physical_table_not_found() {
    let node_manager = Arc::new(MockDatanodeManager::new(()));
    let ddl_context = new_ddl_context(node_manager);
    create_default_schema(&ddl_context).await;
    let tasks = vec![test_create_logical_table_task("foo")];
    let physical_table_id = 1024u32;
    let mut procedure = CreateLogicalTablesProcedure::new(tasks, physical_table_id, ddl_context);
    let err = procedure.on_prepare().await.unwrap_err();
    assert_matches!(err, Error::TableRouteNotFound { .. });
}

#[tokio::test]
async fn test_on_prepare() {
    let node_manager = Arc::new(MockDatanodeManager::new(()));
    let ddl_context = new_ddl_context(node_manager);
    // Prepares physical table metadata.
    let mut create_physical_table_task = test_create_physical_table_task("phy_table");
    let TableMetadata {
        table_id,
        table_route,
        ..
    } = ddl_context
        .table_metadata_allocator
        .create(&create_physical_table_task)
        .await
        .unwrap();
    create_physical_table_task.set_table_id(table_id);
    create_physical_table_metadata(
        &ddl_context,
        create_physical_table_task.table_info.clone(),
        TableRouteValue::Physical(table_route),
    )
    .await;
    // The create logical table procedure.
    let tasks = vec![test_create_logical_table_task("foo")];
    let physical_table_id = table_id;
    let mut procedure = CreateLogicalTablesProcedure::new(tasks, physical_table_id, ddl_context);
    let status = procedure.on_prepare().await.unwrap();
    assert_matches!(
        status,
        Status::Executing {
            persist: true,
            clean_poisons: false
        }
    );
}

#[tokio::test]
async fn test_on_prepare_logical_table_exists_err() {
    let node_manager = Arc::new(MockDatanodeManager::new(()));
    let ddl_context = new_ddl_context(node_manager);
    // Prepares physical table metadata.
    let mut create_physical_table_task = test_create_physical_table_task("phy_table");
    let TableMetadata {
        table_id,
        table_route,
        ..
    } = ddl_context
        .table_metadata_allocator
        .create(&create_physical_table_task)
        .await
        .unwrap();
    create_physical_table_task.set_table_id(table_id);
    create_physical_table_metadata(
        &ddl_context,
        create_physical_table_task.table_info.clone(),
        TableRouteValue::Physical(table_route),
    )
    .await;
    // Creates the logical table metadata.
    let mut task = test_create_logical_table_task("foo");
    task.set_table_id(1025);
    ddl_context
        .table_metadata_manager
        .create_logical_tables_metadata(vec![(
            task.table_info.clone(),
            TableRouteValue::logical(1024),
        )])
        .await
        .unwrap();
    // The create logical table procedure.
    let physical_table_id = table_id;
    let mut procedure =
        CreateLogicalTablesProcedure::new(vec![task], physical_table_id, ddl_context);
    let err = procedure.on_prepare().await.unwrap_err();
    assert_matches!(err, Error::TableAlreadyExists { .. });
    assert_eq!(err.status_code(), StatusCode::TableAlreadyExists);
}

#[tokio::test]
async fn test_on_prepare_with_create_if_table_exists() {
    let node_manager = Arc::new(MockDatanodeManager::new(()));
    let ddl_context = new_ddl_context(node_manager);
    // Prepares physical table metadata.
    let mut create_physical_table_task = test_create_physical_table_task("phy_table");
    let TableMetadata {
        table_id,
        table_route,
        ..
    } = ddl_context
        .table_metadata_allocator
        .create(&create_physical_table_task)
        .await
        .unwrap();
    create_physical_table_task.set_table_id(table_id);
    create_physical_table_metadata(
        &ddl_context,
        create_physical_table_task.table_info.clone(),
        TableRouteValue::Physical(table_route),
    )
    .await;
    // Creates the logical table metadata.
    let mut task = test_create_logical_table_task("foo");
    task.set_table_id(8192);
    ddl_context
        .table_metadata_manager
        .create_logical_tables_metadata(vec![(
            task.table_info.clone(),
            TableRouteValue::logical(1024),
        )])
        .await
        .unwrap();
    // The create logical table procedure.
    let physical_table_id = table_id;
    // Sets `create_if_not_exists`
    task.create_table.create_if_not_exists = true;
    let mut procedure =
        CreateLogicalTablesProcedure::new(vec![task], physical_table_id, ddl_context);
    let status = procedure.on_prepare().await.unwrap();
    let output = status.downcast_output_ref::<Vec<u32>>().unwrap();
    assert_eq!(*output, vec![8192]);
}

#[tokio::test]
async fn test_on_prepare_part_logical_tables_exist() {
    let node_manager = Arc::new(MockDatanodeManager::new(RetryErrorDatanodeHandler));
    let ddl_context = new_ddl_context(node_manager);
    // Prepares physical table metadata.
    let mut create_physical_table_task = test_create_physical_table_task("phy_table");
    let TableMetadata {
        table_id,
        table_route,
        ..
    } = ddl_context
        .table_metadata_allocator
        .create(&create_physical_table_task)
        .await
        .unwrap();
    create_physical_table_task.set_table_id(table_id);
    // Start with an uncalibrated catalog, as on the first logical CREATE.
    create_default_schema(&ddl_context).await;
    let regions = table_route
        .region_routes
        .iter()
        .map(|route| {
            let id = route.region.id;
            (
                id,
                Some(build_region_metadata(id, &test_column_metadatas(&[]))),
            )
        })
        .collect();
    ddl_context
        .table_metadata_manager
        .create_table_metadata(
            create_physical_table_task.table_info,
            TableRouteValue::Physical(table_route),
            Default::default(),
        )
        .await
        .unwrap();
    // Creates the logical table metadata.
    let mut task = test_create_logical_table_task("exists");
    task.set_table_id(8192);
    ddl_context
        .table_metadata_manager
        .create_logical_tables_metadata(vec![(
            task.table_info.clone(),
            TableRouteValue::logical(1024),
        )])
        .await
        .unwrap();
    // The create logical table procedure.
    let physical_table_id = table_id;
    // Sets `create_if_not_exists`
    task.create_table.create_if_not_exists = true;
    let non_exist_task = test_create_logical_table_task("non_exists");
    let mut procedure = CreateLogicalTablesProcedure::new(
        vec![task, non_exist_task],
        physical_table_id,
        ddl_context,
    );
    let err = procedure.on_prepare().await.unwrap_err();
    assert!(err.retry_hint().is_retryable());
    procedure.context.node_manager = Arc::new(MockDatanodeManager::new(
        ListMetadataDatanodeHandler::new(regions),
    ));
    let status = procedure.on_prepare().await.unwrap();
    // Only the new table consumes an ID across both attempts.
    let next = procedure
        .context
        .table_metadata_allocator
        .allocate_table_id(&None)
        .await
        .unwrap();
    assert_eq!(next, table_id + 2);
    assert_matches!(
        status,
        Status::Executing {
            persist: true,
            clean_poisons: false
        }
    );
}

#[tokio::test]
async fn test_physical_cache_invalidation_after_logical_create_attempt() {
    for conflict in [false, true] {
        let (tx, _rx) = mpsc::channel(8);
        let handler = DatanodeWatcher::new(tx).with_handler(make_creates_request_handler(
            test_column_metadatas(&["cpu", "host"]),
        ));
        let mut ddl = new_ddl_context(Arc::new(MockDatanodeManager::new(handler)));
        let id = crate::ddl::test_util::create_physical_table(&ddl, "phy").await;
        let invalidator = Arc::new(crate::ddl::test_util::FailOnceInvalidator::default());
        ddl.cache_invalidator = invalidator.clone();
        let mut procedure = CreateLogicalTablesProcedure::new(
            vec![test_create_logical_table_task("foo")],
            id,
            ddl.clone(),
        );
        let ctx = new_test_procedure_context();
        procedure.on_prepare().await.unwrap();
        procedure.execute(&ctx).await.unwrap();
        if conflict {
            // Fail the logical metadata transaction after the physical update.
            let mut other = test_create_logical_table_task("other");
            other.set_table_id(1025);
            ddl.table_metadata_manager
                .create_logical_tables_metadata(vec![(
                    other.table_info,
                    TableRouteValue::logical(id),
                )])
                .await
                .unwrap();
        }
        let err = procedure.execute(&ctx).await.unwrap_err();
        assert_eq!(invalidator.calls.load(Ordering::Relaxed), 1);
        assert_eq!(err.need_clean_poisons(), !conflict);
        assert!(!err.is_retry_later());
        assert_eq!(
            get_raw_table_info(&ddl, 1025).await.name,
            if conflict { "other" } else { "foo" }
        );
        let tables = ddl.table_metadata_manager.table_info_manager();
        let physical = tables.get(id).await.unwrap().unwrap();
        assert_eq!(physical.table_info.meta.next_column_id, 4);
        assert!(physical.column_ids_verified);
        if conflict {
            assert!(procedure.rollback_supported());
            procedure.rollback(&ctx).await.unwrap();
            assert!(!tables.get(id).await.unwrap().unwrap().column_ids_verified);
        }
    }
}

#[tokio::test]
async fn test_create_metadata_skips_unchanged_physical_catalog() {
    let columns = test_column_metadatas(&["cpu", "host"]);
    let (tx, _rx) = mpsc::channel(8);
    let handler =
        DatanodeWatcher::new(tx).with_handler(make_creates_request_handler(columns.clone()));
    let mut ddl = new_ddl_context(Arc::new(MockDatanodeManager::new(handler)));
    let id = crate::ddl::test_util::create_physical_table(&ddl, "phy").await;

    // A previous logical CREATE installed every requested tag on the physical catalog.
    let manager = ddl.table_metadata_manager.clone();
    let current = manager.table_info_manager().get(id).await.unwrap().unwrap();
    let new_table_info = crate::ddl::utils::raw_table_info::build_new_physical_table_info(
        current.table_info.clone(),
        &columns,
    );
    let mut value = current.update(new_table_info);
    value.column_ids_verified = true;
    manager
        .update_table_info_value(&current, None, value)
        .await
        .unwrap();
    let before = manager.table_info_manager().get(id).await.unwrap().unwrap();
    let before_version = before.version();
    let before_table_info = before.table_info.clone();

    let invalidator = Arc::new(crate::ddl::test_util::FailOnceInvalidator::default());
    ddl.cache_invalidator = invalidator.clone();
    let mut procedure = CreateLogicalTablesProcedure::new(
        vec![test_create_logical_table_task("foo")],
        id,
        ddl.clone(),
    );
    let ctx = new_test_procedure_context();
    procedure.on_prepare().await.unwrap();
    procedure.execute(&ctx).await.unwrap();
    let status = procedure.execute(&ctx).await.unwrap();
    assert_matches!(status, Status::Done { .. });

    assert_eq!(invalidator.calls.load(Ordering::Relaxed), 0);
    let after = manager.table_info_manager().get(id).await.unwrap().unwrap();
    assert_eq!(after.version(), before_version);
    assert_eq!(after.table_info, before_table_info);
    assert_eq!(get_raw_table_info(&ddl, id + 1).await.name, "foo");
}

#[tokio::test]
async fn test_create_metadata_recovery_keeps_invalidation_without_catalog_cas() {
    let columns = test_column_metadatas(&["cpu", "host"]);
    let (tx, _rx) = mpsc::channel(8);
    let handler = DatanodeWatcher::new(tx).with_handler(make_creates_request_handler(columns));
    let mut ddl = new_ddl_context(Arc::new(MockDatanodeManager::new(handler)));
    let id = crate::ddl::test_util::create_physical_table(&ddl, "phy").await;
    let invalidator = Arc::new(crate::ddl::test_util::FailOnceInvalidator::default());
    ddl.cache_invalidator = invalidator.clone();
    let manager = ddl.table_metadata_manager.clone();
    let mut procedure = CreateLogicalTablesProcedure::new(
        vec![test_create_logical_table_task("foo")],
        id,
        ddl.clone(),
    );
    let ctx = new_test_procedure_context();
    procedure.on_prepare().await.unwrap();
    procedure.execute(&ctx).await.unwrap();

    let checkpoint = procedure.dump().unwrap();

    // The first metadata attempt commits the physical update and logical
    // metadata, then fails to invalidate caches.
    let err = procedure.execute(&ctx).await.unwrap_err();
    assert!(!err.is_retry_later());
    assert_eq!(invalidator.calls.load(Ordering::Relaxed), 1);
    let after_update = manager.table_info_manager().get(id).await.unwrap().unwrap();
    let version = after_update.version();
    assert_eq!(after_update.table_info.meta.next_column_id, 4);
    assert!(after_update.column_ids_verified);

    // Resume the checkpoint from before the catalog commit, not the in-memory attempt.
    let mut procedure = CreateLogicalTablesProcedure::from_json(&checkpoint, ddl.clone()).unwrap();
    let status = procedure.execute(&ctx).await.unwrap();
    assert_matches!(status, Status::Done { .. });
    assert_eq!(invalidator.calls.load(Ordering::Relaxed), 2);
    let after_retry = manager.table_info_manager().get(id).await.unwrap().unwrap();
    assert_eq!(after_retry.version(), version);
}

#[tokio::test]
async fn test_on_create_metadata() {
    common_telemetry::init_default_ut_logging();
    let (tx, mut rx) = mpsc::channel(8);
    let column_metadatas = test_column_metadatas(&["cpu", "host"]);
    let datanode_handler =
        DatanodeWatcher::new(tx).with_handler(make_creates_request_handler(column_metadatas));
    let node_manager = Arc::new(MockDatanodeManager::new(datanode_handler));
    let ddl_context = new_ddl_context(node_manager);
    // Prepares physical table metadata.
    let mut create_physical_table_task = test_create_physical_table_task("phy_table");
    let TableMetadata {
        table_id,
        table_route,
        ..
    } = ddl_context
        .table_metadata_allocator
        .create(&create_physical_table_task)
        .await
        .unwrap();
    create_physical_table_task.set_table_id(table_id);
    create_physical_table_metadata(
        &ddl_context,
        create_physical_table_task.table_info.clone(),
        TableRouteValue::Physical(table_route),
    )
    .await;
    // The create logical table procedure.
    let physical_table_id = table_id;
    // Creates the logical table metadata.
    let task = test_create_logical_table_task("foo");
    let yet_another_task = test_create_logical_table_task("bar");
    let mut procedure = CreateLogicalTablesProcedure::new(
        vec![task, yet_another_task],
        physical_table_id,
        ddl_context.clone(),
    );
    let status = procedure.on_prepare().await.unwrap();
    assert_matches!(
        status,
        Status::Executing {
            persist: true,
            clean_poisons: false
        }
    );
    let ctx = new_test_procedure_context();
    procedure.execute(&ctx).await.unwrap();
    // Triggers procedure to create table metadata
    let status = procedure.execute(&ctx).await.unwrap();
    let table_ids = status.downcast_output_ref::<Vec<u32>>().unwrap();
    assert_eq!(*table_ids, vec![1025, 1026]);

    let (peer, request) = rx.try_recv().unwrap();
    rx.try_recv().unwrap_err();
    assert_creates_request(
        peer,
        request,
        0,
        &[RegionId::new(1025, 0), RegionId::new(1026, 0)],
    );

    let table_info = get_raw_table_info(&ddl_context, table_id).await;
    assert_column_name(
        &table_info,
        &["ts", "value", "__table_id", "__tsid", "cpu", "host"],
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

#[tokio::test]
async fn test_on_create_metadata_part_logical_tables_exist() {
    common_telemetry::init_default_ut_logging();
    let (tx, mut rx) = mpsc::channel(8);
    let column_metadatas = test_column_metadatas(&["cpu", "host"]);
    let datanode_handler =
        DatanodeWatcher::new(tx).with_handler(make_creates_request_handler(column_metadatas));
    let node_manager = Arc::new(MockDatanodeManager::new(datanode_handler));
    let ddl_context = new_ddl_context(node_manager);
    // Prepares physical table metadata.
    let mut create_physical_table_task = test_create_physical_table_task("phy_table");
    let TableMetadata {
        table_id,
        table_route,
        ..
    } = ddl_context
        .table_metadata_allocator
        .create(&create_physical_table_task)
        .await
        .unwrap();
    create_physical_table_task.set_table_id(table_id);
    create_physical_table_metadata(
        &ddl_context,
        create_physical_table_task.table_info.clone(),
        TableRouteValue::Physical(table_route),
    )
    .await;
    // Creates the logical table metadata.
    let mut task = test_create_logical_table_task("exists");
    task.set_table_id(8192);
    ddl_context
        .table_metadata_manager
        .create_logical_tables_metadata(vec![(
            task.table_info.clone(),
            TableRouteValue::logical(1024),
        )])
        .await
        .unwrap();
    // The create logical table procedure.
    let physical_table_id = table_id;
    // Sets `create_if_not_exists`
    task.create_table.create_if_not_exists = true;
    let non_exist_task = test_create_logical_table_task("non_exists");
    let mut procedure = CreateLogicalTablesProcedure::new(
        vec![task, non_exist_task],
        physical_table_id,
        ddl_context.clone(),
    );
    let status = procedure.on_prepare().await.unwrap();
    assert_matches!(
        status,
        Status::Executing {
            persist: true,
            clean_poisons: false
        }
    );
    let ctx = new_test_procedure_context();
    procedure.execute(&ctx).await.unwrap();
    // Triggers procedure to create table metadata
    let status = procedure.execute(&ctx).await.unwrap();
    let table_ids = status.downcast_output_ref::<Vec<u32>>().unwrap();
    assert_eq!(*table_ids, vec![8192, 1025]);

    let (peer, request) = rx.try_recv().unwrap();
    rx.try_recv().unwrap_err();
    assert_creates_request(peer, request, 0, &[RegionId::new(1025, 0)]);

    let table_info = get_raw_table_info(&ddl_context, table_id).await;
    assert_column_name(
        &table_info,
        &["ts", "value", "__table_id", "__tsid", "cpu", "host"],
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

#[tokio::test]
async fn test_on_create_metadata_err() {
    let (tx, _rx) = mpsc::channel(8);
    let handler = DatanodeWatcher::new(tx).with_handler(make_creates_request_handler(
        test_column_metadatas(&["cpu", "host"]),
    ));
    let node_manager = Arc::new(MockDatanodeManager::new(handler));
    let ddl_context = new_ddl_context(node_manager);
    // Prepares physical table metadata.
    let mut create_physical_table_task = test_create_physical_table_task("phy_table");
    let TableMetadata {
        table_id,
        table_route,
        ..
    } = ddl_context
        .table_metadata_allocator
        .create(&create_physical_table_task)
        .await
        .unwrap();
    create_physical_table_task.set_table_id(table_id);
    create_physical_table_metadata(
        &ddl_context,
        create_physical_table_task.table_info.clone(),
        TableRouteValue::Physical(table_route),
    )
    .await;
    // The create logical table procedure.
    let physical_table_id = table_id;
    // Creates the logical table metadata.
    let task = test_create_logical_table_task("foo");
    let yet_another_task = test_create_logical_table_task("bar");
    let mut procedure = CreateLogicalTablesProcedure::new(
        vec![task.clone(), yet_another_task],
        physical_table_id,
        ddl_context.clone(),
    );
    let status = procedure.on_prepare().await.unwrap();
    assert_matches!(
        status,
        Status::Executing {
            persist: true,
            clean_poisons: false
        }
    );
    let ctx = new_test_procedure_context();
    procedure.execute(&ctx).await.unwrap();
    // Creates logical table metadata(different with the task)
    let mut task = task.clone();
    task.table_info.ident.table_id = 1025;
    ddl_context
        .table_metadata_manager
        .create_logical_tables_metadata(vec![(task.table_info, TableRouteValue::logical(512))])
        .await
        .unwrap();
    // Triggers procedure to create table metadata
    let error = procedure.execute(&ctx).await.unwrap_err();
    assert!(!error.is_retry_later());
}

#[tokio::test]
async fn test_on_submit_create_request() {
    common_telemetry::init_default_ut_logging();
    let (tx, mut rx) = mpsc::channel(8);
    let column_metadatas = test_column_metadatas(&["cpu", "host"]);
    let handler =
        DatanodeWatcher::new(tx).with_handler(make_creates_request_handler(column_metadatas));
    let node_manager = Arc::new(MockDatanodeManager::new(handler));
    let ddl_context = new_ddl_context(node_manager);
    let mut create_physical_table_task = test_create_physical_table_task("phy_table");
    let table_id = 1024u32;
    let region_routes = vec![RegionRoute {
        region: Region::new_test(RegionId::new(table_id, 1)),
        leader_peer: Some(Peer::empty(1)),
        follower_peers: vec![Peer::empty(5)],
        leader_state: None,
        leader_down_since: None,
        write_route_policy: None,
    }];
    create_physical_table_task.set_table_id(table_id);
    create_physical_table_metadata(
        &ddl_context,
        create_physical_table_task.table_info.clone(),
        TableRouteValue::Physical(PhysicalTableRouteValue::new(region_routes)),
    )
    .await;
    let physical_table_id = table_id;
    let task = test_create_logical_table_task("foo");
    let yet_another_task = test_create_logical_table_task("bar");
    let mut procedure = CreateLogicalTablesProcedure::new(
        vec![task, yet_another_task],
        physical_table_id,
        ddl_context,
    );
    procedure.on_prepare().await.unwrap();
    procedure
        .on_datanode_create_regions(&new_test_procedure_context())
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
    assert_matches!(request.body.unwrap(), region_request::Body::Creates(_));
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

/// Appends a column to the table schema and returns its index.
fn push_column(
    table_info: &mut TableInfo,
    name: &str,
    data_type: ConcreteDataType,
    is_nullable: bool,
) -> usize {
    let mut columns = table_info.meta.schema.column_schemas().to_vec();
    columns.push(ColumnSchema::new(name, data_type, is_nullable));
    table_info.meta.schema = Arc::new(Schema::new(columns));
    table_info.meta.schema.column_schemas().len() - 1
}

#[tokio::test]
async fn test_on_prepare_skips_internal_partition_columns() {
    let (tx, mut rx) = mpsc::channel(8);
    let columns = test_column_metadatas(&["extra_tag", "cpu", "host"]);
    let handler = DatanodeWatcher::new(tx).with_handler(make_creates_request_handler(columns));
    let node_manager = Arc::new(MockDatanodeManager::new(handler));
    let ddl_context = new_ddl_context(node_manager);

    // The physical table owns the engine identity column and has been repartitioned by
    // both it and a user tag that no logical table declares.
    let mut create_physical_table_task = test_create_physical_table_task("phy_table");
    let table_id_column_index = push_column(
        &mut create_physical_table_task.table_info,
        DATA_SCHEMA_TABLE_ID_COLUMN_NAME,
        ConcreteDataType::uint32_datatype(),
        false,
    );
    let extra_tag_column_index = push_column(
        &mut create_physical_table_task.table_info,
        "extra_tag",
        ConcreteDataType::string_datatype(),
        true,
    );
    create_physical_table_task
        .table_info
        .meta
        .partition_key_indices = vec![extra_tag_column_index, table_id_column_index];

    let TableMetadata {
        table_id,
        table_route,
        ..
    } = ddl_context
        .table_metadata_allocator
        .create(&create_physical_table_task)
        .await
        .unwrap();
    create_physical_table_task.set_table_id(table_id);
    create_physical_table_metadata(
        &ddl_context,
        create_physical_table_task.table_info.clone(),
        TableRouteValue::Physical(table_route),
    )
    .await;

    let mut procedure = CreateLogicalTablesProcedure::new(
        vec![test_create_logical_table_task("foo")],
        table_id,
        ddl_context.clone(),
    );
    let status = procedure.on_prepare().await.unwrap();
    assert_matches!(
        status,
        Status::Executing {
            persist: true,
            clean_poisons: false
        }
    );

    let ctx = new_test_procedure_context();
    procedure.execute(&ctx).await.unwrap();
    let status = procedure.execute(&ctx).await.unwrap();
    let table_ids = status.downcast_output_ref::<Vec<u32>>().unwrap().clone();

    // The engine rejects a request that occupies a reserved identity column.
    let mut creates = None;
    while let Ok((_, request)) = rx.try_recv() {
        if let Some(region_request::Body::Creates(body)) = request.body {
            creates = Some(body);
        }
    }
    let creates = creates.unwrap();
    assert_eq!(creates.requests.len(), 1);
    let requested_columns = creates.requests[0]
        .column_defs
        .iter()
        .map(|def| def.column_def.as_ref().unwrap().name.as_str())
        .collect::<Vec<_>>();
    assert!(
        !requested_columns
            .iter()
            .any(|name| is_metric_engine_internal_column(name)),
        "logical region request must not occupy internal columns: {requested_columns:?}"
    );
    assert!(requested_columns.contains(&"extra_tag"));

    let logical_table_info = get_raw_table_info(&ddl_context, table_ids[0]).await;
    let column_names = logical_table_info
        .meta
        .schema
        .column_schemas()
        .iter()
        .map(|column| column.name.as_str())
        .collect::<Vec<_>>();
    assert!(
        !column_names.contains(&DATA_SCHEMA_TABLE_ID_COLUMN_NAME),
        "internal identity column must not be merged into the logical schema: {column_names:?}"
    );
    assert!(column_names.contains(&"extra_tag"));

    // The user partition column is still merged as a nullable string tag of the primary key.
    let extra_tag_index = logical_table_info
        .meta
        .schema
        .column_index_by_name("extra_tag")
        .unwrap();
    assert!(
        logical_table_info
            .meta
            .primary_key_indices
            .contains(&extra_tag_index),
        "merged partition column must be part of the primary key"
    );
    let extra_tag = &logical_table_info.meta.schema.column_schemas()[extra_tag_index];
    assert_eq!(extra_tag.data_type, ConcreteDataType::string_datatype());
    assert!(extra_tag.is_nullable());
}

struct ChunkedTxnBackend {
    inner: Arc<MemoryKvBackend<Error>>,
    max_ops: usize,
    active: AtomicBool,
    logical_gate: Option<Arc<Semaphore>>,
    fail_gate: Option<Arc<Semaphore>>,
    fail_table_name: Mutex<Option<String>>,
    calls: AtomicUsize,
    completed: AtomicUsize,
    peak_in_flight: AtomicUsize,
}

impl ChunkedTxnBackend {
    fn new(max_ops: usize) -> Self {
        Self {
            inner: Arc::new(MemoryKvBackend::default()),
            max_ops,
            active: AtomicBool::new(false),
            logical_gate: None,
            fail_gate: None,
            fail_table_name: Mutex::new(None),
            calls: AtomicUsize::new(0),
            completed: AtomicUsize::new(0),
            peak_in_flight: AtomicUsize::new(0),
        }
    }

    fn activate(&self) {
        self.active.store(true, Ordering::SeqCst);
    }

    fn set_fail_table_name(&self, name: Option<&str>) {
        *self.fail_table_name.lock().unwrap() = name.map(str::to_owned);
    }
}

fn is_logical_metadata_txn(txn: &Txn) -> bool {
    txn.req().success.iter().any(|op| match op {
        TxnOp::Put(key, _) => key.as_slice().starts_with(b"__table_name/"),
        TxnOp::Get(_) | TxnOp::Delete(_) => false,
    })
}

#[async_trait::async_trait]
impl TxnService for ChunkedTxnBackend {
    type Error = Error;

    async fn txn(&self, txn: Txn) -> Result<TxnResponse> {
        if !self.active.load(Ordering::Acquire) {
            return self.inner.txn(txn).await;
        }

        let is_logical = is_logical_metadata_txn(&txn);
        if is_logical {
            assert!(
                txn.max_operations() <= self.max_ops,
                "logical metadata txn exceeds {} ops",
                self.max_ops
            );
        }
        let calls = self.calls.fetch_add(1, Ordering::SeqCst) + 1;
        self.peak_in_flight.fetch_max(
            calls - self.completed.load(Ordering::SeqCst),
            Ordering::SeqCst,
        );

        let result = if is_logical {
            let should_fail = self
                .fail_table_name
                .lock()
                .unwrap()
                .as_deref()
                .is_some_and(|name| {
                    txn.req().success.iter().any(|op| {
                        matches!(op, TxnOp::Put(key, _) if key.as_slice().ends_with(name.as_bytes()))
                    })
                });
            if should_fail {
                if let Some(gate) = &self.fail_gate {
                    gate.acquire().await.unwrap().forget();
                }
                Err(Error::retry_later(
                    crate::error::UnexpectedSnafu {
                        err_msg: "injected logical table metadata txn failure",
                    }
                    .build(),
                ))
            } else {
                if let Some(gate) = &self.logical_gate {
                    gate.acquire().await.unwrap().forget();
                }
                self.inner.txn(txn).await
            }
        } else {
            self.inner.txn(txn).await
        };

        self.completed.fetch_add(1, Ordering::SeqCst);
        result
    }

    fn txn_capability(&self) -> Option<TxnCapability> {
        Some(TxnCapability {
            max_ops: self.max_ops,
        })
    }
}

#[async_trait::async_trait]
impl KvBackend for ChunkedTxnBackend {
    fn capabilities(&self) -> KvBackendCapabilities {
        self.inner.capabilities()
    }

    fn name(&self) -> &str {
        "chunked_txn_test"
    }

    fn as_any(&self) -> &dyn Any {
        self
    }

    async fn range(&self, req: RangeRequest) -> Result<RangeResponse> {
        self.inner.range(req).await
    }

    async fn put(&self, req: PutRequest) -> Result<PutResponse> {
        self.inner.put(req).await
    }

    async fn batch_put(&self, req: BatchPutRequest) -> Result<BatchPutResponse> {
        self.inner.batch_put(req).await
    }

    async fn batch_get(&self, req: BatchGetRequest) -> Result<BatchGetResponse> {
        self.inner.batch_get(req).await
    }

    async fn delete_range(&self, req: DeleteRangeRequest) -> Result<DeleteRangeResponse> {
        self.inner.delete_range(req).await
    }

    async fn batch_delete(&self, req: BatchDeleteRequest) -> Result<BatchDeleteResponse> {
        self.inner.batch_delete(req).await
    }
}

#[tokio::test]
async fn test_on_create_metadata_bounds_drains_and_replays_chunks() {
    common_telemetry::init_default_ut_logging();
    let max_txn_ops = 6;
    let chunk_size = max_txn_ops / 3;
    let chunk_count = MAX_CONCURRENT_LOGICAL_TABLE_METADATA_TXN_CHUNKS + 1;
    let task_count = chunk_count * chunk_size;

    let gate = Arc::new(Semaphore::new(0));
    let fail_gate = Arc::new(Semaphore::new(0));
    let mut backend = ChunkedTxnBackend::new(max_txn_ops);
    backend.logical_gate = Some(gate.clone());
    backend.fail_gate = Some(fail_gate.clone());
    let backend = Arc::new(backend);
    let kv_backend: KvBackendRef = backend.clone();
    let (tx, _rx) = mpsc::channel(8);
    let handler = DatanodeWatcher::new(tx).with_handler(make_creates_request_handler(
        test_column_metadatas(&["cpu", "host"]),
    ));
    let mut ddl =
        new_ddl_context_with_kv_backend(Arc::new(MockDatanodeManager::new(handler)), kv_backend);
    let physical_table_id = create_physical_table(&ddl, "phy_table").await;
    let invalidator = Arc::new(crate::ddl::test_util::FailOnceInvalidator::default());
    ddl.cache_invalidator = invalidator.clone();
    let tasks = (0..task_count)
        .map(|i| test_create_logical_table_task(&format!("logical_{i}")))
        .collect::<Vec<_>>();
    let mut procedure = CreateLogicalTablesProcedure::new(tasks, physical_table_id, ddl.clone());
    procedure.on_prepare().await.unwrap();
    let ctx = new_test_procedure_context();
    procedure.execute(&ctx).await.unwrap();

    let logical_start = physical_table_id + 1;
    let failed_chunk_start = logical_start + chunk_size as TableId;
    let fail_name = format!("logical_{chunk_size}");
    backend.set_fail_table_name(Some(&fail_name));
    backend.activate();

    let mut future = Box::pin(procedure.on_create_metadata());
    assert!(futures::poll!(&mut future).is_pending());
    assert_eq!(
        backend.peak_in_flight.load(Ordering::SeqCst),
        MAX_CONCURRENT_LOGICAL_TABLE_METADATA_TXN_CHUNKS
    );
    let physical_info = get_raw_table_info(&ddl, physical_table_id).await;
    assert_column_name(
        &physical_info,
        &["ts", "value", "__table_id", "__tsid", "cpu", "host"],
    );
    let calls_after_window = backend.calls.load(Ordering::SeqCst);
    let completed_after_window = backend.completed.load(Ordering::SeqCst);

    // Only the second chunk fails; the other submitted chunks stay blocked.
    fail_gate.add_permits(1);
    assert!(futures::poll!(&mut future).is_pending());
    assert_eq!(backend.calls.load(Ordering::SeqCst), calls_after_window);
    assert_eq!(
        backend.completed.load(Ordering::SeqCst),
        completed_after_window + 1
    );

    gate.add_permits(MAX_CONCURRENT_LOGICAL_TABLE_METADATA_TXN_CHUNKS - 1);
    let result = loop {
        match futures::poll!(&mut future) {
            Poll::Ready(result) => break result,
            Poll::Pending => tokio::task::yield_now().await,
        }
    };
    let err = result.unwrap_err();
    assert!(err.is_retry_later());
    assert_eq!(backend.calls.load(Ordering::SeqCst), calls_after_window);
    assert_eq!(backend.completed.load(Ordering::SeqCst), calls_after_window);
    drop(future);
    assert_eq!(invalidator.calls.load(Ordering::Relaxed), 1);

    let window_end =
        logical_start + (MAX_CONCURRENT_LOGICAL_TABLE_METADATA_TXN_CHUNKS * chunk_size) as TableId;
    let failed_chunk_end = failed_chunk_start + chunk_size as TableId;
    for table_id in logical_start..logical_start + task_count as TableId {
        let exists = ddl
            .table_metadata_manager
            .table_info_manager()
            .get(table_id)
            .await
            .unwrap()
            .is_some();
        let should_exist = (logical_start..window_end).contains(&table_id)
            && !(failed_chunk_start..failed_chunk_end).contains(&table_id);
        assert_eq!(exists, should_exist, "table id {table_id}");
    }
    backend.set_fail_table_name(None);
    gate.add_permits(chunk_count);
    let calls_before_replay = backend.calls.load(Ordering::SeqCst);
    let status = procedure.on_create_metadata().await.unwrap();
    let table_ids = status.downcast_output_ref::<Vec<u32>>().unwrap();
    assert_eq!(
        *table_ids,
        (logical_start..logical_start + task_count as TableId).collect::<Vec<_>>()
    );
    assert_eq!(invalidator.calls.load(Ordering::Relaxed), 2);
    assert_eq!(
        backend.calls.load(Ordering::SeqCst),
        calls_before_replay + chunk_count
    );
    assert_eq!(
        backend.completed.load(Ordering::SeqCst),
        backend.calls.load(Ordering::SeqCst)
    );
    for table_id in logical_start..logical_start + task_count as TableId {
        assert!(
            ddl.table_metadata_manager
                .table_info_manager()
                .get(table_id)
                .await
                .unwrap()
                .is_some(),
            "table id {table_id} must exist after replay"
        );
    }
    let physical_info = get_raw_table_info(&ddl, physical_table_id).await;
    assert_column_name(
        &physical_info,
        &["ts", "value", "__table_id", "__tsid", "cpu", "host"],
    );
}
