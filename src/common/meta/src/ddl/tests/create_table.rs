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
use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use api::region::RegionResponse;
use api::v1::meta::{Partition, Peer};
use api::v1::region::{RegionRequest, region_request};
use api::v1::{ColumnDataType, SemanticType};
use common_error::ext::ErrorExt;
use common_error::status_code::StatusCode;
use common_procedure::{Context as ProcedureContext, Procedure, ProcedureId, Status};
use common_procedure_test::{
    MockContextProvider, execute_procedure_until, execute_procedure_until_done,
};
use common_wal::options::{KafkaWalOptions, WalOptions};
use datatypes::prelude::ConcreteDataType;
use datatypes::schema::ColumnSchema;
use store_api::metadata::ColumnMetadata;
use store_api::metric_engine_consts::TABLE_COLUMN_METADATA_EXTENSION_KEY;
use store_api::region_engine::RegionRole;
use store_api::storage::RegionId;
use tokio::sync::mpsc;

use crate::ddl::create_table::{CreateTableData, CreateTableProcedure, CreateTableState};
use crate::ddl::test_util::columns::TestColumnDefBuilder;
use crate::ddl::test_util::create_table::{
    TestCreateTableExprBuilder, build_raw_table_info_from_expr,
};
use crate::ddl::test_util::datanode_handler::{
    DatanodeWatcher, NaiveDatanodeHandler, RetryErrorDatanodeHandler,
    UnexpectedErrorDatanodeHandler,
};
use crate::ddl::test_util::{
    assert_column_name, create_default_schema, get_raw_table_info, put_datanode_address,
};
use crate::error::{Error, Result};
use crate::key::table_route::TableRouteValue;
use crate::kv_backend::memory::MemoryKvBackend;
use crate::rpc::ddl::CreateTableTask;
use crate::test_util::{MockDatanodeManager, new_ddl_context, new_ddl_context_with_kv_backend};

fn create_request_handler(_peer: Peer, request: RegionRequest) -> Result<RegionResponse> {
    let _ = _peer;
    if let region_request::Body::Create(_) = request.body.unwrap() {
        let mut response = RegionResponse::new(0);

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
                ColumnMetadata {
                    column_schema: ColumnSchema::new(
                        "cpu",
                        ConcreteDataType::float64_datatype(),
                        false,
                    ),
                    semantic_type: SemanticType::Tag,
                    column_id: 2,
                },
            ])
            .unwrap(),
        );
        return Ok(response);
    }

    Ok(RegionResponse::new(0))
}

fn assert_create_request(
    peer: Peer,
    request: RegionRequest,
    expected_peer_id: u64,
    expected_region_id: RegionId,
) {
    assert_eq!(peer.id, expected_peer_id);
    let Some(region_request::Body::Create(req)) = request.body else {
        unreachable!();
    };
    assert_eq!(req.region_id, expected_region_id);
}

#[test]
fn test_deserialize_legacy_create_table_data_region_wal_options() {
    let mut json = serde_json::to_value(CreateTableData::new(
        test_create_table_task("foo"),
        Default::default(),
    ))
    .unwrap();
    json["region_wal_options"] = serde_json::json!({
        "0": serde_json::to_string(&WalOptions::Kafka(KafkaWalOptions::new(
            "topic_a".to_string(),
        )))
        .unwrap(),
    });

    let data: CreateTableData = serde_json::from_value(json).unwrap();

    assert_eq!(
        data.region_wal_options.unwrap(),
        HashMap::from([(
            0,
            WalOptions::Kafka(KafkaWalOptions::new("topic_a".to_string())),
        )])
    );
}

#[cfg(feature = "enterprise")]
#[tokio::test]
async fn test_metric_kll_recovery_preserves_create_options() {
    use store_api::metric_engine_consts::{METRIC_INTERNAL_KLL_KEY, PHYSICAL_TABLE_METADATA_KEY};
    use store_api::mito_engine_options::SST_FORMAT_KEY;

    let context = new_ddl_context(Arc::new(MockDatanodeManager::new(())));
    let enabled = std::env::var("GREPTIME_DISABLE_METRIC_INTERNAL_KLL").as_deref() != Ok("true");
    let requests_kll = |p: &CreateTableProcedure| {
        p.executor
            .builder()
            .template()
            .options
            .contains_key(METRIC_INTERNAL_KLL_KEY)
    };
    for (physical, format, default_kll) in [
        (true, None, false),
        (true, Some("flat"), false),
        (true, Some("narthex"), true),
        (true, Some("Narthex"), false),
        (false, Some("narthex"), false),
    ] {
        let mut task = if physical {
            crate::ddl::test_util::test_create_physical_table_task("metrics")
        } else {
            test_create_table_task("metrics")
        };
        for options in [
            &mut task.table_info.meta.options.extra_options,
            &mut task.create_table.table_options,
        ] {
            if physical {
                options.insert(PHYSICAL_TABLE_METADATA_KEY.into(), String::new());
            }
            if let Some(format) = format {
                options.insert(SST_FORMAT_KEY.into(), format.into());
            }
        }
        let expected = enabled && default_kll;
        task.table_info
            .meta
            .options
            .extra_options
            .insert(METRIC_INTERNAL_KLL_KEY.into(), String::new());
        let mut procedure = CreateTableProcedure::new(task, context.clone()).unwrap();
        assert_eq!(expected, requests_kll(&procedure));
        assert!(
            !procedure
                .data
                .task
                .table_info
                .meta
                .options
                .extra_options
                .contains_key(METRIC_INTERNAL_KLL_KEY)
        );

        // Replay a decision made with a different setting or by an older leader.
        let options = &mut procedure.data.task.create_table.table_options;
        if expected {
            options.remove(METRIC_INTERNAL_KLL_KEY);
        } else {
            options.insert(METRIC_INTERNAL_KLL_KEY.into(), String::new());
        }
        let recovered =
            CreateTableProcedure::from_json(&procedure.dump().unwrap(), context.clone()).unwrap();
        assert_eq!(!expected, requests_kll(&recovered));
    }
}

pub(crate) fn test_create_table_task(name: &str) -> CreateTableTask {
    let create_table = TestCreateTableExprBuilder::default()
        .column_defs([
            TestColumnDefBuilder::default()
                .name("ts")
                .data_type(ColumnDataType::TimestampMillisecond)
                .semantic_type(SemanticType::Timestamp)
                .build()
                .unwrap()
                .into(),
            TestColumnDefBuilder::default()
                .name("host")
                .data_type(ColumnDataType::String)
                .semantic_type(SemanticType::Tag)
                .build()
                .unwrap()
                .into(),
            TestColumnDefBuilder::default()
                .name("cpu")
                .data_type(ColumnDataType::Float64)
                .semantic_type(SemanticType::Field)
                .build()
                .unwrap()
                .into(),
        ])
        .time_index("ts")
        .primary_keys(["host".into()])
        .table_name(name)
        .build()
        .unwrap()
        .into();
    let table_info = build_raw_table_info_from_expr(&create_table);
    CreateTableTask {
        create_table,
        // Single region
        partitions: vec![Partition::default()],
        table_info,
    }
}

#[tokio::test]
async fn test_on_prepare_rejects_missing_schema() {
    let context = new_ddl_context(Arc::new(MockDatanodeManager::new(())));
    // Even a leftover table name must not make IF NOT EXISTS succeed.
    context
        .table_metadata_manager
        .create_table_metadata(
            test_create_table_task("leftover").table_info,
            TableRouteValue::physical(vec![]),
            HashMap::new(),
        )
        .await
        .unwrap();
    for (name, if_not_exists) in [("new_table", false), ("leftover", true)] {
        let mut task = test_create_table_task(name);
        task.create_table.create_if_not_exists = if_not_exists;
        let mut procedure = CreateTableProcedure::new(task, context.clone()).unwrap();
        assert_matches!(
            procedure
                .executor
                .on_prepare(&context.table_metadata_manager)
                .await,
            Err(Error::SchemaNotFound { .. })
        );
        assert_matches!(
            procedure.on_prepare().await,
            Err(Error::SchemaNotFound { .. })
        );
    }
}

#[tokio::test]
async fn test_on_prepare_table_exists_err() {
    let node_manager = Arc::new(MockDatanodeManager::new(()));
    let ddl_context = new_ddl_context(node_manager);
    create_default_schema(&ddl_context).await;
    let task = test_create_table_task("foo");
    assert!(!task.create_table.create_if_not_exists);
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
    let mut procedure = CreateTableProcedure::new(task, ddl_context).unwrap();
    let err = procedure.on_prepare().await.unwrap_err();
    assert_matches!(err, Error::TableAlreadyExists { .. });
    assert_eq!(err.status_code(), StatusCode::TableAlreadyExists);
}

#[tokio::test]
async fn test_on_prepare_with_create_if_table_exists() {
    let node_manager = Arc::new(MockDatanodeManager::new(()));
    let ddl_context = new_ddl_context(node_manager);
    create_default_schema(&ddl_context).await;
    let mut task = test_create_table_task("foo");
    task.create_table.create_if_not_exists = true;
    task.table_info.ident.table_id = 1024;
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
    let mut procedure = CreateTableProcedure::new(task, ddl_context).unwrap();
    let status = procedure.on_prepare().await.unwrap();
    assert_matches!(status, Status::Done { output: Some(..) });
    let table_id = *status.downcast_output_ref::<u32>().unwrap();
    assert_eq!(table_id, 1024);
}

#[tokio::test]
async fn test_on_prepare_without_create_if_table_exists() {
    let node_manager = Arc::new(MockDatanodeManager::new(()));
    let ddl_context = new_ddl_context(node_manager);
    create_default_schema(&ddl_context).await;
    let mut task = test_create_table_task("foo");
    task.create_table.create_if_not_exists = true;
    let mut procedure = CreateTableProcedure::new(task, ddl_context).unwrap();
    let status = procedure.on_prepare().await.unwrap();
    assert_matches!(
        status,
        Status::Executing {
            persist: true,
            clean_poisons: false
        }
    );
    assert_eq!(procedure.table_id(), 1024);
}

#[tokio::test]
async fn test_on_datanode_create_regions_should_retry() {
    common_telemetry::init_default_ut_logging();
    let node_manager = Arc::new(MockDatanodeManager::new(RetryErrorDatanodeHandler));
    let ddl_context = new_ddl_context(node_manager);
    create_default_schema(&ddl_context).await;
    let task = test_create_table_task("foo");
    assert!(!task.create_table.create_if_not_exists);
    let mut procedure = CreateTableProcedure::new(task, ddl_context).unwrap();
    procedure.on_prepare().await.unwrap();
    let ctx = ProcedureContext {
        procedure_id: ProcedureId::random(),
        provider: Arc::new(MockContextProvider::default()),
        event_context: None,
    };
    let error = procedure.execute(&ctx).await.unwrap_err();
    assert!(error.is_retry_later());
}

#[tokio::test]
async fn test_on_datanode_create_regions_should_not_retry() {
    common_telemetry::init_default_ut_logging();
    let node_manager = Arc::new(MockDatanodeManager::new(UnexpectedErrorDatanodeHandler));
    let ddl_context = new_ddl_context(node_manager);
    create_default_schema(&ddl_context).await;
    let task = test_create_table_task("foo");
    assert!(!task.create_table.create_if_not_exists);
    let mut procedure = CreateTableProcedure::new(task, ddl_context).unwrap();
    procedure.on_prepare().await.unwrap();
    let ctx = ProcedureContext {
        procedure_id: ProcedureId::random(),
        provider: Arc::new(MockContextProvider::default()),
        event_context: None,
    };
    let error = procedure.execute(&ctx).await.unwrap_err();
    assert!(!error.is_retry_later());
}

#[tokio::test]
async fn test_on_datanode_create_regions_remaps_addresses_when_retrying() {
    let (tx, mut rx) = mpsc::channel(8);
    let datanode_handler = DatanodeWatcher::new(tx).with_handler(create_request_handler);
    let node_manager = Arc::new(MockDatanodeManager::new(datanode_handler));
    let ddl_context = new_ddl_context(node_manager);
    create_default_schema(&ddl_context).await;
    let task = test_create_table_task("foo");
    let mut procedure = CreateTableProcedure::new(task, ddl_context.clone()).unwrap();
    procedure.on_prepare().await.unwrap();

    let table_route = procedure.data.table_route.as_mut().unwrap();
    let leader = table_route.region_routes[0].leader_peer.as_mut().unwrap();
    leader.addr = "old-addr".to_string();
    put_datanode_address(&ddl_context, leader.id, "new-addr").await;

    procedure.on_datanode_create_regions(true).await.unwrap();

    let (peer, _) = rx.try_recv().unwrap();
    assert_eq!(peer.addr, "new-addr");
}

#[tokio::test]
async fn test_on_create_metadata_error() {
    common_telemetry::init_default_ut_logging();
    let node_manager = Arc::new(MockDatanodeManager::new(NaiveDatanodeHandler));
    let ddl_context = new_ddl_context(node_manager);
    create_default_schema(&ddl_context).await;
    let task = test_create_table_task("foo");
    assert!(!task.create_table.create_if_not_exists);
    let mut procedure = CreateTableProcedure::new(task.clone(), ddl_context.clone()).unwrap();
    procedure.on_prepare().await.unwrap();
    let ctx = ProcedureContext {
        procedure_id: ProcedureId::random(),
        provider: Arc::new(MockContextProvider::default()),
        event_context: None,
    };
    procedure.execute(&ctx).await.unwrap();
    let mut task = task;
    // Creates table metadata(different with the task)
    task.table_info.ident.table_id = procedure.table_id();
    ddl_context
        .table_metadata_manager
        .create_table_metadata(
            task.table_info.clone(),
            TableRouteValue::physical(vec![]),
            HashMap::new(),
        )
        .await
        .unwrap();
    // Triggers procedure to create table metadata
    let error = procedure.execute(&ctx).await.unwrap_err();
    assert!(!error.is_retry_later());
}

#[tokio::test]
async fn test_on_create_metadata() {
    common_telemetry::init_default_ut_logging();
    let (tx, mut rx) = mpsc::channel(8);
    let datanode_handler = DatanodeWatcher::new(tx).with_handler(create_request_handler);
    let node_manager = Arc::new(MockDatanodeManager::new(datanode_handler));
    let ddl_context = new_ddl_context(node_manager);
    create_default_schema(&ddl_context).await;
    let task = test_create_table_task("foo");
    assert!(!task.create_table.create_if_not_exists);
    let mut procedure = CreateTableProcedure::new(task, ddl_context.clone()).unwrap();
    procedure.on_prepare().await.unwrap();
    let ctx = ProcedureContext {
        procedure_id: ProcedureId::random(),
        provider: Arc::new(MockContextProvider::default()),
        event_context: None,
    };
    procedure.execute(&ctx).await.unwrap();
    // Triggers procedure to create table metadata
    let status = procedure.execute(&ctx).await.unwrap();
    let table_id = *status.downcast_output_ref::<u32>().unwrap();
    assert_eq!(table_id, 1024);

    let (peer, request) = rx.try_recv().unwrap();
    rx.try_recv().unwrap_err();
    assert_create_request(peer, request, 0, RegionId::new(table_id, 0));

    let table_info = get_raw_table_info(&ddl_context, table_id).await;
    assert_column_name(&table_info, &["ts", "host", "cpu"]);
    assert_eq!(table_info.meta.column_ids, vec![0, 1, 2]);
}

#[tokio::test]
async fn test_memory_region_keeper_guard_dropped_on_procedure_done() {
    let node_manager = Arc::new(MockDatanodeManager::new(NaiveDatanodeHandler));
    let kv_backend = Arc::new(MemoryKvBackend::new());
    let ddl_context = new_ddl_context_with_kv_backend(node_manager, kv_backend);
    create_default_schema(&ddl_context).await;

    let task = test_create_table_task("foo");
    let mut procedure = CreateTableProcedure::new(task, ddl_context.clone()).unwrap();

    execute_procedure_until(&mut procedure, |p| {
        p.data.state == CreateTableState::CreateMetadata
    })
    .await;

    // Ensure that after running to the state `CreateMetadata`(just past `DatanodeCreateRegions`),
    // the opening regions should be recorded:
    let guards = &procedure.opening_regions;
    assert_eq!(guards.len(), 1);
    let (datanode_id, region_id) = (0, RegionId::new(procedure.table_id(), 0));
    assert_eq!(guards[0].info(), (datanode_id, region_id));
    assert!(
        ddl_context
            .memory_region_keeper
            .contains(datanode_id, region_id)
    );
    let operating_regions = ddl_context
        .memory_region_keeper
        .extract_operating_regions(datanode_id, &HashSet::from([region_id]));
    assert_eq!(
        operating_regions.get(&region_id).map(|region| region.role),
        Some(RegionRole::Leader)
    );

    execute_procedure_until_done(&mut procedure).await;

    // Ensure that when run to the end, the opening regions should be cleared:
    let guards = &procedure.opening_regions;
    assert!(guards.is_empty());
    assert!(
        !ddl_context
            .memory_region_keeper
            .contains(datanode_id, region_id)
    );
}

#[tokio::test]
async fn test_on_prepare_uses_peer_alloc_context_provider() {
    use std::sync::Mutex;

    use crate::affinity::{AffinityRequirements, PeerAllocContextProvider};
    use crate::ddl::table_meta::TableMetadataAllocator;
    use crate::error;
    use crate::peer::{PeerAllocContext, PeerAllocator};
    use crate::rpc::ddl::QueryContext;

    #[derive(Clone, Copy, PartialEq, Eq)]
    enum ProviderMode {
        Absent,
        Available,
        Error,
    }

    struct Provider {
        mode: ProviderMode,
        calls: Mutex<Vec<QueryContext>>,
    }

    #[async_trait::async_trait]
    impl PeerAllocContextProvider for Provider {
        async fn build(&self, query_context: &QueryContext) -> Result<PeerAllocContext> {
            self.calls.lock().unwrap().push(query_context.clone());
            if self.mode == ProviderMode::Error {
                return error::UnexpectedSnafu {
                    err_msg: "allocation context lookup failed",
                }
                .fail();
            }
            Ok(PeerAllocContext {
                affinity: AffinityRequirements::new(HashMap::from([("pool".into(), "a".into())])),
            })
        }
    }

    #[derive(Default)]
    struct Allocator(Mutex<Vec<PeerAllocContext>>);

    #[async_trait::async_trait]
    impl PeerAllocator for Allocator {
        async fn alloc(&self, num: usize, ctx: &PeerAllocContext) -> Result<Vec<Peer>> {
            self.0.lock().unwrap().push(ctx.clone());
            Ok(vec![Peer::empty(2); num])
        }
    }

    for (mode, table_exists) in [
        (ProviderMode::Available, false),
        (ProviderMode::Absent, false),
        (ProviderMode::Error, false),
        (ProviderMode::Error, true),
    ] {
        let provider = Arc::new(Provider {
            mode,
            calls: Mutex::new(Vec::new()),
        });
        let allocator = Arc::new(Allocator::default());
        let mut context = new_ddl_context(Arc::new(MockDatanodeManager::new(())));
        create_default_schema(&context).await;
        if mode != ProviderMode::Absent {
            context.peer_alloc_context_provider = Some(provider.clone());
        }
        context.table_metadata_allocator = Arc::new(TableMetadataAllocator::with_peer_allocator(
            context.table_metadata_allocator.table_id_allocator(),
            context.table_metadata_allocator.wal_options_allocator(),
            allocator.clone(),
        ));
        let mut task = test_create_table_task("provider_table");
        task.create_table.create_if_not_exists = true;
        if table_exists {
            context
                .table_metadata_manager
                .create_table_metadata(
                    task.table_info.clone(),
                    TableRouteValue::physical(vec![]),
                    HashMap::new(),
                )
                .await
                .unwrap();
        }
        let query_context = QueryContext {
            current_catalog: "test_catalog".into(),
            current_schema: "test_schema".into(),
            timezone: "UTC".into(),
            extensions: HashMap::from([("custom-key".into(), "custom-value".into())]),
            channel: 1,
            snapshot_seqs: HashMap::from([(1, 10)]),
            sst_min_sequences: HashMap::from([(1, 2)]),
        };
        let mut procedure =
            CreateTableProcedure::new_with_query_context(task, query_context.clone(), context)
                .unwrap();
        let result = procedure.on_prepare().await;
        if table_exists {
            assert_matches!(result.unwrap(), Status::Done { .. });
            assert!(provider.calls.lock().unwrap().is_empty());
            assert!(allocator.0.lock().unwrap().is_empty());
            continue;
        }
        let expected_calls = if mode == ProviderMode::Absent {
            vec![]
        } else {
            vec![query_context]
        };
        assert_eq!(*provider.calls.lock().unwrap(), expected_calls);
        if mode == ProviderMode::Error {
            let error = result.unwrap_err();
            assert_matches!(error, Error::Unexpected { .. });
            assert!(
                error
                    .to_string()
                    .contains("allocation context lookup failed")
            );
            assert_matches!(procedure.data.state, CreateTableState::Prepare);
            assert!(allocator.0.lock().unwrap().is_empty());
        } else {
            result.unwrap();
            assert_matches!(
                procedure.data.state,
                CreateTableState::DatanodeCreateRegions
            );
            let calls = allocator.0.lock().unwrap();
            assert_eq!(calls.len(), 1);
            let expected = if mode == ProviderMode::Available {
                PeerAllocContext {
                    affinity: AffinityRequirements::new(HashMap::from([(
                        "pool".into(),
                        "a".into(),
                    )])),
                }
            } else {
                PeerAllocContext::default()
            };
            assert_eq!(calls[0].affinity, expected.affinity);
        }
    }
}
