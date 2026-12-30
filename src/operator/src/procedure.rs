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

use api::v1::meta::ReconcileRequest;
use async_trait::async_trait;
use catalog::CatalogManagerRef;
use catalog::kvbackend::KvBackendCatalogManager;
use common_error::ext::BoxedError;
use common_function::handlers::ProcedureServiceHandler;
use common_meta::key::TableMetadataManagerRef;
use common_meta::key::table_name::TableNameManager;
use common_meta::procedure_executor::{ExecutorContext, ProcedureExecutorRef};
use common_meta::rpc::ddl::{DdlTask, SubmitDdlTaskRequest, TriggerReason};
use common_meta::rpc::procedure::{
    GcRegionsRequest as MetaGcRegionsRequest, GcResponse as MetaGcResponse,
    GcTableRequest as MetaGcTableRequest, ManageRegionFollowerRequest, MigrateRegionRequest,
    ProcedureStateResponse,
};
use common_query::error as query_error;
use common_query::error::Result as QueryResult;
use session::context::QueryContextRef;
use snafu::ResultExt;
use table::table_name::TableName;

use crate::error;
use crate::utils::to_executor_context;

/// The operator for procedures which implements [`ProcedureServiceHandler`].
#[derive(Clone)]
pub struct ProcedureServiceOperator {
    procedure_executor: ProcedureExecutorRef,
    catalog_manager: CatalogManagerRef,
    table_metadata_manager: TableMetadataManagerRef,
}

impl ProcedureServiceOperator {
    pub fn new(
        procedure_executor: ProcedureExecutorRef,
        catalog_manager: CatalogManagerRef,
        table_metadata_manager: TableMetadataManagerRef,
    ) -> Self {
        Self {
            procedure_executor,
            catalog_manager,
            table_metadata_manager,
        }
    }

    /// Returns the catalog associated with this operator.
    pub fn catalog_manager(&self) -> &CatalogManagerRef {
        &self.catalog_manager
    }
}

#[async_trait]
impl ProcedureServiceHandler for ProcedureServiceOperator {
    async fn purge_table(
        &self,
        query_ctx: QueryContextRef,
        table_name: TableName,
    ) -> QueryResult<()> {
        let dropped = self
            .table_metadata_manager
            .get_dropped_table(&table_name)
            .await
            .map_err(BoxedError::new)
            .context(query_error::ProcedureServiceSnafu)?
            .ok_or_else(|| {
                error::TableNotFoundSnafu {
                    table_name: table_name.to_string(),
                }
                .build()
            })
            .map_err(BoxedError::new)
            .context(query_error::ProcedureServiceSnafu)?;
        let executor_context = to_executor_context(query_ctx, TriggerReason::Manual);
        let request = SubmitDdlTaskRequest::new(DdlTask::new_purge_dropped_table(dropped.table_id));
        self.procedure_executor
            .submit_ddl_task(executor_context, request)
            .await
            .map_err(BoxedError::new)
            .context(query_error::ProcedureServiceSnafu)?;
        Ok(())
    }

    async fn migrate_region(
        &self,
        query_ctx: QueryContextRef,
        request: MigrateRegionRequest,
    ) -> QueryResult<Option<String>> {
        let executor_context = to_executor_context(query_ctx, TriggerReason::Manual);
        Ok(self
            .procedure_executor
            .migrate_region(&executor_context, request)
            .await
            .map_err(BoxedError::new)
            .context(query_error::ProcedureServiceSnafu)?
            .pid
            .map(|pid| String::from_utf8_lossy(&pid.key).to_string()))
    }

    async fn reconcile(&self, request: ReconcileRequest) -> QueryResult<Option<String>> {
        Ok(self
            .procedure_executor
            .reconcile(&ExecutorContext::default(), request)
            .await
            .map_err(BoxedError::new)
            .context(query_error::ProcedureServiceSnafu)?
            .pid
            .map(|pid| String::from_utf8_lossy(&pid.key).to_string()))
    }

    async fn query_procedure_state(&self, pid: &str) -> QueryResult<ProcedureStateResponse> {
        self.procedure_executor
            .query_procedure_state(&ExecutorContext::default(), pid)
            .await
            .map_err(BoxedError::new)
            .context(query_error::ProcedureServiceSnafu)
    }

    async fn manage_region_follower(
        &self,
        query_ctx: QueryContextRef,
        request: ManageRegionFollowerRequest,
    ) -> QueryResult<()> {
        let executor_context = to_executor_context(query_ctx, TriggerReason::Manual);
        self.procedure_executor
            .manage_region_follower(&executor_context, request)
            .await
            .map_err(BoxedError::new)
            .context(query_error::ProcedureServiceSnafu)
    }

    fn table_name_manager(&self) -> Option<&TableNameManager> {
        self.catalog_manager
            .as_any()
            .downcast_ref::<KvBackendCatalogManager>()
            .map(|catalog| catalog.table_metadata_manager_ref().table_name_manager())
    }

    async fn gc_regions(
        &self,
        query_ctx: QueryContextRef,
        request: MetaGcRegionsRequest,
    ) -> QueryResult<MetaGcResponse> {
        let executor_context = to_executor_context(query_ctx, TriggerReason::Manual);
        self.procedure_executor
            .gc_regions(&executor_context, request)
            .await
            .map_err(BoxedError::new)
            .context(query_error::ProcedureServiceSnafu)
    }

    async fn gc_table(
        &self,
        query_ctx: QueryContextRef,
        request: MetaGcTableRequest,
    ) -> QueryResult<MetaGcResponse> {
        let executor_context = to_executor_context(query_ctx, TriggerReason::Manual);
        self.procedure_executor
            .gc_table(&executor_context, request)
            .await
            .map_err(BoxedError::new)
            .context(query_error::ProcedureServiceSnafu)
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::sync::{Arc, Mutex};

    use api::v1::meta::{ProcedureDetailResponse, ReconcileResponse};
    use catalog::information_schema::NoopInformationExtension;
    use catalog::kvbackend::KvBackendCatalogManagerBuilder;
    use common_meta::key::TableMetadataManager;
    use common_meta::key::table_route::TableRouteValue;
    use common_meta::key::test_utils::new_test_table_info_with_name;
    use common_meta::kv_backend::memory::MemoryKvBackend;
    use common_meta::procedure_executor::{
        ExecutorContext, ProcedureExecutor, ProcedureExecutorRef,
    };
    use common_meta::rpc::ddl::{DdlTask, SubmitDdlTaskRequest, SubmitDdlTaskResponse};
    use common_meta::rpc::procedure::{
        AddRegionFollowerRequest, ManageRegionFollowerRequest, MigrateRegionResponse,
        ProcedureStateResponse,
    };
    use session::context::{QueryContextBuilder, QueryContextRef};
    use table::table_name::TableName;

    use super::*;

    #[derive(Default)]
    struct RecordingProcedureExecutor {
        requests: Mutex<Vec<SubmitDdlTaskRequest>>,
        contexts: Mutex<Vec<ExecutorContext>>,
        fail: bool,
    }

    #[async_trait]
    impl ProcedureExecutor for RecordingProcedureExecutor {
        async fn submit_ddl_task(
            &self,
            context: ExecutorContext,
            request: SubmitDdlTaskRequest,
        ) -> common_meta::error::Result<SubmitDdlTaskResponse> {
            self.contexts.lock().unwrap().push(context);
            self.requests.lock().unwrap().push(request);
            if self.fail {
                return common_meta::error::UnsupportedSnafu {
                    operation: "test purge failure",
                }
                .fail();
            }
            Ok(SubmitDdlTaskResponse::default())
        }
        async fn migrate_region(
            &self,
            _: &ExecutorContext,
            _: MigrateRegionRequest,
        ) -> common_meta::error::Result<MigrateRegionResponse> {
            unimplemented!()
        }
        async fn reconcile(
            &self,
            _: &ExecutorContext,
            _: ReconcileRequest,
        ) -> common_meta::error::Result<ReconcileResponse> {
            unimplemented!()
        }
        async fn query_procedure_state(
            &self,
            _: &ExecutorContext,
            _: &str,
        ) -> common_meta::error::Result<ProcedureStateResponse> {
            unimplemented!()
        }
        async fn manage_region_follower(
            &self,
            context: &ExecutorContext,
            _: ManageRegionFollowerRequest,
        ) -> common_meta::error::Result<()> {
            self.contexts.lock().unwrap().push(context.clone());
            Ok(())
        }
        async fn list_procedures(
            &self,
            _: &ExecutorContext,
        ) -> common_meta::error::Result<ProcedureDetailResponse> {
            unimplemented!()
        }
    }

    async fn operator_with_tombstone(
        table_id: u32,
        name: &TableName,
        fail: bool,
    ) -> (ProcedureServiceOperator, Arc<RecordingProcedureExecutor>) {
        let manager = Arc::new(TableMetadataManager::new(Arc::new(
            MemoryKvBackend::default(),
        )));
        let mut info = new_test_table_info_with_name(table_id, &name.table_name);
        info.catalog_name = name.catalog_name.clone();
        info.schema_name = name.schema_name.clone();
        let route = TableRouteValue::physical(vec![]);
        manager
            .create_table_metadata(info, route.clone(), HashMap::new())
            .await
            .unwrap();
        manager
            .delete_table_metadata(table_id, name, &route, &HashMap::new(), None)
            .await
            .unwrap();
        let executor = Arc::new(RecordingProcedureExecutor {
            fail,
            ..Default::default()
        });
        let operator = ProcedureServiceOperator::new(
            executor.clone() as ProcedureExecutorRef,
            catalog::memory::MemoryCatalogManager::new(),
            manager,
        );
        (operator, executor)
    }

    #[tokio::test]
    async fn test_table_name_manager_uses_catalog_backend() {
        let backend = Arc::new(MemoryKvBackend::default());
        let registry = cache::build_datanode_layered_cache_registry(backend.clone());
        let catalog = KvBackendCatalogManagerBuilder::new(
            Arc::new(NoopInformationExtension),
            backend,
            Arc::new(registry),
        )
        .build();
        let executor = Arc::new(RecordingProcedureExecutor::default());
        let metadata = Arc::new(TableMetadataManager::new(Arc::new(
            MemoryKvBackend::default(),
        )));
        let operator =
            ProcedureServiceOperator::new(executor.clone(), catalog.clone(), metadata.clone());
        assert!(std::ptr::eq(
            operator.table_name_manager().unwrap(),
            catalog.table_metadata_manager_ref().table_name_manager(),
        ));

        let operator = ProcedureServiceOperator::new(
            executor,
            catalog::memory::MemoryCatalogManager::new(),
            metadata,
        );
        assert!(operator.table_name_manager().is_none());
    }

    #[tokio::test]
    async fn test_purge_table_submits_tombstone_id_and_query_context() {
        let name = TableName::new("catalog", "schema", "metrics");
        let (operator, executor) = operator_with_tombstone(42, &name, false).await;
        let manager = operator.table_metadata_manager.clone();
        let mut live = new_test_table_info_with_name(99, "metrics");
        live.catalog_name = "catalog".to_string();
        live.schema_name = "schema".to_string();
        manager
            .create_table_metadata(live, TableRouteValue::physical(vec![]), HashMap::new())
            .await
            .unwrap();
        let query_ctx = QueryContextBuilder::default()
            .current_catalog("catalog".to_string())
            .current_schema("schema".to_string())
            .build()
            .into();

        operator.purge_table(query_ctx, name.clone()).await.unwrap();

        let requests = executor.requests.lock().unwrap();
        assert!(
            matches!(&requests[0].task, DdlTask::PurgeDroppedTable(task) if task.table_id == 42)
        );
        let contexts = executor.contexts.lock().unwrap();
        let query_context = contexts[0].query_context.as_ref().unwrap();
        assert_eq!(query_context.current_catalog, "catalog");
        assert_eq!(query_context.current_schema, "schema");
        assert_eq!(
            contexts[0].event_input.as_ref().map(|input| input.reason),
            Some(TriggerReason::Manual)
        );
    }

    #[tokio::test]
    async fn test_manage_region_follower_forwards_query_context() {
        let manager = Arc::new(TableMetadataManager::new(Arc::new(
            MemoryKvBackend::default(),
        )));
        let executor = Arc::new(RecordingProcedureExecutor::default());
        let operator = ProcedureServiceOperator::new(
            executor.clone(),
            catalog::memory::MemoryCatalogManager::new(),
            manager,
        );
        let query_ctx: QueryContextRef = QueryContextBuilder::default().build().into();

        operator
            .manage_region_follower(
                query_ctx,
                ManageRegionFollowerRequest::AddRegionFollower(AddRegionFollowerRequest {
                    region_id: 1,
                    peer_id: 2,
                }),
            )
            .await
            .unwrap();

        let contexts = executor.contexts.lock().unwrap();
        assert_eq!(contexts.len(), 1);
        // The default query context runs as the default user.
        assert_eq!(contexts[0].actor.as_deref(), Some("greptime"));
        assert_eq!(
            contexts[0].event_input.as_ref().map(|input| input.reason),
            Some(TriggerReason::Manual)
        );
    }

    #[tokio::test]
    async fn test_purge_table_missing_tombstone_is_table_not_found() {
        let manager = Arc::new(TableMetadataManager::new(Arc::new(
            MemoryKvBackend::default(),
        )));
        let executor = Arc::new(RecordingProcedureExecutor::default());
        let operator = ProcedureServiceOperator::new(
            executor.clone(),
            catalog::memory::MemoryCatalogManager::new(),
            manager,
        );
        let error = operator
            .purge_table(
                QueryContextBuilder::default()
                    .current_catalog("catalog".to_string())
                    .current_schema("schema".to_string())
                    .build()
                    .into(),
                TableName::new("catalog", "schema", "missing"),
            )
            .await
            .unwrap_err();
        assert_eq!(
            common_error::status_code::StatusCode::TableNotFound,
            common_error::ext::ErrorExt::status_code(&error)
        );
        assert!(executor.requests.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn test_purge_table_propagates_submission_failure() {
        let name = TableName::new("catalog", "schema", "metrics");
        let (operator, executor) = operator_with_tombstone(42, &name, true).await;
        assert!(
            operator
                .purge_table(
                    QueryContextBuilder::default()
                        .current_catalog("catalog".to_string())
                        .current_schema("schema".to_string())
                        .build()
                        .into(),
                    name,
                )
                .await
                .is_err()
        );
        assert_eq!(1, executor.requests.lock().unwrap().len());
    }
}
