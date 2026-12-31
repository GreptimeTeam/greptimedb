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

use common_base::Plugins;

use crate::handlers::{FlowServiceHandlerRef, ProcedureServiceHandlerRef, TableMutationHandlerRef};

/// Shared state for SQL functions.
/// The handlers in state may be `None` in cli command-line or test cases.
#[derive(Clone, Default)]
pub struct FunctionState {
    /// Process plugins available to dynamically registered functions.
    pub plugins: Plugins,
    // The table mutation handler
    pub table_mutation_handler: Option<TableMutationHandlerRef>,
    // The procedure service handler
    pub procedure_service_handler: Option<ProcedureServiceHandlerRef>,
    // The flownode handler
    pub flow_service_handler: Option<FlowServiceHandlerRef>,
}

impl FunctionState {
    /// Create a mock [`FunctionState`] for test.
    #[cfg(any(test, feature = "testing"))]
    pub fn mock() -> Self {
        Self::mock_with_procedure_state_counter(Default::default())
    }

    /// Creates a mock state that counts procedure state queries.
    #[cfg(any(test, feature = "testing"))]
    pub fn mock_with_procedure_state_counter(
        calls: std::sync::Arc<std::sync::atomic::AtomicUsize>,
    ) -> Self {
        Self::mock_with_procedure_results(calls, Some("test_pid".to_string()))
    }

    #[cfg(any(test, feature = "testing"))]
    pub(crate) fn mock_with_procedure_results(
        calls: std::sync::Arc<std::sync::atomic::AtomicUsize>,
        migration_pid: Option<String>,
    ) -> Self {
        use std::sync::Arc;
        use std::sync::atomic::{AtomicUsize, Ordering};

        use api::v1::meta::{ProcedureStatus, ReconcileRequest};
        use async_trait::async_trait;
        use common_base::AffectedRows;
        use common_meta::rpc::procedure::{
            GcRegionsRequest, GcResponse, GcTableRequest, ManageRegionFollowerRequest,
            MigrateRegionRequest, ProcedureStateResponse,
        };
        use common_query::Output;
        use common_query::error::Result;
        use session::context::QueryContextRef;
        use store_api::region_request::RegionCompactRequest;
        use store_api::storage::RegionId;
        use table::requests::{
            BuildIndexTableRequest, CompactTableRequest, DeleteRequest, FlushTableRequest,
            InsertRequest,
        };
        use table::table_name::TableName;

        use crate::flow_admin_args::AdminArg;
        use crate::handlers::{FlowServiceHandler, ProcedureServiceHandler, TableMutationHandler};
        struct MockProcedureServiceHandler {
            calls: Arc<AtomicUsize>,
            migration_pid: Option<String>,
        }
        struct MockTableMutationHandler;
        struct MockFlowServiceHandler;
        const ROWS: usize = 42;

        #[async_trait]
        impl ProcedureServiceHandler for MockProcedureServiceHandler {
            async fn purge_table(
                &self,
                _query_ctx: QueryContextRef,
                _table_name: table::table_name::TableName,
            ) -> Result<()> {
                Ok(())
            }

            async fn migrate_region(
                &self,
                _ctx: QueryContextRef,
                _request: MigrateRegionRequest,
            ) -> Result<Option<String>> {
                Ok(self.migration_pid.clone())
            }

            async fn reconcile(&self, _request: ReconcileRequest) -> Result<Option<String>> {
                Ok(Some("test_pid".to_string()))
            }

            async fn query_procedure_state(&self, _pid: &str) -> Result<ProcedureStateResponse> {
                self.calls.fetch_add(1, Ordering::Relaxed);
                Ok(ProcedureStateResponse {
                    status: ProcedureStatus::Done.into(),
                    error: "OK".to_string(),
                    ..Default::default()
                })
            }

            async fn manage_region_follower(
                &self,
                _query_ctx: QueryContextRef,
                _request: ManageRegionFollowerRequest,
            ) -> Result<()> {
                Ok(())
            }

            async fn gc_regions(
                &self,
                _context: QueryContextRef,
                _request: GcRegionsRequest,
            ) -> Result<GcResponse> {
                Ok(GcResponse {
                    processed_regions: 1,
                    need_retry_regions: vec![],
                    deleted_files: 0,
                    deleted_indexes: 0,
                })
            }

            async fn gc_table(
                &self,
                _context: QueryContextRef,
                _request: GcTableRequest,
            ) -> Result<GcResponse> {
                Ok(GcResponse {
                    processed_regions: 1,
                    need_retry_regions: vec![],
                    deleted_files: 0,
                    deleted_indexes: 0,
                })
            }
        }

        #[async_trait]
        impl TableMutationHandler for MockTableMutationHandler {
            async fn insert(
                &self,
                _request: InsertRequest,
                _ctx: QueryContextRef,
            ) -> Result<Output> {
                Ok(Output::new_with_affected_rows(ROWS))
            }

            async fn delete(
                &self,
                _request: DeleteRequest,
                _ctx: QueryContextRef,
            ) -> Result<AffectedRows> {
                Ok(ROWS)
            }

            async fn warmup_table(
                &self,
                _table_name: TableName,
                _range: Option<common_time::range::TimestampRange>,
                _ctx: QueryContextRef,
            ) -> Result<AffectedRows> {
                Ok(ROWS)
            }

            async fn flush(
                &self,
                _request: FlushTableRequest,
                _ctx: QueryContextRef,
            ) -> Result<AffectedRows> {
                Ok(ROWS)
            }

            async fn clear_cache(
                &self,
                _node_id: Option<u64>,
                _target: store_api::cache_inspect::CacheTarget,
                _ctx: QueryContextRef,
            ) -> Result<AffectedRows> {
                Ok(ROWS)
            }

            async fn compact(
                &self,
                _request: CompactTableRequest,
                _ctx: QueryContextRef,
            ) -> Result<AffectedRows> {
                Ok(ROWS)
            }

            async fn build_index(
                &self,
                _request: BuildIndexTableRequest,
                _ctx: QueryContextRef,
            ) -> Result<AffectedRows> {
                Ok(ROWS)
            }

            async fn flush_region(
                &self,
                _region_id: RegionId,
                _ctx: QueryContextRef,
            ) -> Result<AffectedRows> {
                Ok(ROWS)
            }

            async fn compact_region(
                &self,
                _region_id: RegionId,
                _request: RegionCompactRequest,
                _ctx: QueryContextRef,
            ) -> Result<AffectedRows> {
                Ok(ROWS)
            }

            async fn cancel_region_compaction(
                &self,
                _region_id: RegionId,
                _task_id: String,
                _ctx: QueryContextRef,
            ) -> Result<AffectedRows> {
                Ok(ROWS)
            }

            async fn discard_unflushed_data(
                &self,
                _region_id: RegionId,
                _ctx: QueryContextRef,
            ) -> Result<AffectedRows> {
                Ok(ROWS)
            }

            async fn discard_unflushed_data_by_table(
                &self,
                _table_name: TableName,
                _ctx: QueryContextRef,
            ) -> Result<AffectedRows> {
                Ok(ROWS)
            }

            /// Returns the node id; the table form adds ROWS, so tests can tell the forms apart.
            async fn discard_pending_tails(
                &self,
                _region_id: RegionId,
                node_id: u64,
                _ctx: QueryContextRef,
            ) -> Result<AffectedRows> {
                Ok(node_id as AffectedRows)
            }

            async fn discard_pending_tails_by_table(
                &self,
                _table_name: TableName,
                node_id: u64,
                _ctx: QueryContextRef,
            ) -> Result<AffectedRows> {
                Ok(ROWS + node_id as AffectedRows)
            }
        }

        #[async_trait]
        impl FlowServiceHandler for MockFlowServiceHandler {
            async fn flush(
                &self,
                _catalog: &str,
                _flow: &str,
                _ctx: QueryContextRef,
            ) -> Result<api::v1::flow::FlowResponse> {
                todo!()
            }

            async fn admin(
                &self,
                _catalog: &str,
                _flow: &str,
                _function: &str,
                _args: Vec<AdminArg>,
                _ctx: QueryContextRef,
            ) -> Result<api::v1::flow::FlowResponse> {
                Ok(api::v1::flow::FlowResponse::default())
            }
        }

        Self {
            plugins: Plugins::default(),
            table_mutation_handler: Some(Arc::new(MockTableMutationHandler)),
            procedure_service_handler: Some(Arc::new(MockProcedureServiceHandler {
                calls,
                migration_pid,
            })),
            flow_service_handler: Some(Arc::new(MockFlowServiceHandler)),
        }
    }
}
