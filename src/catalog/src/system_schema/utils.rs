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

pub mod tables;

use std::sync::{Arc, Weak};

use common_error::ext::BoxedError;
#[cfg(feature = "enterprise")]
use common_meta::key::TableMetadataManagerRef;
use common_query::logical_plan::{is_lossless_substrait_type, is_substrait_encodable_expr};
use common_recordbatch::SendableRecordBatchStream;
use common_recordbatch::adapter::AsyncRecordBatchStreamAdapter;
use datafusion::common::DFSchema;
use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion::error::DataFusionError;
use datafusion::logical_expr::ExprSchemable;
use datafusion::physical_plan::ExecutionPlan;
use datatypes::schema::SchemaRef;
use snafu::{OptionExt, ResultExt};
use store_api::storage::ScanRequest;

use crate::CatalogManager;
use crate::error::{
    Error, GetInformationExtensionSnafu, ProjectSchemaSnafu, Result,
    UpgradeWeakCatalogManagerRefSnafu,
};
use crate::information_schema::{
    DatanodeInspectKind, DatanodeInspectRequest, InformationExtensionRef,
    QueryOptionValueProviderRef,
};
use crate::kvbackend::KvBackendCatalogManager;
use crate::system_schema::semantic_graph::EntityGraphProviderRef;

/// Preserves Metasrv read errors across the DataFusion stream boundary.
pub(crate) fn map_stream_error(error: Error) -> DataFusionError {
    use common_meta::error::Error as MetaError;

    match error {
        Error::ListSchemas { .. }
        | Error::ListTables { .. }
        | Error::ListNodes { .. }
        | Error::ListProcedures { .. }
        | Error::ListRegionStats { .. }
        | Error::ListFlowStats { .. }
        | Error::ListFlows { .. }
        | Error::GetTableCache { .. }
        | Error::GetViewCache { .. }
        | Error::TableMetadataManager {
            source: MetaError::GetCache { .. } | MetaError::GetKvCache { .. },
            ..
        } => DataFusionError::External(Box::new(BoxedError::new(error))),
        _ => error.into(),
    }
}

/// Adapts incremental system-table output, including one schema-bearing batch for an empty scan.
pub(crate) fn record_batch_stream(
    schema: &SchemaRef,
    batches: impl futures::Stream<Item = Result<common_recordbatch::RecordBatch>> + Send + 'static,
) -> common_recordbatch::DfSendableRecordBatchStream {
    use futures::TryStreamExt;

    let schema = schema.clone();
    let arrow_schema = schema.arrow_schema().clone();
    let stream = async_stream::try_stream!({
        let mut batches = std::pin::pin!(batches);
        let mut emitted = false;
        while let Some(batch) = batches.try_next().await.map_err(map_stream_error)? {
            if batch.num_rows() > 0 {
                emitted = true;
                yield batch.into_df_record_batch();
            }
        }
        if !emitted {
            yield common_recordbatch::RecordBatch::new_empty(schema).into_df_record_batch();
        }
    });
    Box::pin(datafusion::physical_plan::stream::RecordBatchStreamAdapter::new(arrow_schema, stream))
}

/// Projects an inspection table schema according to the scan request.
pub(crate) fn projected_schema(schema: &SchemaRef, request: &ScanRequest) -> Result<SchemaRef> {
    if let Some(p) = request.projection.as_deref() {
        Ok(Arc::new(schema.try_project(p).context(ProjectSchemaSnafu)?))
    } else {
        Ok(schema.clone())
    }
}

/// Opens a projected datanode inspection stream on first poll.
pub(crate) fn inspect_stream(
    catalog_manager: &Weak<dyn CatalogManager>,
    kind: DatanodeInspectKind,
    schema: &SchemaRef,
    request: ScanRequest,
) -> Result<SendableRecordBatchStream> {
    let projected = projected_schema(schema, &request)?;
    let extension = information_extension(catalog_manager)?;
    let request = inspect_request(kind, schema, request)?;
    let future = async move {
        extension
            .inspect_datanode(request)
            .await
            .map_err(BoxedError::new)
            .context(common_recordbatch::error::ExternalSnafu)
    };
    Ok(Box::pin(AsyncRecordBatchStreamAdapter::new(
        projected,
        Box::pin(future),
    )))
}

/// Builds a datanode inspection plan with the requested output schema.
pub(crate) fn inspect_plan(
    catalog_manager: &Weak<dyn CatalogManager>,
    kind: DatanodeInspectKind,
    schema: &SchemaRef,
    request: ScanRequest,
) -> Result<Option<Arc<dyn ExecutionPlan>>> {
    let projected_schema = projected_schema(schema, &request)?;
    let info_ext = information_extension(catalog_manager)?;
    let req = inspect_request(kind, schema, request)?;

    info_ext.inspect_datanode_plan(req, projected_schema)
}

/// System table predicates are inexact: the frontend keeps a residual filter. Dropping
/// a filter the remote side cannot evaluate or encode preserves correctness only if no
/// remote limit truncates the residual result.
pub(crate) fn inspect_request(
    kind: DatanodeInspectKind,
    schema: &SchemaRef,
    mut scan: ScanRequest,
) -> Result<DatanodeInspectRequest> {
    let schema =
        DFSchema::try_from(schema.arrow_schema().clone()).context(crate::error::DatafusionSnafu)?;
    let filter_count = scan.filters.len();
    scan.filters.retain(|filter| {
        let mut supported = true;
        let visited = filter.apply(|expr| {
            if !is_substrait_encodable_expr(expr)
                || !expr
                    .get_type(&schema)
                    .is_ok_and(|data_type| is_lossless_substrait_type(&data_type))
            {
                supported = false;
                return Ok(TreeNodeRecursion::Stop);
            }
            Ok(TreeNodeRecursion::Continue)
        });
        visited.is_ok() && supported
    });
    if scan.filters.len() != filter_count {
        scan.limit = None;
    }
    Ok(DatanodeInspectRequest { kind, scan })
}

/// Try to get the entity-graph provider from a `[CatalogManager]` weak reference.
/// Returns `None` when the manager is not the kv-backed one or the provider has
/// not been injected yet (the computed graph tables then stream empty).
pub fn entity_graph_provider(
    catalog_manager: &Weak<dyn CatalogManager>,
) -> Result<Option<EntityGraphProviderRef>> {
    let catalog_manager = catalog_manager
        .upgrade()
        .context(UpgradeWeakCatalogManagerRefSnafu)?;

    Ok(catalog_manager
        .as_any()
        .downcast_ref::<KvBackendCatalogManager>()
        .and_then(|manager| manager.entity_graph_provider()))
}

/// Returns the `query.*` option resolver, or `None` before the frontend injects
/// it; `information_schema.session_variables` then omits those options.
pub fn query_option_value_provider(
    catalog_manager: &Weak<dyn CatalogManager>,
) -> Option<QueryOptionValueProviderRef> {
    catalog_manager
        .upgrade()?
        .as_any()
        .downcast_ref::<KvBackendCatalogManager>()?
        .query_option_value_provider()
}

/// Try to get the `[InformationExtension]` from `[CatalogManager]` weak reference.
pub fn information_extension(
    catalog_manager: &Weak<dyn CatalogManager>,
) -> Result<InformationExtensionRef> {
    let catalog_manager = catalog_manager
        .upgrade()
        .context(UpgradeWeakCatalogManagerRefSnafu)?;

    let information_extension = catalog_manager
        .as_any()
        .downcast_ref::<KvBackendCatalogManager>()
        .map(|manager| manager.information_extension())
        .context(GetInformationExtensionSnafu)?;

    Ok(information_extension)
}

/// Try to get the `[TableMetadataManagerRef]` from `[CatalogManager]` weak reference.
#[cfg(feature = "enterprise")]
pub fn table_meta_manager(
    catalog_manager: &Weak<dyn CatalogManager>,
) -> Result<Option<TableMetadataManagerRef>> {
    let catalog_manager = catalog_manager
        .upgrade()
        .context(UpgradeWeakCatalogManagerRefSnafu)?;

    Ok(catalog_manager
        .as_any()
        .downcast_ref::<KvBackendCatalogManager>()
        .map(|manager| manager.table_metadata_manager_ref().clone()))
}

#[cfg(test)]
mod tests {
    use common_error::ext::{BoxedError, ErrorExt, RetryHint};
    use common_error::mock::MockError;
    use common_error::status_code::StatusCode;
    use common_recordbatch::adapter::RecordBatchStreamAdapter;
    use datatypes::schema::Schema;
    use futures::StreamExt;
    use snafu::IntoError;

    use super::*;
    use crate::error::{
        GetTableCacheSnafu, GetViewCacheSnafu, ListFlowsSnafu, ListSchemasSnafu, ListTablesSnafu,
        PartitionManagerNotFoundSnafu, TableMetadataManagerSnafu,
    };

    #[tokio::test]
    async fn test_catalog_stream_error() {
        let source = || {
            BoxedError::new(
                MockError::new(StatusCode::StorageUnavailable)
                    .with_retry_hint(RetryHint::Retryable),
            )
        };
        let metadata = || common_meta::error::ExternalSnafu.into_error(source());
        for error in [
            GetTableCacheSnafu.into_error(metadata()),
            GetViewCacheSnafu.into_error(metadata()),
            TableMetadataManagerSnafu.into_error(common_meta::error::Error::GetKvCache {
                error: metadata().into(),
            }),
            ListFlowsSnafu { catalog: "c" }.into_error(source()),
            ListSchemasSnafu { catalog: "c" }.into_error(source()),
            ListTablesSnafu {
                catalog: "c",
                schema: "s",
            }
            .into_error(source()),
        ] {
            let error = poll_stream_error(error).await;
            assert_eq!(error.status_code(), StatusCode::StorageUnavailable);
            assert_eq!(error.retry_hint(), RetryHint::Retryable);
        }
    }

    #[tokio::test]
    async fn test_catalog_stream_error_fallback() {
        let source = common_meta::error::NoLeaderSnafu { table_id: 42_u32 }.build();
        let error = poll_stream_error(TableMetadataManagerSnafu.into_error(source)).await;
        assert_eq!(error.status_code(), StatusCode::EngineExecuteQuery);
        assert_eq!(error.retry_hint(), RetryHint::NonRetryable);

        for error in [
            UpgradeWeakCatalogManagerRefSnafu.build(),
            PartitionManagerNotFoundSnafu.build(),
        ] {
            let message = error.to_string();
            let error = poll_stream_error(error).await;
            assert_eq!(error.status_code(), StatusCode::EngineExecuteQuery);
            assert_eq!(error.retry_hint(), RetryHint::NonRetryable);
            assert_eq!(error.output_msg(), message);
        }
    }

    async fn poll_stream_error(error: Error) -> common_recordbatch::error::Error {
        let schema = Arc::new(Schema::new(vec![]));
        let stream = record_batch_stream(&schema, futures::stream::iter([Err(error)]));
        let mut stream = RecordBatchStreamAdapter::try_new(stream).unwrap();
        stream.next().await.unwrap().unwrap_err()
    }
}
