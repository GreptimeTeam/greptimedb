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

use std::sync::Arc;

use common_error::ext::BoxedError;
use common_recordbatch::SendableRecordBatchStream;
use common_recordbatch::adapter::AsyncRecordBatchStreamAdapter;
use common_recordbatch::error::ExternalSnafu;
use datafusion::datasource::TableProvider;
use datatypes::schema::Schema;
use session::context::QueryContextRef;
use snafu::{OptionExt, ResultExt};
use table::TableRef;
use table::metadata::FilterPushDownType;
use table::table::adapter::DfTableProviderAdapter;

use crate::error::{ProjectSchemaSnafu, QueryAccessDeniedSnafu};
use crate::system_schema::visibility::{
    MetadataResource, MetadataVisibilityProviderRef, ResourceTable, RowVisibility, bind_caller_scan,
};

/// Reads a protected physical table through the frontend's region routing.
#[async_trait::async_trait]
pub trait StoredTableReader: Send + Sync {
    async fn read_storage(
        &self,
        storage: TableRef,
        ctx: QueryContextRef,
    ) -> Result<SendableRecordBatchStream, BoxedError>;
}

/// Narrows a physical table that stores catalog-scoped resources to the objects
/// the caller may read, keyed by the resource's name column.
pub(crate) fn restrict_stored_table(
    storage: TableRef,
    kind: MetadataResource,
    policy: MetadataVisibilityProviderRef,
    reader: Option<Arc<dyn StoredTableReader>>,
) -> TableRef {
    let info = storage.table_info();
    let resource = ResourceTable {
        kind,
        catalog: info.catalog_name.clone(),
        schema: info.schema_name.clone(),
    };
    let storage_schema = DfTableProviderAdapter::new(storage.clone()).schema();
    bind_caller_scan(
        storage.clone(),
        None,
        FilterPushDownType::Unsupported,
        move |ctx, request| {
            let denied = || QueryAccessDeniedSnafu {
                catalog: &resource.catalog,
                schema: &resource.schema,
            };
            let reader = reader.clone().with_context(denied)?;
            let ctx = ctx.with_context(denied)?;
            let visibility = RowVisibility::restricted(
                policy.clone(),
                Some(&ctx),
                &resource.catalog,
                &resource.schema,
            )?;
            let schema = Schema::try_from(storage_schema.clone()).context(ProjectSchemaSnafu)?;
            let schema = match &request.projection {
                Some(columns) => schema.try_project(columns).context(ProjectSchemaSnafu)?,
                None => schema,
            };
            let resource = resource.clone();
            let storage = storage.clone();
            let scan = async move {
                // The storage scan must retain resource names and must not execute the
                // user's predicates, projection, aggregates, or limits on the unfiltered rows.
                let rows = reader
                    .read_storage(storage, ctx)
                    .await
                    .context(ExternalSnafu)?;
                resource
                    .filter(rows, request.projection, visibility)
                    .map_err(BoxedError::new)
                    .context(ExternalSnafu)
            };
            Ok(Box::pin(AsyncRecordBatchStreamAdapter::new(
                Arc::new(schema),
                Box::pin(scan),
            )))
        },
    )
}

#[cfg(test)]
mod tests {
    use common_catalog::consts::{DEFAULT_CATALOG_NAME, DEFAULT_PRIVATE_SCHEMA_NAME};
    use common_recordbatch::RecordBatch;
    use datafusion::prelude::{SessionConfig, SessionContext};
    use datatypes::prelude::{ConcreteDataType, VectorRef};
    use datatypes::schema::{ColumnSchema, Schema};
    use datatypes::vectors::StringVector;
    use table::table::adapter::DfTableProviderAdapter;
    use table::test_util::MemTable;

    use super::*;
    use crate::system_schema::visibility::{MetadataObject, MetadataVisibilityProvider};

    struct NamedVisibility;

    impl MetadataVisibilityProvider for NamedVisibility {
        fn is_visible(
            &self,
            _ctx: &session::context::QueryContext,
            object: MetadataObject<'_>,
        ) -> std::result::Result<bool, BoxedError> {
            Ok(matches!(
                object,
                MetadataObject::Resource { name: "p1", .. }
            ))
        }
    }

    /// Stands in for the frontend reader: reads the storage table itself.
    struct DirectReader;

    #[async_trait::async_trait]
    impl StoredTableReader for DirectReader {
        async fn read_storage(
            &self,
            storage: TableRef,
            _ctx: QueryContextRef,
        ) -> std::result::Result<SendableRecordBatchStream, BoxedError> {
            storage
                .scan_to_stream(Default::default())
                .await
                .map_err(BoxedError::new)
        }
    }

    fn pipeline_storage() -> TableRef {
        let schema = Arc::new(Schema::new(vec![
            ColumnSchema::new("name", ConcreteDataType::string_datatype(), false),
            ColumnSchema::new("pipeline", ConcreteDataType::string_datatype(), false),
        ]));
        let names: VectorRef = Arc::new(StringVector::from_slice(&["p1", "p2"]));
        let contents: VectorRef = Arc::new(StringVector::from_slice(&["a", "z"]));
        let rows = RecordBatch::new(schema, vec![names, contents]).unwrap();
        MemTable::new_with_catalog(
            "pipelines",
            rows,
            1024,
            DEFAULT_CATALOG_NAME.to_string(),
            DEFAULT_PRIVATE_SCHEMA_NAME.to_string(),
        )
    }

    fn session_with_caller() -> SessionContext {
        let mut config = SessionConfig::new();
        config.set_extension(Arc::new(session::context::QueryContext::with(
            DEFAULT_CATALOG_NAME,
            DEFAULT_PRIVATE_SCHEMA_NAME,
        )));
        SessionContext::new_with_config(config)
    }

    #[tokio::test]
    async fn test_stored_resource_rows_are_filtered_before_projection_and_limit() {
        let facade = restrict_stored_table(
            pipeline_storage(),
            MetadataResource::Pipeline,
            Arc::new(NamedVisibility),
            Some(Arc::new(DirectReader)),
        );
        assert!(facade.requires_frontend_scan());

        let table = Arc::new(DfTableProviderAdapter::new(facade));
        let ctx = session_with_caller();
        let batches = ctx
            .read_table(table.clone())
            .unwrap()
            .collect()
            .await
            .unwrap();
        assert_eq!(batches.iter().map(|b| b.num_rows()).sum::<usize>(), 1);

        // `p2` sorts first; a limit taken before the filter would return it.
        let frame = ctx
            .read_table(table.clone())
            .unwrap()
            .select_columns(&["pipeline"])
            .unwrap()
            .sort(vec![
                datafusion::logical_expr::col("pipeline").sort(false, true),
            ])
            .unwrap()
            .limit(0, Some(1))
            .unwrap();
        let batches = frame.collect().await.unwrap();
        let values = batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<datafusion::arrow::array::StringArray>()
            .unwrap();
        assert_eq!(values.value(0), "a");
    }

    #[tokio::test]
    async fn test_stored_resource_scan_without_a_caller_fails() {
        let facade = restrict_stored_table(
            pipeline_storage(),
            MetadataResource::Pipeline,
            Arc::new(NamedVisibility),
            Some(Arc::new(DirectReader)),
        );
        let error = SessionContext::new()
            .read_table(Arc::new(DfTableProviderAdapter::new(facade)))
            .unwrap()
            .collect()
            .await
            .unwrap_err();
        assert!(error.to_string().contains("greptime_private"), "{error}");
    }
}
