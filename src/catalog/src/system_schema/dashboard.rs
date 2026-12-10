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

/// Reads the physical dashboard table using the frontend's region routing.
#[async_trait::async_trait]
pub trait DashboardStorageReader: Send + Sync {
    async fn read_storage(
        &self,
        storage: TableRef,
        ctx: QueryContextRef,
    ) -> Result<SendableRecordBatchStream, BoxedError>;
}

pub(crate) fn restrict_dashboard_table(
    storage: TableRef,
    policy: MetadataVisibilityProviderRef,
    reader: Option<Arc<dyn DashboardStorageReader>>,
) -> TableRef {
    let info = storage.table_info();
    let resource = ResourceTable {
        kind: MetadataResource::Dashboard,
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
                // The storage scan must retain dashboard names and must not execute the user's
                // predicates, projection, aggregates, or limits on the unfiltered rows.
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
