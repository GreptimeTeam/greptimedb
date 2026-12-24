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

use std::fmt;
use std::sync::{Arc, Weak};

use arrow::array::BooleanArray;
use arrow::compute::filter_record_batch;
use arrow::datatypes::SchemaRef;
use common_catalog::consts::DASHBOARD_NAME_COLUMN;
use common_error::ext::BoxedError;
use common_recordbatch::error::{ExternalSnafu, NewDfRecordBatchSnafu};
use common_recordbatch::{RecordBatch, RecordBatchStreamWrapper, SendableRecordBatchStream};
use datafusion::datasource::TableProvider;
use datafusion::error::DataFusionError;
use datafusion::execution::TaskContext;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::streaming::{PartitionStream, StreamingTableExec};
use datafusion::physical_plan::{ExecutionPlan, SendableRecordBatchStream as DfStream};
use datatypes::arrow_array::string_array_value_at_index;
use futures::{StreamExt, stream};
use session::context::{QueryContext, QueryContextRef};
use snafu::{OptionExt, ResultExt};
use store_api::data_source::DataSource;
use store_api::storage::ScanRequest;
use table::metadata::{FilterPushDownType, TableInfo};
use table::table::adapter::DfTableProviderAdapter;
use table::{Table, TableRef};

use crate::CatalogManager;
use crate::error::{
    DatafusionSnafu, InternalSnafu, ProjectSchemaSnafu, QueryAccessDeniedSnafu, Result,
    UpgradeWeakCatalogManagerRefSnafu,
};
use crate::kvbackend::KvBackendCatalogManager;

/// The object described by a metadata row. Its names come from the catalog, not from a query predicate.
pub enum MetadataObject<'a> {
    Table {
        catalog: &'a str,
        schema: &'a str,
        table: &'a str,
        is_physical_metric_table: bool,
        /// The object lives in a system schema (`information_schema`,
        /// `greptime_private`, `pg_catalog`). Access to such an object is decided
        /// by the system-table policy rather than by ordinary table ACLs, so a
        /// user granted only `Table(public, *, [select])` still sees the
        /// `information_schema.triggers` row when that table is readable.
        is_system_object: bool,
    },
    Schema {
        catalog: &'a str,
        schema: &'a str,
    },
    Resource {
        catalog: &'a str,
        kind: MetadataResource,
        name: &'a str,
    },
}

impl<'a> MetadataObject<'a> {
    pub(crate) fn table(catalog: &'a str, schema: &'a str, info: &'a TableInfo) -> Self {
        Self::Table {
            catalog,
            schema,
            table: &info.name,
            is_physical_metric_table: info.is_physical_table(),
            is_system_object: common_catalog::consts::system_schema_name(schema).is_some(),
        }
    }
}

#[derive(Clone, Copy)]
pub enum MetadataResource {
    Dashboard,
    Pipeline,
    Flow,
    Trigger,
}

impl MetadataResource {
    fn name_column(self) -> &'static str {
        match self {
            Self::Dashboard | Self::Pipeline => DASHBOARD_NAME_COLUMN,
            Self::Flow => "flow_name",
            Self::Trigger => "trigger_name",
        }
    }
}

/// Evaluates visibility using the requesting identity's permissions. Returning an error stops the scan.
pub trait MetadataVisibilityProvider: Send + Sync {
    fn is_visible(
        &self,
        ctx: &QueryContext,
        object: MetadataObject<'_>,
    ) -> std::result::Result<bool, BoxedError>;
}

pub type MetadataVisibilityProviderRef = Arc<dyn MetadataVisibilityProvider>;

pub(crate) struct RowVisibility(Option<(MetadataVisibilityProviderRef, QueryContextRef)>);

impl RowVisibility {
    pub(crate) fn for_scan(
        catalog_manager: &dyn CatalogManager,
        query_ctx: Option<&QueryContextRef>,
        catalog: &str,
        schema: &str,
    ) -> Result<Self> {
        let policy = catalog_manager
            .as_any()
            .downcast_ref::<KvBackendCatalogManager>()
            .and_then(KvBackendCatalogManager::metadata_visibility_provider);
        match policy {
            Some(policy) => Self::restricted(policy, query_ctx, catalog, schema),
            None => Ok(Self(None)),
        }
    }

    /// A scan with a policy must have an execution identity.
    pub(crate) fn restricted(
        policy: MetadataVisibilityProviderRef,
        query_ctx: Option<&QueryContextRef>,
        catalog: &str,
        schema: &str,
    ) -> Result<Self> {
        let query_ctx = query_ctx.with_context(|| QueryAccessDeniedSnafu { catalog, schema })?;
        Ok(Self(Some((policy, Arc::new(query_ctx.fork())))))
    }

    pub(crate) fn caller_context(&self) -> Option<&QueryContextRef> {
        self.0.as_ref().map(|(_, ctx)| ctx)
    }

    pub(crate) fn is_visible(&self, object: MetadataObject<'_>) -> Result<bool> {
        match &self.0 {
            Some((policy, ctx)) => policy.is_visible(ctx, object).context(InternalSnafu),
            None => Ok(true),
        }
    }
}

#[derive(Clone)]
pub(crate) struct ResourceTable {
    pub(crate) kind: MetadataResource,
    pub(crate) catalog: String,
    pub(crate) schema: String,
}

impl ResourceTable {
    pub(crate) fn filter(
        self,
        inner: SendableRecordBatchStream,
        projection: Option<Vec<usize>>,
        visibility: RowVisibility,
    ) -> Result<SendableRecordBatchStream> {
        let schema = inner.schema();
        let column = self.kind.name_column();
        let name_index = schema
            .column_index_by_name(column)
            .ok_or_else(|| DataFusionError::Internal(format!("No resource name column {column}")))
            .context(DatafusionSnafu)?;
        let filtered = inner.map(move |batch| self.filter_batch(batch?, name_index, &visibility));
        let rows = Box::pin(RecordBatchStreamWrapper::new(schema, Box::pin(filtered)));
        project_listing(rows, projection)
    }

    fn filter_batch(
        &self,
        batch: RecordBatch,
        name_index: usize,
        visibility: &RowVisibility,
    ) -> common_recordbatch::error::Result<RecordBatch> {
        let names = batch.column(name_index);
        let mask: Result<Vec<_>> = (0..batch.num_rows())
            .map(|row| match string_array_value_at_index(names, row) {
                Some(name) => visibility.is_visible(MetadataObject::Resource {
                    catalog: &self.catalog,
                    kind: self.kind,
                    name,
                }),
                None => Ok(false),
            })
            .collect();
        let mask = BooleanArray::from(mask.map_err(BoxedError::new).context(ExternalSnafu)?);
        let filtered =
            filter_record_batch(batch.df_record_batch(), &mask).context(NewDfRecordBatchSnafu)?;
        Ok(RecordBatch::from_df_record_batch(batch.schema, filtered))
    }
}

/// Projects a full row after checking its visibility, even for a full-width reordered projection.
pub(crate) fn project_listing(
    rows: SendableRecordBatchStream,
    projection: Option<Vec<usize>>,
) -> Result<SendableRecordBatchStream> {
    let Some(columns) = projection else {
        return Ok(rows);
    };
    let schema = Arc::new(
        rows.schema()
            .try_project(&columns)
            .context(ProjectSchemaSnafu)?,
    );
    let projected = rows.map(move |batch| batch?.try_project(&columns));
    Ok(Box::pin(RecordBatchStreamWrapper::new(
        schema,
        Box::pin(projected),
    )))
}

/// Guards the local system tables listing flows and triggers, including extension tables.
pub(crate) fn restrict_resource_table(
    table: TableRef,
    kind: MetadataResource,
    catalog_manager: Weak<dyn CatalogManager>,
    direct_query_ctx: Option<QueryContextRef>,
) -> TableRef {
    let info = table.table_info();
    let resource = ResourceTable {
        kind,
        catalog: info.catalog_name.clone(),
        schema: info.schema_name.clone(),
    };
    let inner = table.data_source();
    bind_caller_scan(
        table,
        direct_query_ctx,
        FilterPushDownType::Unsupported,
        move |ctx, request| {
            let manager = catalog_manager
                .upgrade()
                .context(UpgradeWeakCatalogManagerRefSnafu)?;
            let visibility = RowVisibility::for_scan(
                manager.as_ref(),
                ctx.as_ref(),
                &resource.catalog,
                &resource.schema,
            )?;
            // Read the name even if the query projects it away, and authorize before limit or aggregation.
            let rows = inner
                .get_stream(ScanRequest::default())
                .context(InternalSnafu)?;
            if visibility.0.is_none() {
                return project_listing(rows, request.projection);
            }
            resource
                .clone()
                .filter(rows, request.projection, visibility)
        },
    )
}

type CallerScan =
    dyn Fn(Option<QueryContextRef>, ScanRequest) -> Result<SendableRecordBatchStream> + Send + Sync;

/// Retains the table's schema and identity but keeps the visibility check on the frontend.
pub(crate) fn bind_caller_scan(
    table: TableRef,
    direct_query_ctx: Option<QueryContextRef>,
    pushdown: FilterPushDownType,
    scan: impl Fn(Option<QueryContextRef>, ScanRequest) -> Result<SendableRecordBatchStream>
    + Send
    + Sync
    + 'static,
) -> TableRef {
    let source = CallerDataSource {
        schema: DfTableProviderAdapter::new(table.clone()).schema(),
        scan: Arc::new(scan),
        direct_query_ctx,
    };
    Arc::new(Table::new(table.table_info(), pushdown, Arc::new(source)))
}

struct CallerDataSource {
    schema: SchemaRef,
    scan: Arc<CallerScan>,
    direct_query_ctx: Option<QueryContextRef>,
}

impl DataSource for CallerDataSource {
    fn get_stream(
        &self,
        request: ScanRequest,
    ) -> std::result::Result<SendableRecordBatchStream, BoxedError> {
        (self.scan)(self.direct_query_ctx.clone(), request).map_err(BoxedError::new)
    }

    fn requires_frontend_scan(&self) -> bool {
        true
    }

    fn get_physical_plan(
        &self,
        mut request: ScanRequest,
    ) -> std::result::Result<Option<Arc<dyn ExecutionPlan>>, BoxedError> {
        let schema = match &request.projection {
            Some(columns) => Arc::new(
                self.schema
                    .project(columns)
                    .map_err(DataFusionError::from)
                    .context(DatafusionSnafu)
                    .map_err(BoxedError::new)?,
            ),
            None => self.schema.clone(),
        };
        let fetch = request.limit.take().filter(|_| request.filters.is_empty());
        let partition = CallerPartition {
            schema: schema.clone(),
            request,
            scan: self.scan.clone(),
        };
        let plan = StreamingTableExec::try_new(
            schema,
            vec![Arc::new(partition)],
            None,
            None,
            false,
            fetch,
        )
        .context(DatafusionSnafu)
        .map_err(BoxedError::new)?;
        Ok(Some(Arc::new(plan)))
    }
}

struct CallerPartition {
    schema: SchemaRef,
    request: ScanRequest,
    scan: Arc<CallerScan>,
}

impl fmt::Debug for CallerPartition {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CallerPartition").finish_non_exhaustive()
    }
}

impl PartitionStream for CallerPartition {
    fn schema(&self) -> &SchemaRef {
        &self.schema
    }

    fn execute(&self, ctx: Arc<TaskContext>) -> DfStream {
        // Prepared plans and stored views can outlive the context used to resolve their tables.
        let ctx = ctx.session_config().get_extension::<QueryContext>();
        match (self.scan)(ctx, self.request.clone()) {
            Ok(rows) => {
                Box::pin(common_recordbatch::adapter::DfRecordBatchStreamAdapter::new(rows))
            }
            Err(error) => Box::pin(RecordBatchStreamAdapter::new(
                self.schema.clone(),
                stream::iter([Err(error.into())]),
            )),
        }
    }
}
