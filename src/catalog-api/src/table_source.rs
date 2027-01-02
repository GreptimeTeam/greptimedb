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

pub mod dummy_catalog;

use std::collections::HashMap;
use std::sync::Arc;

use common_catalog::consts::{METRIC_ENGINE, MITO_ENGINE, MITO2_ENGINE};
use common_catalog::format_full_table_name;
use common_query::logical_plan::{SubstraitPlanDecoderRef, rename_logical_plan_columns};
use datafusion::common::{ResolvedTableReference, TableReference};
use datafusion::datasource::view::ViewTable;
use datafusion::datasource::{TableProvider, provider_as_source};
use datafusion::logical_expr::TableSource;
use futures_util::TryStreamExt;
use itertools::Itertools;
use session::context::QueryContextRef;
use snafu::{OptionExt, ResultExt, ensure};
use table::TableRef;
use table::metadata::TableType;
use table::table::adapter::DfTableProviderAdapter;

use crate::CatalogManagerRef;
use crate::error::{
    DecodePlanSnafu, GetViewCacheSnafu, ProjectViewColumnsSnafu, QueryAccessDeniedSnafu, Result,
    TableNotExistSnafu, ViewInfoNotFoundSnafu, ViewPlanColumnsChangedSnafu,
};
use crate::table_source::dummy_catalog::DummyCatalogList;

/// Resolves tables and views for DataFusion in a single query context.
pub struct DfTableSourceProvider {
    catalog_manager: CatalogManagerRef,
    resolved_tables: HashMap<String, Arc<dyn TableSource>>,
    disallow_cross_catalog_query: bool,
    default_catalog: String,
    default_schema: String,
    query_ctx: QueryContextRef,
    plan_decoder: SubstraitPlanDecoderRef,
    #[allow(dead_code)] // unused: renaming keeps stored names, so the switch cannot change it
    enable_ident_normalization: bool,
}

impl DfTableSourceProvider {
    pub fn new(
        catalog_manager: CatalogManagerRef,
        disallow_cross_catalog_query: bool,
        query_ctx: QueryContextRef,
        plan_decoder: SubstraitPlanDecoderRef,
        enable_ident_normalization: bool,
    ) -> Self {
        Self {
            catalog_manager,
            disallow_cross_catalog_query,
            resolved_tables: HashMap::new(),
            default_catalog: query_ctx.current_catalog().to_owned(),
            default_schema: query_ctx.current_schema(),
            query_ctx,
            plan_decoder,
            enable_ident_normalization,
        }
    }

    /// Returns the query context.
    pub fn query_ctx(&self) -> &QueryContextRef {
        &self.query_ctx
    }

    /// The tables of `schema` a selector naming no metric reads: the metric engine's logical
    /// tables and the ordinary tables [`is_tql_discoverable`] admits. A selector that names no
    /// metric is answered by enumerating these.
    pub async fn discoverable_tables(&self, schema: &str) -> Result<Vec<TableRef>> {
        self.catalog_manager
            .tables(&self.default_catalog, schema, Some(&self.query_ctx))
            .try_filter(|table| std::future::ready(is_tql_discoverable(table)))
            .try_collect()
            .await
    }

    pub fn resolve_table_ref(&self, table_ref: TableReference) -> Result<ResolvedTableReference> {
        if self.disallow_cross_catalog_query {
            match &table_ref {
                TableReference::Bare { .. } | TableReference::Partial { .. } => {}
                TableReference::Full {
                    catalog, schema, ..
                } => {
                    ensure!(
                        catalog.as_ref() == self.default_catalog,
                        QueryAccessDeniedSnafu {
                            catalog: catalog.as_ref(),
                            schema: schema.as_ref(),
                        }
                    );
                }
            };
        }

        Ok(table_ref.resolve(&self.default_catalog, &self.default_schema))
    }

    pub async fn resolve_table(
        &mut self,
        table_ref: TableReference,
    ) -> Result<Arc<dyn TableSource>> {
        let table_ref = self.resolve_table_ref(table_ref)?;

        let resolved_name = table_ref.to_string();
        if let Some(table) = self.resolved_tables.get(&resolved_name) {
            return Ok(table.clone());
        }

        let catalog_name = table_ref.catalog.as_ref();
        let schema_name = table_ref.schema.as_ref();
        let table_name = table_ref.table.as_ref();

        let table = self
            .catalog_manager
            .table(catalog_name, schema_name, table_name, Some(&self.query_ctx))
            .await?
            .with_context(|| TableNotExistSnafu {
                table: format_full_table_name(catalog_name, schema_name, table_name),
            })?;

        // Expanding a view would discard a frontend-only scan on a protected catalog name.
        let provider: Arc<dyn TableProvider> =
            if table.table_type() == TableType::View && !table.requires_frontend_scan() {
                self.create_view_provider(&table).await?
            } else {
                Arc::new(DfTableProviderAdapter::new(table))
            };

        let source = provider_as_source(provider);

        let _ = self.resolved_tables.insert(resolved_name, source.clone());
        Ok(source)
    }

    async fn create_view_provider(&self, table: &TableRef) -> Result<Arc<dyn TableProvider>> {
        let view_info = self
            .catalog_manager
            .view_info_cache()?
            .get(table.table_info().ident.table_id)
            .await
            .context(GetViewCacheSnafu)?
            .context(ViewInfoNotFoundSnafu {
                name: &table.table_info().name,
            })?;

        let catalog_list = Arc::new(DummyCatalogList::new_with_query_ctx(
            self.catalog_manager.clone(),
            self.query_ctx.clone(),
        ));
        let logical_plan = self
            .plan_decoder
            .decode(view_info.view_info.clone().into(), catalog_list, false)
            .await
            .context(DecodePlanSnafu {
                name: &table.table_info().name,
            })?;

        let columns: Vec<_> = view_info.columns.iter().map(|c| c.as_str()).collect();

        let original_plan_columns: Vec<_> =
            view_info.plan_columns.iter().map(|c| c.as_str()).collect();

        let plan_columns: Vec<_> = logical_plan
            .schema()
            .columns()
            .into_iter()
            .map(|c| c.name)
            .collect();

        // Only check columns number, because substrait doesn't include aliases currently.
        // See https://github.com/apache/datafusion/issues/10815#issuecomment-2158666881
        // and https://github.com/apache/datafusion/issues/6489
        // TODO(dennis): check column names
        ensure!(
            original_plan_columns.len() == plan_columns.len(),
            ViewPlanColumnsChangedSnafu {
                origin_names: original_plan_columns.iter().join(","),
                actual_names: plan_columns.iter().join(","),
            }
        );

        // We have to do `columns` projection here, because
        // substrait doesn't include aliases neither for tables nor for columns:
        // https://github.com/apache/datafusion/issues/10815#issuecomment-2158666881
        let logical_plan = if !columns.is_empty() {
            rename_logical_plan_columns(
                logical_plan,
                plan_columns
                    .iter()
                    .map(|c| c.as_str())
                    .zip(columns)
                    .collect(),
            )
            .context(ProjectViewColumnsSnafu)?
        } else {
            logical_plan
        };

        Ok(Arc::new(ViewTable::new(
            logical_plan,
            Some(view_info.definition.clone()),
        )))
    }
}

/// Whether a selector that names no metric may discover `table`.
///
/// Discovery reads every table it enumerates, so a table the native route would decline to scan,
/// or refuse, has to be left out here: a decline drops the whole statement back to a route that
/// rejects a name matcher.
pub fn is_tql_discoverable(table: &TableRef) -> bool {
    let info = table.table_info();
    let meta = &info.meta;
    if info.is_physical_table() {
        return false;
    }
    if meta.engine == METRIC_ENGINE {
        return true;
    }
    if !matches!(meta.engine.as_str(), MITO_ENGINE | MITO2_ENGINE) {
        return false;
    }
    // Match the tag and field restrictions in `try_to_named_series_scan`. A refused
    // source would fail the entire selector, including its other matching tables.
    let reserved = |name: &str| {
        name == "__name__"
            || store_api::metric_engine_consts::is_metric_engine_internal_column(name)
            || store_api::storage::consts::is_internal_column(name)
    };
    if meta.row_key_column_names().any(|name| reserved(name)) {
        return false;
    }
    // A table with no numeric field has no readable source. A mixed table stays a candidate:
    // `discover_metric_tables` checks the field types a selector actually selects, after its
    // `__field__` filter.
    let mut has_numeric_field = false;
    for name in meta.field_column_names() {
        if reserved(name) {
            return false;
        }
        if meta
            .schema
            .column_schema_by_name(name)
            .is_some_and(|column| column.data_type.is_numeric())
        {
            has_numeric_field = true;
        }
    }
    has_numeric_field
}
