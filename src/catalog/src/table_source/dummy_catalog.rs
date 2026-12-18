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

//! Catalog adapters for resolving table dependencies when decoding logical plans.

use std::fmt;
use std::sync::Arc;

use async_trait::async_trait;
use common_catalog::consts::system_schema_name;
use common_catalog::format_full_table_name;
use datafusion::catalog::{CatalogProvider, CatalogProviderList, SchemaProvider};
use datafusion::datasource::TableProvider;
use session::context::QueryContextRef;
use snafu::{OptionExt, ensure};
use table::table::adapter::DfTableProviderAdapter;

use crate::CatalogManagerRef;
use crate::error::{QueryAccessDeniedSnafu, TableNotExistSnafu};
use crate::system_schema::visibility::{MetadataObject, RowVisibility};

/// Delegates table lookups to the catalog manager with an optional caller context.
#[derive(Clone)]
pub struct DummyCatalogList {
    catalog_manager: CatalogManagerRef,
    query_ctx: Option<QueryContextRef>,
}

impl DummyCatalogList {
    /// Creates a new catalog list with the given catalog manager (no query context).
    pub fn new(catalog_manager: CatalogManagerRef) -> Self {
        Self {
            catalog_manager,
            query_ctx: None,
        }
    }

    /// Creates a new catalog list with the given catalog manager and query context.
    pub fn new_with_query_ctx(
        catalog_manager: CatalogManagerRef,
        query_ctx: QueryContextRef,
    ) -> Self {
        Self {
            catalog_manager,
            query_ctx: Some(query_ctx),
        }
    }
}

impl fmt::Debug for DummyCatalogList {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("DummyCatalogList").finish()
    }
}

impl CatalogProviderList for DummyCatalogList {
    fn register_catalog(
        &self,
        _name: String,
        _catalog: Arc<dyn CatalogProvider>,
    ) -> Option<Arc<dyn CatalogProvider>> {
        None
    }

    fn catalog_names(&self) -> Vec<String> {
        vec![]
    }

    fn catalog(&self, catalog_name: &str) -> Option<Arc<dyn CatalogProvider>> {
        Some(Arc::new(DummyCatalogProvider {
            catalog_name: catalog_name.to_string(),
            catalog_manager: self.catalog_manager.clone(),
            query_ctx: self.query_ctx.clone(),
        }))
    }
}

/// A dummy catalog provider for [DummyCatalogList].
#[derive(Clone)]
struct DummyCatalogProvider {
    catalog_name: String,
    catalog_manager: CatalogManagerRef,
    query_ctx: Option<QueryContextRef>,
}

impl CatalogProvider for DummyCatalogProvider {
    fn schema_names(&self) -> Vec<String> {
        vec![]
    }

    fn schema(&self, schema_name: &str) -> Option<Arc<dyn SchemaProvider>> {
        Some(Arc::new(DummySchemaProvider {
            catalog_name: self.catalog_name.clone(),
            schema_name: schema_name.to_string(),
            catalog_manager: self.catalog_manager.clone(),
            query_ctx: self.query_ctx.clone(),
        }))
    }
}

impl fmt::Debug for DummyCatalogProvider {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("DummyCatalogProvider")
            .field("catalog_name", &self.catalog_name)
            .finish()
    }
}

/// A dummy schema provider for [DummyCatalogList].
#[derive(Clone)]
struct DummySchemaProvider {
    catalog_name: String,
    schema_name: String,
    catalog_manager: CatalogManagerRef,
    query_ctx: Option<QueryContextRef>,
}

#[async_trait]
impl SchemaProvider for DummySchemaProvider {
    fn table_names(&self) -> Vec<String> {
        vec![]
    }

    async fn table(&self, name: &str) -> datafusion::error::Result<Option<Arc<dyn TableProvider>>> {
        let catalog = self.catalog_name.as_str();
        let schema = self.schema_name.as_str();
        let table = self
            .catalog_manager
            .table(catalog, schema, name, self.query_ctx.as_deref())
            .await?
            .with_context(|| TableNotExistSnafu {
                table: format_full_table_name(catalog, schema, name),
            })?;

        // A view grant alone does not authorize its underlying unfiltered system relations.
        if system_schema_name(schema).is_some() && !table.requires_frontend_scan() {
            let visibility = RowVisibility::for_scan(
                self.catalog_manager.as_ref(),
                self.query_ctx.as_ref(),
                catalog,
                schema,
            )?;
            let info = table.table_info();
            ensure!(
                visibility.is_visible(MetadataObject::table(catalog, schema, &info))?,
                QueryAccessDeniedSnafu { catalog, schema }
            );
        }

        let table_provider: Arc<dyn TableProvider> = Arc::new(DfTableProviderAdapter::new(table));

        Ok(Some(table_provider))
    }

    fn table_exist(&self, _name: &str) -> bool {
        true
    }
}

impl fmt::Debug for DummySchemaProvider {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("DummySchemaProvider")
            .field("catalog_name", &self.catalog_name)
            .field("schema_name", &self.schema_name)
            .finish()
    }
}
