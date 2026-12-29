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

//! Catalog interfaces used by query planning and execution.

pub mod error;
pub mod information_schema;
pub mod table_source;

use std::any::Any;
use std::sync::Arc;

use common_catalog::consts::system_schema_name;
use common_meta::cache::ViewInfoCacheRef;
use futures_util::stream::BoxStream;
use partition::manager::PartitionRuleManagerRef;
use session::context::{QueryContext, QueryContextRef};
use table::TableRef;
use table::metadata::{TableId, TableInfo, TableInfoRef};
use table::table_name::TableName;

use crate::error::Result;
use crate::information_schema::InformationExtensionRef;

/// Resolves catalog, schema and table metadata for queries.
///
/// Wrappers that delegate to another catalog manager must also forward
/// [`Self::partition_rule_manager`], [`Self::information_extension`],
/// [`Self::view_info_cache`] and [`Self::authorize_system_table`] to preserve
/// distributed join statistics, inspection pushdown and view resolution.
/// Forwarding [`Self::as_any`] alone does not expose these capabilities.
#[async_trait::async_trait]
pub trait CatalogManager: Send + Sync {
    fn as_any(&self) -> &dyn Any;

    /// Provides partition rules for distributed join planning when available.
    fn partition_rule_manager(&self) -> Option<PartitionRuleManagerRef> {
        None
    }

    /// Provides region statistics and datanode inspection for query planning.
    fn information_extension(&self) -> Option<InformationExtensionRef> {
        None
    }

    /// Returns the cache used to resolve stored view definitions.
    fn view_info_cache(&self) -> Result<ViewInfoCacheRef> {
        error::CastManagerSnafu.fail()
    }

    /// Authorizes reading an unfiltered system-schema table when a visibility policy is installed.
    fn authorize_system_table(
        &self,
        _catalog: &str,
        _schema: &str,
        _info: &TableInfo,
        _query_ctx: Option<&QueryContextRef>,
    ) -> Result<()> {
        Ok(())
    }

    async fn catalog_names(&self) -> Result<Vec<String>>;

    async fn schema_names(
        &self,
        catalog: &str,
        query_ctx: Option<&QueryContext>,
    ) -> Result<Vec<String>>;

    /// Lists table names within the given catalog and schema. Computed system
    /// overlays shadow same-named physical tables, as in [Self::table].
    async fn table_names(
        &self,
        catalog: &str,
        schema: &str,
        query_ctx: Option<&QueryContext>,
    ) -> Result<Vec<String>>;

    async fn catalog_exists(&self, catalog: &str) -> Result<bool>;

    async fn schema_exists(
        &self,
        catalog: &str,
        schema: &str,
        query_ctx: Option<&QueryContext>,
    ) -> Result<bool>;

    async fn table_exists(
        &self,
        catalog: &str,
        schema: &str,
        table: &str,
        query_ctx: Option<&QueryContext>,
    ) -> Result<bool>;

    /// Returns the table by catalog, schema and table name.
    async fn table(
        &self,
        catalog: &str,
        schema: &str,
        table_name: &str,
        query_ctx: Option<&QueryContext>,
    ) -> Result<Option<TableRef>>;

    /// Like [Self::table], preserving input order, duplicates and missing tables.
    async fn tables_by_names(
        &self,
        names: &[TableName],
        query_ctx: Option<&QueryContext>,
    ) -> Result<Vec<Option<TableRef>>> {
        futures_util::future::try_join_all(names.iter().map(|name| {
            self.table(
                &name.catalog_name,
                &name.schema_name,
                &name.table_name,
                query_ctx,
            )
        }))
        .await
    }

    /// Returns the table id of provided table ident.
    async fn table_id(
        &self,
        catalog: &str,
        schema: &str,
        table_name: &str,
        query_ctx: Option<&QueryContext>,
    ) -> Result<Option<TableId>> {
        Ok(self
            .table(catalog, schema, table_name, query_ctx)
            .await?
            .map(|t| t.table_info().ident.table_id))
    }

    /// Returns one ID per input name in order, preserving duplicates and returning
    /// `None` for missing names. Names are resolved in the supplied catalog and
    /// schema without a query context or an implicit PostgreSQL catalog lookup.
    async fn table_ids(&self, names: &[TableName]) -> Result<Vec<Option<TableId>>> {
        let mut result = Vec::with_capacity(names.len());
        for name in names {
            result.push(
                self.table_id(
                    &name.catalog_name,
                    &name.schema_name,
                    &name.table_name,
                    None,
                )
                .await?,
            );
        }
        Ok(result)
    }

    /// Returns one metadata entry per input ID in order, preserving duplicates
    /// and returning `None` for missing tables.
    async fn table_infos_by_ids(&self, ids: &[TableId]) -> Result<Vec<Option<TableInfoRef>>> {
        let mut result = Vec::with_capacity(ids.len());
        for &id in ids {
            result.push(self.table_info_by_id(id).await?);
        }
        Ok(result)
    }

    /// Returns the table of provided id.
    async fn table_info_by_id(&self, table_id: TableId) -> Result<Option<TableInfoRef>>;

    /// Returns the tables by table ids.
    async fn tables_by_ids(
        &self,
        catalog: &str,
        schema: &str,
        table_ids: &[TableId],
    ) -> Result<Vec<TableRef>>;

    /// Streams tables within the given catalog and schema. Computed system
    /// overlays shadow same-named physical tables, as in [Self::table].
    fn tables<'a>(
        &'a self,
        catalog: &'a str,
        schema: &'a str,
        query_ctx: Option<&'a QueryContext>,
    ) -> BoxStream<'a, Result<TableRef>>;

    /// Check if `schema` is a reserved schema name
    fn is_reserved_schema_name(&self, schema: &str) -> bool {
        // We have to check whether a schema name is reserved before create schema.
        // We need this rather than use schema_exists directly because `pg_catalog` is
        // only visible via postgres protocol. So if we don't check, a mysql client may
        // create a schema named `pg_catalog` which is somehow malformed.
        //
        // Case-insensitive, otherwise `CREATE DATABASE "INFORMATION_SCHEMA"` keeps its
        // case and creates a schema shadowed by the system one.
        system_schema_name(schema).is_some()
    }
}

pub type CatalogManagerRef = Arc<dyn CatalogManager>;
