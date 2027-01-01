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

use std::any::Any;
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::future::ready;
use std::sync::{Arc, OnceLock, Weak};

use async_stream::try_stream;
use common_catalog::consts::{
    DASHBOARD_TABLE_NAME, DEFAULT_CATALOG_NAME, DEFAULT_PRIVATE_SCHEMA_NAME, DEFAULT_SCHEMA_NAME,
    INFORMATION_SCHEMA_NAME, PG_CATALOG_NAME, PIPELINE_TABLE_NAME,
};
use common_error::ext::BoxedError;
use common_meta::cache::{
    LayeredCacheRegistryRef, TableInfoCacheRef, TableNameCacheRef, TableRoute, TableRouteCacheRef,
    ViewInfoCacheRef,
};
use common_meta::key::catalog_name::CatalogNameKey;
use common_meta::key::flow::FlowMetadataManager;
use common_meta::key::schema_name::SchemaNameKey;
use common_meta::key::table_info::TableInfoValue;
use common_meta::key::table_name::{TableNameKey, TableNameManager};
use common_meta::key::{MetadataKey, TableMetadataManagerRef};
use common_meta::kv_backend::KvBackendRef;
use common_procedure::ProcedureManagerRef;
use futures_util::stream::BoxStream;
use futures_util::{Stream, StreamExt, TryStreamExt};
use itertools::Either;
use moka::sync::Cache;
use partition::manager::PartitionRuleManagerRef;
use session::context::{Channel, QueryContext, QueryContextRef};
use snafu::prelude::*;
use store_api::metric_engine_consts::{LOGICAL_TABLE_METADATA_KEY, METRIC_ENGINE_NAME};
use table::TableRef;
use table::dist_table::DistTable;
use table::metadata::{TableId, TableInfo, TableInfoRef};
use table::table::PartitionRules;
use table::table_name::TableName;

use crate::CatalogManager;
use crate::batch_scan::BatchScanner;
use crate::error::{
    CacheNotFoundSnafu, GetTableCacheSnafu, ListCatalogsSnafu, ListSchemasSnafu, ListTablesSnafu,
    QueryAccessDeniedSnafu, Result, TableMetadataManagerSnafu,
};
use crate::information_schema::{
    InformationExtensionRef, InformationSchemaProvider, InformationSchemaTableFactoryRef,
    QueryOptionValueProviderRef,
};
use crate::kvbackend::{CachedKvBackend, TableCacheRef};
use crate::process_manager::ProcessManagerRef;
use crate::system_schema::SystemSchemaProvider;
use crate::system_schema::numbers_table_provider::NumbersTableProvider;
use crate::system_schema::pg_catalog::PGCatalogProvider;
use crate::system_schema::semantic_graph::{EntityGraphProviderRef, SemanticGraphTableProvider};
use crate::system_schema::stored_table::{StoredTableReader, restrict_stored_table};
use crate::system_schema::visibility::{
    MetadataObject, MetadataResource, MetadataVisibilityProviderRef, RowVisibility,
};

/// System tables are bound to the caller's context. Only user tables need a KV lookup.
#[derive(Clone)]
enum ResolvedTableName {
    System(TableRef),
    User(TableId),
    Missing,
}

/// Access all existing catalog, schema and tables.
///
/// The result comes from two source, all the user tables are presented in
/// a kv-backend which persists the metadata of a table. And system tables
/// comes from `SystemCatalog`, which is static and read-only.
#[derive(Clone)]
pub struct KvBackendCatalogManager {
    /// Provides the extension methods for the `information_schema` tables
    pub(super) information_extension: InformationExtensionRef,
    /// Backs the computed entity-graph tables (`semantic_entities` /
    /// `semantic_relationships`). Set once, after the query engine is built, to
    /// break the `catalog -> query` cycle; `None` until then. `Arc` so the cell
    /// stays shared across `Clone`s of the manager (a plain `OnceLock` would
    /// fork on clone).
    pub(super) entity_graph_provider: Arc<OnceLock<EntityGraphProviderRef>>,
    /// Resolves `query.*` options to their effective values for
    /// `information_schema.session_variables`; set once the query engine
    /// exists, until when the table omits those options.
    pub(crate) query_option_value_provider: Arc<OnceLock<QueryOptionValueProviderRef>>,
    /// Narrows system metadata rows to what the querying user
    /// may read. Injected by the frontend once the permission checker exists;
    /// `None` keeps the unfiltered enumeration (OSS default checker).
    pub(super) metadata_visibility_provider: Arc<OnceLock<MetadataVisibilityProviderRef>>,
    pub(super) stored_table_reader: Arc<OnceLock<Arc<dyn StoredTableReader>>>,
    /// Manages partition rules.
    pub(super) partition_manager: PartitionRuleManagerRef,
    /// Manages table metadata.
    pub(super) table_metadata_manager: TableMetadataManagerRef,
    /// A sub-CatalogManager that handles system tables
    pub(super) system_catalog: SystemCatalog,
    /// Cache registry for all caches.
    pub(super) cache_registry: LayeredCacheRegistryRef,
    /// Only available in `Standalone` mode.
    pub(super) procedure_manager: Option<ProcedureManagerRef>,
}

pub(super) const CATALOG_CACHE_MAX_CAPACITY: u64 = 128;

impl KvBackendCatalogManager {
    /// Returns the registered system tables, excluding user-created metadata.
    pub fn information_schema_provider(&self) -> &InformationSchemaProvider {
        &self.system_catalog.information_schema_provider
    }

    pub(crate) async fn schema_options(
        &self,
        catalog: &str,
        query_ctx: Option<&QueryContext>,
    ) -> Result<BTreeMap<String, String>> {
        let mut schemas = self
            .table_metadata_manager
            .schema_manager()
            .schemas(catalog)
            .map_ok(|(name, value)| (name, value.to_string()))
            .try_collect::<BTreeMap<_, _>>()
            .await
            .map_err(BoxedError::new)
            .context(ListSchemasSnafu { catalog })?;
        for name in self.system_catalog.schema_names(query_ctx) {
            schemas.entry(name).or_default();
        }
        Ok(schemas)
    }

    pub(crate) fn flow_info_cache(&self) -> Option<common_meta::cache::FlowInfoCacheRef> {
        self.cache_registry.get()
    }

    pub fn view_info_cache(&self) -> Result<ViewInfoCacheRef> {
        self.cache_registry.get().context(CacheNotFoundSnafu {
            name: "view_info_cache",
        })
    }

    /// Returns the [`InformationExtension`].
    pub fn information_extension(&self) -> InformationExtensionRef {
        self.information_extension.clone()
    }

    /// Returns the entity-graph provider, or `None` if it has not been injected
    /// yet (before the query engine is built). The computed graph tables stream
    /// empty until it is set.
    pub fn entity_graph_provider(&self) -> Option<EntityGraphProviderRef> {
        self.entity_graph_provider.get().cloned()
    }

    /// Injects the entity-graph provider once the query engine exists. A second
    /// call is a no-op (the first binding wins).
    pub fn set_entity_graph_provider(&self, provider: EntityGraphProviderRef) {
        let _ = self.entity_graph_provider.set(provider);
    }

    /// Returns the query-option resolver, or `None` if it has not been injected
    /// yet. `information_schema.session_variables` omits `query.*` options until
    /// it is set.
    pub fn query_option_value_provider(&self) -> Option<QueryOptionValueProviderRef> {
        self.query_option_value_provider.get().cloned()
    }

    /// Injects the query-option resolver once the query engine exists. A second
    /// call is a no-op (the first binding wins).
    pub fn set_query_option_value_provider(&self, provider: QueryOptionValueProviderRef) {
        let _ = self.query_option_value_provider.set(provider);
    }

    /// Returns the metadata-visibility provider, or `None` when none has been
    /// injected. System tables then enumerate the whole catalog.
    pub fn metadata_visibility_provider(&self) -> Option<MetadataVisibilityProviderRef> {
        self.metadata_visibility_provider.get().cloned()
    }

    /// Injects the metadata-visibility provider once. A second call is a no-op
    /// (the first binding wins), mirroring [`Self::set_entity_graph_provider`].
    pub fn set_metadata_visibility_provider(&self, provider: MetadataVisibilityProviderRef) {
        let _ = self.metadata_visibility_provider.set(provider);
    }

    pub fn set_stored_table_reader(&self, reader: Arc<dyn StoredTableReader>) {
        let _ = self.stored_table_reader.set(reader);
    }

    /// The management delete path already authorized the dashboard by name and needs
    /// its original storage keys, even when the caller has no read grant.
    pub async fn dashboard_storage_table(&self, catalog: &str) -> Result<Option<TableRef>> {
        self.cached_table(catalog, DEFAULT_PRIVATE_SCHEMA_NAME, DASHBOARD_TABLE_NAME)
            .await
    }

    async fn cached_table(
        &self,
        catalog: &str,
        schema: &str,
        table: &str,
    ) -> Result<Option<TableRef>> {
        let cache: TableCacheRef = self.cache_registry.get().context(CacheNotFoundSnafu {
            name: "table_cache",
        })?;
        cache
            .get_by_ref(&TableName::new(catalog, schema, table))
            .await
            .context(GetTableCacheSnafu)
    }

    /// A physical table under `greptime_private` that stores catalog-scoped
    /// resources is narrowed to the rows the caller may read, keyed by the
    /// resource name in each row.
    fn apply_row_visibility(&self, table: TableRef) -> TableRef {
        let info = table.table_info();
        if info.schema_name != DEFAULT_PRIVATE_SCHEMA_NAME {
            return table;
        }
        let kind = match info.name.as_str() {
            DASHBOARD_TABLE_NAME => MetadataResource::Dashboard,
            PIPELINE_TABLE_NAME => MetadataResource::Pipeline,
            _ => return table,
        };
        let Some(policy) = self.metadata_visibility_provider() else {
            return table;
        };
        restrict_stored_table(table, kind, policy, self.stored_table_reader.get().cloned())
    }

    pub fn partition_manager(&self) -> PartitionRuleManagerRef {
        self.partition_manager.clone()
    }

    pub fn table_metadata_manager_ref(&self) -> &TableMetadataManagerRef {
        &self.table_metadata_manager
    }

    /// Reads persisted name bindings without consulting or populating the frontend
    /// caches. Used after a failed DDL when invalidations may still be in flight.
    pub async fn uncached_table_ids(
        &self,
        keys: Vec<TableNameKey<'_>>,
    ) -> Result<Vec<Option<TableId>>> {
        let backend = self.table_metadata_manager.kv_backend();
        let backend = backend
            .as_any()
            .downcast_ref::<CachedKvBackend>()
            .map_or(backend, CachedKvBackend::uncached_backend);
        let values = TableNameManager::new(backend.clone())
            .batch_get(keys)
            .await
            .context(TableMetadataManagerSnafu)?;
        Ok(values
            .into_iter()
            .map(|value| value.map(|v| v.table_id()))
            .collect())
    }

    pub fn procedure_manager(&self) -> Option<ProcedureManagerRef> {
        self.procedure_manager.clone()
    }

    // Rebuild the logical table view with the physical table's current info: override
    // its partition key indices from the physical table, and refresh its stored
    // `on_physical_table` option to the physical table's current name.
    async fn override_logical_table_with_physical_info(
        table_route_cache: &TableRouteCacheRef,
        table_info_cache: &TableInfoCacheRef,
        table: TableRef,
    ) -> Result<TableRef> {
        // If the table is not a metric table, return the table directly.
        if table.table_info().meta.engine != METRIC_ENGINE_NAME {
            return Ok(table);
        }

        if let Some(table_route_value) = table_route_cache
            .get(table.table_info().table_id())
            .await
            .context(TableMetadataManagerSnafu)?
            && let TableRoute::Logical(logical_route) = &*table_route_value
            && let Some(physical_table_info) = table_info_cache
                .get(logical_route.physical_table_id())
                .await
                .context(TableMetadataManagerSnafu)?
        {
            return Ok(Self::logical_table(
                table.table_info(),
                &physical_table_info,
            ));
        }
        Ok(table)
    }

    async fn resolve_table_names(
        &self,
        names: Vec<TableName>,
        query_ctx: Option<&QueryContext>,
    ) -> Result<Vec<ResolvedTableName>> {
        let mut results = vec![ResolvedTableName::Missing; names.len()];
        let mut missing = Vec::new();
        for (index, name) in names.into_iter().enumerate() {
            if let Some(table) = self.system_catalog.table(
                &name.catalog_name,
                &name.schema_name,
                &name.table_name,
                query_ctx,
            ) {
                results[index] = ResolvedTableName::System(table);
            } else {
                missing.push(name);
            }
        }
        if missing.is_empty() {
            return Ok(results);
        }
        let cache: TableNameCacheRef = self.cache_registry.get().context(CacheNotFoundSnafu {
            name: "table_name_cache",
        })?;
        let ids = cache.get_many(&missing).await.context(GetTableCacheSnafu)?;
        let pending = results
            .iter_mut()
            .filter(|entry| matches!(entry, ResolvedTableName::Missing));
        for (entry, id) in pending.zip(ids) {
            if let Some(id) = id {
                *entry = ResolvedTableName::User(id);
            }
        }
        Ok(results)
    }

    async fn load_tables(
        ids: Vec<TableId>,
        infos: &TableInfoCacheRef,
        routes: &TableRouteCacheRef,
    ) -> Result<impl Iterator<Item = TableRef> + use<>> {
        let tables: Vec<_> = infos
            .get_many(&ids)
            .await
            .context(TableMetadataManagerSnafu)?
            .into_iter()
            .flatten()
            .collect();
        let metric_ids: Vec<_> = tables
            .iter()
            .filter(|info| info.meta.engine == METRIC_ENGINE_NAME)
            .map(|info| info.table_id())
            .collect();
        let metric_routes = routes
            .get_many(&metric_ids)
            .await
            .context(TableMetadataManagerSnafu)?;
        let logical: HashMap<_, _> = metric_ids
            .into_iter()
            .zip(metric_routes)
            .filter_map(|(id, route)| match route.as_deref()? {
                TableRoute::Logical(route) => Some((id, route.physical_table_id())),
                TableRoute::Physical(_) => None,
            })
            .collect();
        let physical_ids: BTreeSet<_> = logical.values().copied().collect();
        let physical_ids: Vec<_> = physical_ids.into_iter().collect();
        let physical = infos
            .get_many(&physical_ids)
            .await
            .context(TableMetadataManagerSnafu)?;
        let physical: HashMap<_, _> = physical_ids
            .into_iter()
            .zip(physical)
            .filter_map(|(id, info)| Some((id, info?)))
            .collect();
        Ok(tables.into_iter().map(move |info| {
            if let Some(physical) = logical
                .get(&info.table_id())
                .and_then(|id| physical.get(id))
            {
                Self::logical_table(info, physical)
            } else {
                DistTable::table(info)
            }
        }))
    }

    fn logical_table(info: TableInfoRef, physical_table_info: &TableInfoRef) -> TableRef {
        let mut new_table_info = info.as_ref().clone();

        // The stored `on_physical_table` is the CREATE-time physical table name; renaming
        // the physical table does not update dependent logical tables' metadata.
        if let Some(physical_table_name) = new_table_info
            .meta
            .options
            .extra_options
            .get_mut(LOGICAL_TABLE_METADATA_KEY)
        {
            *physical_table_name = physical_table_info.name.clone();
        }

        let mut phy_part_cols_not_in_logical_table = vec![];

        // Remap partition key indices from physical table to logical table
        new_table_info.meta.partition_key_indices = physical_table_info
            .meta
            .partition_key_indices
            .iter()
            .filter_map(|&physical_index| {
                // Get the column name from the physical table using the physical index
                physical_table_info
                    .meta
                    .schema
                    .column_schemas()
                    .get(physical_index)
                    .and_then(|physical_column| {
                        // Find the corresponding index in the logical table schema
                        let idx = new_table_info
                            .meta
                            .schema
                            .column_index_by_name(physical_column.name.as_str());
                        if idx.is_none() {
                            // not all part columns in physical table that are also in logical table
                            phy_part_cols_not_in_logical_table.push(physical_column.name.clone());
                        }

                        idx
                    })
            })
            .collect();

        let partition_rules = if !phy_part_cols_not_in_logical_table.is_empty() {
            Some(PartitionRules {
                extra_phy_cols_not_in_logical_table: phy_part_cols_not_in_logical_table,
            })
        } else {
            None
        };

        DistTable::table_partitioned(Arc::new(new_table_info), partition_rules)
    }
}

#[async_trait::async_trait]
impl CatalogManager for KvBackendCatalogManager {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn partition_rule_manager(&self) -> Option<PartitionRuleManagerRef> {
        Some(self.partition_manager())
    }

    fn information_extension(&self) -> Option<InformationExtensionRef> {
        Some(KvBackendCatalogManager::information_extension(self))
    }

    fn view_info_cache(&self) -> Result<ViewInfoCacheRef> {
        KvBackendCatalogManager::view_info_cache(self)
    }

    fn authorize_system_table(
        &self,
        catalog: &str,
        schema: &str,
        info: &TableInfo,
        query_ctx: Option<&QueryContextRef>,
    ) -> Result<()> {
        let visibility = RowVisibility::for_scan(self, query_ctx, catalog, schema)?;
        ensure!(
            visibility.is_visible(MetadataObject::table(catalog, schema, info))?,
            QueryAccessDeniedSnafu { catalog, schema }
        );
        Ok(())
    }

    async fn catalog_names(&self) -> Result<Vec<String>> {
        let stream = self
            .table_metadata_manager
            .catalog_manager()
            .catalog_names();

        let keys = stream
            .try_collect::<Vec<_>>()
            .await
            .map_err(BoxedError::new)
            .context(ListCatalogsSnafu)?;

        Ok(keys)
    }

    async fn schema_names(
        &self,
        catalog: &str,
        query_ctx: Option<&QueryContext>,
    ) -> Result<Vec<String>> {
        let stream = self
            .table_metadata_manager
            .schema_manager()
            .schema_names(catalog);
        let mut keys = stream
            .try_collect::<BTreeSet<_>>()
            .await
            .map_err(BoxedError::new)
            .context(ListSchemasSnafu { catalog })?;

        keys.extend(self.system_catalog.schema_names(query_ctx));

        Ok(keys.into_iter().collect())
    }

    async fn table_names(
        &self,
        catalog: &str,
        schema: &str,
        query_ctx: Option<&QueryContext>,
    ) -> Result<Vec<String>> {
        let mut tables = self
            .table_metadata_manager
            .table_name_manager()
            .tables(catalog, schema)
            .try_filter_map(|(table_name, _)| {
                let shadowed = self
                    .system_catalog
                    .table_exists(schema, &table_name, query_ctx);
                ready(Ok((!shadowed).then_some(table_name)))
            })
            .try_collect::<Vec<_>>()
            .await
            .map_err(BoxedError::new)
            .context(ListTablesSnafu { catalog, schema })?;

        tables.extend(self.system_catalog.table_names(schema, query_ctx));
        Ok(tables)
    }

    async fn catalog_exists(&self, catalog: &str) -> Result<bool> {
        self.table_metadata_manager
            .catalog_manager()
            .exists(CatalogNameKey::new(catalog))
            .await
            .context(TableMetadataManagerSnafu)
    }

    async fn schema_exists(
        &self,
        catalog: &str,
        schema: &str,
        query_ctx: Option<&QueryContext>,
    ) -> Result<bool> {
        if self.system_catalog.schema_exists(schema, query_ctx) {
            return Ok(true);
        }

        // Use `kv_backend().get` rather than `schema_manager().exists` so distributed
        // frontends hit `CachedKvBackend::get` instead of forwarding an uncached
        // `RangeRequest` RPC to metasrv on every call. Checking raw key presence also
        // avoids deserializing `SchemaNameValue` and tolerates legacy `b"null"` entries.
        let key = SchemaNameKey::new(catalog, schema).to_bytes();
        self.table_metadata_manager
            .kv_backend()
            .get(&key)
            .await
            .context(TableMetadataManagerSnafu)
            .map(|kv| kv.is_some())
    }

    async fn table_exists(
        &self,
        catalog: &str,
        schema: &str,
        table: &str,
        query_ctx: Option<&QueryContext>,
    ) -> Result<bool> {
        if self.system_catalog.table_exists(schema, table, query_ctx) {
            return Ok(true);
        }

        let key = TableNameKey::new(catalog, schema, table);
        self.table_metadata_manager
            .table_name_manager()
            .get(key)
            .await
            .context(TableMetadataManagerSnafu)
            .map(|x| x.is_some())
    }

    async fn table(
        &self,
        catalog_name: &str,
        schema_name: &str,
        table_name: &str,
        query_ctx: Option<&QueryContext>,
    ) -> Result<Option<TableRef>> {
        if let Some(table) =
            self.system_catalog
                .table(catalog_name, schema_name, table_name, query_ctx)
        {
            return Ok(Some(table));
        }

        if let Some(table) = self
            .cached_table(catalog_name, schema_name, table_name)
            .await?
        {
            let table_route_cache: TableRouteCacheRef =
                self.cache_registry.get().context(CacheNotFoundSnafu {
                    name: "table_route_cache",
                })?;
            let table_info_cache: TableInfoCacheRef =
                self.cache_registry.get().context(CacheNotFoundSnafu {
                    name: "table_info_cache",
                })?;
            return Self::override_logical_table_with_physical_info(
                &table_route_cache,
                &table_info_cache,
                table,
            )
            .await
            .map(|table| Some(self.apply_row_visibility(table)));
        }

        Ok(None)
    }

    async fn table_id(
        &self,
        catalog_name: &str,
        schema_name: &str,
        table_name: &str,
        query_ctx: Option<&QueryContext>,
    ) -> Result<Option<TableId>> {
        if let Some(table) =
            self.system_catalog
                .table(catalog_name, schema_name, table_name, query_ctx)
        {
            return Ok(Some(table.table_info().table_id()));
        }

        let table_cache: TableNameCacheRef =
            self.cache_registry.get().context(CacheNotFoundSnafu {
                name: "table_name_cache",
            })?;

        table_cache
            .get_by_ref(&TableName {
                catalog_name: catalog_name.to_string(),
                schema_name: schema_name.to_string(),
                table_name: table_name.to_string(),
            })
            .await
            .context(GetTableCacheSnafu)
    }

    async fn table_ids(&self, names: &[TableName]) -> Result<Vec<Option<TableId>>> {
        let batches = BatchScanner::METADATA.scan(
            futures_util::stream::iter(names.iter().cloned().map(Ok)),
            |batch| self.resolve_table_names(batch, None),
        );
        let mut results = Vec::with_capacity(names.len());
        let mut batches = std::pin::pin!(batches);
        while let Some(batch) = batches.try_next().await? {
            results.extend(batch.into_iter().map(|entry| match entry {
                ResolvedTableName::System(table) => Some(table.table_info().table_id()),
                ResolvedTableName::User(id) => Some(id),
                ResolvedTableName::Missing => None,
            }));
        }
        Ok(results)
    }

    async fn tables_by_names(
        &self,
        names: &[TableName],
        query_ctx: Option<&QueryContext>,
    ) -> Result<Vec<Option<TableRef>>> {
        if let [name] = names {
            return Ok(vec![
                self.table(
                    &name.catalog_name,
                    &name.schema_name,
                    &name.table_name,
                    query_ctx,
                )
                .await?,
            ]);
        }
        let batches = BatchScanner::METADATA.scan(
            futures_util::stream::iter(names.iter().cloned().map(Ok)),
            |batch| async move {
                let resolved = self.resolve_table_names(batch, query_ctx).await?;
                let ids = resolved
                    .iter()
                    .filter_map(|entry| match entry {
                        ResolvedTableName::User(id) => Some(*id),
                        _ => None,
                    })
                    .collect::<Vec<_>>();
                let mut tables = HashMap::new();
                if !ids.is_empty() {
                    let (infos, routes) = self.table_caches()?;
                    for table in Self::load_tables(ids, &infos, &routes).await? {
                        tables.insert(
                            table.table_info().table_id(),
                            self.apply_row_visibility(table),
                        );
                    }
                }
                Ok(resolved.into_iter().map(move |entry| match entry {
                    ResolvedTableName::System(table) => Some(table),
                    ResolvedTableName::User(id) => tables.get(&id).cloned(),
                    ResolvedTableName::Missing => None,
                }))
            },
        );
        let mut results = Vec::with_capacity(names.len());
        let mut batches = std::pin::pin!(batches);
        while let Some(batch) = batches.try_next().await? {
            results.extend(batch);
        }
        Ok(results)
    }

    async fn table_infos_by_ids(&self, ids: &[TableId]) -> Result<Vec<Option<TableInfoRef>>> {
        if ids.is_empty() {
            return Ok(Vec::new());
        }
        let cache: TableInfoCacheRef = self.cache_registry.get().context(CacheNotFoundSnafu {
            name: "table_info_cache",
        })?;
        cache.get_many(ids).await.context(GetTableCacheSnafu)
    }

    async fn table_info_by_id(&self, table_id: TableId) -> Result<Option<TableInfoRef>> {
        let table_info_cache: TableInfoCacheRef =
            self.cache_registry.get().context(CacheNotFoundSnafu {
                name: "table_info_cache",
            })?;
        table_info_cache
            .get_by_ref(&table_id)
            .await
            .context(GetTableCacheSnafu)
    }

    async fn tables_by_ids(
        &self,
        catalog: &str,
        schema: &str,
        table_ids: &[TableId],
    ) -> Result<Vec<TableRef>> {
        let table_info_values = self
            .table_metadata_manager
            .table_info_manager()
            .batch_get(table_ids)
            .await
            .context(TableMetadataManagerSnafu)?;

        let tables = table_info_values
            .into_values()
            .filter(|t| t.table_info.catalog_name == catalog && t.table_info.schema_name == schema)
            .map(|value| self.apply_row_visibility(build_table(value)))
            .collect::<Vec<_>>();

        Ok(tables)
    }

    fn tables<'a>(
        &'a self,
        catalog: &'a str,
        schema: &'a str,
        query_ctx: Option<&'a QueryContext>,
    ) -> BoxStream<'a, Result<TableRef>> {
        try_stream! {
            for table in self.system_tables(catalog, schema, query_ctx) {
                yield table;
            }
            let (infos, routes) = self.table_caches()?;
            let ids = self.user_table_ids(catalog, schema, query_ctx);
            let batches =
                BatchScanner::METADATA.scan(ids, |ids| Self::load_tables(ids, &infos, &routes));
            let mut batches = std::pin::pin!(batches);
            while let Some(batch) = batches.try_next().await? {
                for table in batch {
                    yield self.apply_row_visibility(table);
                }
            }
        }
        .boxed()
    }
}

impl KvBackendCatalogManager {
    fn system_tables<'a>(
        &'a self,
        catalog: &'a str,
        schema: &'a str,
        query_ctx: Option<&'a QueryContext>,
    ) -> impl Iterator<Item = TableRef> + 'a {
        self.system_catalog
            .table_names(schema, query_ctx)
            .into_iter()
            .filter_map(move |name| self.system_catalog.table(catalog, schema, &name, query_ctx))
    }

    fn user_table_ids<'a>(
        &'a self,
        catalog: &'a str,
        schema: &'a str,
        query_ctx: Option<&'a QueryContext>,
    ) -> impl Stream<Item = Result<TableId>> + 'a {
        self.table_metadata_manager
            .table_name_manager()
            .tables(catalog, schema)
            .map(move |entry| {
                entry
                    .map_err(BoxedError::new)
                    .context(ListTablesSnafu { catalog, schema })
            })
            .try_filter_map(move |(table_name, value)| {
                let shadowed = self
                    .system_catalog
                    .table_exists(schema, &table_name, query_ctx);
                ready(Ok((!shadowed).then(|| value.table_id())))
            })
    }

    fn table_caches(&self) -> Result<(TableInfoCacheRef, TableRouteCacheRef)> {
        let routes = self.cache_registry.get().context(CacheNotFoundSnafu {
            name: "table_route_cache",
        })?;
        let infos = self.cache_registry.get().context(CacheNotFoundSnafu {
            name: "table_info_cache",
        })?;
        Ok((infos, routes))
    }

    /// Yields a complete table batch before starting the next metadata load.
    pub(crate) fn sequential_table_batches<'a>(
        &'a self,
        catalog: &'a str,
        schema: &'a str,
    ) -> impl Stream<Item = Result<impl Iterator<Item = TableRef> + 'a>> + 'a {
        const BATCH_SIZE: usize = 128;
        try_stream! {
            yield Either::Left(self.system_tables(catalog, schema, None));

            let (infos, routes) = self.table_caches()?;
            let mut batches = self.user_table_ids(catalog, schema, None).ready_chunks(BATCH_SIZE);
            while let Some(batch) = batches.next().await {
                let ids = batch.into_iter().collect::<Result<Vec<_>>>()?;
                let tables = Self::load_tables(ids, &infos, &routes).await?;
                yield Either::Right(tables.map(|table| self.apply_row_visibility(table)));
            }
        }
    }
}

fn build_table(table_info_value: TableInfoValue) -> TableRef {
    let table_info = table_info_value.table_info;
    DistTable::table(Arc::new(table_info))
}

// TODO: This struct can hold a static map of all system tables when
// the upper layer (e.g., procedure) can inform the catalog manager
// a new catalog is created.
/// Existing system tables:
/// - public.numbers
/// - information_schema.{tables}
/// - pg_catalog.{tables}
#[derive(Clone)]
pub(super) struct SystemCatalog {
    pub(super) catalog_manager: Weak<KvBackendCatalogManager>,
    pub(super) catalog_cache: Cache<String, Arc<InformationSchemaProvider>>,
    pub(super) pg_catalog_cache: Cache<String, Arc<PGCatalogProvider>>,

    // system_schema_provider for default catalog
    pub(super) information_schema_provider: Arc<InformationSchemaProvider>,
    pub(super) pg_catalog_provider: Arc<PGCatalogProvider>,
    pub(super) numbers_table_provider: NumbersTableProvider,
    pub(super) backend: KvBackendRef,
    pub(super) process_manager: Option<ProcessManagerRef>,
    pub(super) extra_information_table_factories:
        std::collections::HashMap<String, InformationSchemaTableFactoryRef>,
}

impl SystemCatalog {
    fn schema_names(&self, query_ctx: Option<&QueryContext>) -> Vec<String> {
        let channel = query_ctx.map_or(Channel::Unknown, |ctx| ctx.channel());
        match channel {
            // pg_catalog only visible under postgres protocol
            Channel::Postgres => vec![
                INFORMATION_SCHEMA_NAME.to_string(),
                PG_CATALOG_NAME.to_string(),
            ],
            _ => {
                vec![INFORMATION_SCHEMA_NAME.to_string()]
            }
        }
    }

    fn table_names(&self, schema: &str, query_ctx: Option<&QueryContext>) -> Vec<String> {
        let channel = query_ctx.map_or(Channel::Unknown, |ctx| ctx.channel());
        match schema {
            INFORMATION_SCHEMA_NAME => self.information_schema_provider.table_names(),
            PG_CATALOG_NAME if channel == Channel::Postgres => {
                self.pg_catalog_provider.table_names()
            }
            DEFAULT_SCHEMA_NAME => self.numbers_table_provider.table_names(),
            // Computed entity-graph tables shadow same-named physical tables in
            // `greptime_private`.
            DEFAULT_PRIVATE_SCHEMA_NAME => SemanticGraphTableProvider::table_names(),
            _ => vec![],
        }
    }

    fn schema_exists(&self, schema: &str, query_ctx: Option<&QueryContext>) -> bool {
        let channel = query_ctx.map_or(Channel::Unknown, |ctx| ctx.channel());
        match channel {
            Channel::Postgres => schema == PG_CATALOG_NAME || schema == INFORMATION_SCHEMA_NAME,
            _ => schema == INFORMATION_SCHEMA_NAME,
        }
    }

    fn table_exists(&self, schema: &str, table: &str, query_ctx: Option<&QueryContext>) -> bool {
        let channel = query_ctx.map_or(Channel::Unknown, |ctx| ctx.channel());
        if schema == INFORMATION_SCHEMA_NAME {
            self.information_schema_provider.table(table).is_some()
        } else if schema == DEFAULT_SCHEMA_NAME {
            self.numbers_table_provider.table_exists(table)
        } else if schema == PG_CATALOG_NAME && channel == Channel::Postgres {
            self.pg_catalog_provider.table(table).is_some()
        } else if schema == DEFAULT_PRIVATE_SCHEMA_NAME {
            SemanticGraphTableProvider::table_exists(table)
        } else {
            false
        }
    }

    fn table(
        &self,
        catalog: &str,
        schema: &str,
        table_name: &str,
        query_ctx: Option<&QueryContext>,
    ) -> Option<TableRef> {
        let channel = query_ctx.map_or(Channel::Unknown, |ctx| ctx.channel());
        if schema == INFORMATION_SCHEMA_NAME {
            let information_schema_provider =
                self.catalog_cache.get_with_by_ref(catalog, move || {
                    let provider = InformationSchemaProvider::new(
                        catalog.to_string(),
                        self.catalog_manager.clone(),
                        Arc::new(FlowMetadataManager::new(self.backend.clone())),
                        self.process_manager.clone(),
                        self.backend.clone(),
                    );
                    let provider = provider
                        .with_extra_table_factories(self.extra_information_table_factories.clone());
                    Arc::new(provider)
                });
            // Caller-scoped tables and resource tables use the resolving
            // context for direct scans. SQL scans use the execution context.
            information_schema_provider
                .table_for_query(table_name, query_ctx.cloned().map(Arc::new))
        } else if schema == PG_CATALOG_NAME && channel == Channel::Postgres {
            let query_ctx = query_ctx.cloned().map(Arc::new);
            if catalog == DEFAULT_CATALOG_NAME {
                self.pg_catalog_provider
                    .table_for_query(table_name, query_ctx)
            } else {
                let pg_catalog_provider =
                    self.pg_catalog_cache.get_with_by_ref(catalog, move || {
                        Arc::new(PGCatalogProvider::new(
                            catalog.to_string(),
                            self.catalog_manager.clone(),
                        ))
                    });
                pg_catalog_provider.table_for_query(table_name, query_ctx)
            }
        } else if schema == DEFAULT_SCHEMA_NAME {
            self.numbers_table_provider.table(table_name)
        } else if schema == DEFAULT_PRIVATE_SCHEMA_NAME
            && SemanticGraphTableProvider::table_exists(table_name)
        {
            // Constructed on demand (the provider is a name + a weak ref); the
            // system catalog is consulted before physical resolution, so the
            // computed tables shadow same-named physical tables by design.
            SemanticGraphTableProvider::new(
                catalog.to_string(),
                self.catalog_manager.clone(),
                query_ctx.cloned().map(Arc::new),
            )
            .table(table_name)
        } else {
            None
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use common_catalog::consts::NUMBERS_TABLE_ID;
    use common_meta::cache::{
        CacheContainer, CacheRegistryBuilder, Initializer, LayeredCacheRegistryBuilder,
    };
    use common_meta::ddl::test_util::create_table::test_create_table_task;
    use common_meta::instruction::CacheIdent;
    use common_meta::key::table_route::{LogicalTableRouteValue, TableRouteValue};
    use common_meta::kv_backend::memory::MemoryKvBackend;
    use moka::future::Cache as FutureCache;
    use partition::cache::PartitionInfoCacheRef;
    use table::metadata::TableInfo;
    use table::table::numbers::NUMBERS_TABLE_NAME;

    use super::*;
    use crate::system_schema::visibility::{MetadataObject, MetadataVisibilityProvider};

    fn batch_lookup_manager(
        backend: KvBackendRef,
        registry: LayeredCacheRegistryRef,
    ) -> Arc<KvBackendCatalogManager> {
        crate::kvbackend::KvBackendCatalogManagerBuilder::new(
            Arc::new(crate::information_schema::NoopInformationExtension),
            backend,
            registry,
        )
        .build()
    }

    fn pg_catalog_manager() -> Arc<KvBackendCatalogManager> {
        let backend = Arc::new(MemoryKvBackend::default());
        let registry = cache::build_datanode_layered_cache_registry(backend.clone());
        batch_lookup_manager(backend, Arc::new(registry))
    }

    // Both paths must resolve exactly the requested schema and agree on table identity.
    async fn pg_lookup(
        manager: &KvBackendCatalogManager,
        schema: &str,
        name: &str,
        channel: Option<Channel>,
    ) -> Option<TableId> {
        let ctx = channel.map(|channel| {
            QueryContext::with_channel(DEFAULT_CATALOG_NAME, DEFAULT_SCHEMA_NAME, channel)
        });
        let table = manager
            .table(DEFAULT_CATALOG_NAME, schema, name, ctx.as_ref())
            .await
            .unwrap();
        let id = manager
            .table_id(DEFAULT_CATALOG_NAME, schema, name, ctx.as_ref())
            .await
            .unwrap();
        let target = TableName::new(DEFAULT_CATALOG_NAME, schema, name);
        let batch = manager
            .tables_by_names(&[target.clone(), target], ctx.as_ref())
            .await
            .unwrap();
        assert_eq!(
            batch
                .into_iter()
                .map(|t| t.map(|t| t.table_info().table_id()))
                .collect::<Vec<_>>(),
            [id, id]
        );
        assert_eq!(
            id,
            table.map(|table| {
                let info = table.table_info();
                assert_eq!(info.schema_name, schema);
                assert_eq!(info.name, name);
                info.table_id()
            })
        );
        id
    }

    #[tokio::test]
    async fn test_pg_catalog_qualified_miss() {
        let manager = pg_catalog_manager();
        for (schema, name) in [(DEFAULT_SCHEMA_NAME, "pg_class"), ("my_db", "pg_tables")] {
            let id = pg_lookup(&manager, schema, name, Some(Channel::Postgres)).await;
            assert_eq!(id, None);
        }
    }

    #[tokio::test]
    async fn test_pg_catalog_channel_gating() {
        let manager = pg_catalog_manager();
        for channel in [
            Some(Channel::Postgres),
            Some(Channel::Mysql),
            Some(Channel::HttpSql),
            None,
        ] {
            let id = pg_lookup(&manager, PG_CATALOG_NAME, "pg_class", channel).await;
            assert_eq!(id.is_some(), channel == Some(Channel::Postgres));
        }
    }

    #[tokio::test]
    async fn test_pg_catalog_local_name_collision() {
        let manager = pg_catalog_manager();
        manager
            .table_metadata_manager
            .create_table_metadata(
                test_create_table_task("pg_tables", 1024).table_info,
                TableRouteValue::physical(vec![]),
                Default::default(),
            )
            .await
            .unwrap();

        let pg = Some(Channel::Postgres);
        let local = pg_lookup(&manager, DEFAULT_SCHEMA_NAME, "pg_tables", pg).await;
        let system = pg_lookup(&manager, PG_CATALOG_NAME, "pg_tables", pg).await;
        assert_eq!(local, Some(1024));
        assert_ne!(system.unwrap(), 1024);
    }

    #[tokio::test]
    async fn test_uncached_table_ids_after_recreate() {
        use common_meta::key::MetadataValue;
        use common_meta::key::table_name::TableNameValue;
        use common_meta::kv_backend::KvBackend;
        use common_meta::rpc::store::PutRequest;

        let backend = Arc::new(MemoryKvBackend::default());
        let cached =
            Arc::new(crate::kvbackend::CachedKvBackendBuilder::new(backend.clone()).build());
        let registry = cache::build_datanode_layered_cache_registry(cached.clone());
        let manager = batch_lookup_manager(cached, Arc::new(registry));
        let key = |name| TableNameKey::new(DEFAULT_CATALOG_NAME, DEFAULT_SCHEMA_NAME, name);
        let put = |id| {
            PutRequest::new()
                .with_key(key("cpu").to_bytes())
                .with_value(TableNameValue::new(id).try_as_raw_value().unwrap())
        };
        backend.put(put(1024)).await.unwrap();
        let names = manager.table_metadata_manager.table_name_manager();
        assert_eq!(
            names.get(key("cpu")).await.unwrap().unwrap().table_id(),
            1024
        );
        backend.put(put(1025)).await.unwrap();
        assert_eq!(
            manager
                .uncached_table_ids(vec![key("missing"), key("cpu")])
                .await
                .unwrap(),
            [None, Some(1025)]
        );
        assert_eq!(
            names.get(key("cpu")).await.unwrap().unwrap().table_id(),
            1024
        );
    }

    #[tokio::test]
    async fn test_batch_lookups_without_table_caches() {
        let backend = Arc::new(MemoryKvBackend::default());
        let caches = cache::build_datanode_layered_cache_registry(backend.clone());
        let routing = CacheRegistryBuilder::default()
            .add_cache(caches.get::<TableRouteCacheRef>().unwrap())
            .add_cache(caches.get::<PartitionInfoCacheRef>().unwrap())
            .build();
        let registry = LayeredCacheRegistryBuilder::default()
            .add_cache_registry(routing)
            .build();
        let manager = batch_lookup_manager(backend, Arc::new(registry));
        assert!(manager.table_ids(&[]).await.unwrap().is_empty());
        assert!(manager.table_infos_by_ids(&[]).await.unwrap().is_empty());
        let numbers = TableName::new(
            DEFAULT_CATALOG_NAME,
            DEFAULT_SCHEMA_NAME,
            NUMBERS_TABLE_NAME,
        );
        assert_eq!(
            manager.table_ids(&[numbers]).await.unwrap(),
            [Some(NUMBERS_TABLE_ID)]
        );
    }

    #[tokio::test]
    async fn test_batch_lookups_preserve_positions_and_system_table_precedence() {
        let backend = Arc::new(MemoryKvBackend::default());
        let registry = cache::build_datanode_layered_cache_registry(backend.clone());
        let manager = batch_lookup_manager(backend, Arc::new(registry));
        for (name, id) in [
            ("warm", 1024),
            ("cold", 1025),
            (NUMBERS_TABLE_NAME, 1026),
            ("other", 1027),
        ] {
            manager
                .table_metadata_manager
                .create_table_metadata(
                    test_create_table_task(name, id).table_info,
                    TableRouteValue::physical(vec![]),
                    Default::default(),
                )
                .await
                .unwrap();
        }
        assert_eq!(
            manager
                .table_id(DEFAULT_CATALOG_NAME, DEFAULT_SCHEMA_NAME, "warm", None)
                .await
                .unwrap(),
            Some(1024)
        );
        assert_eq!(
            manager.table_info_by_id(1024).await.unwrap().unwrap().name,
            "warm"
        );
        let names = [
            "other",
            NUMBERS_TABLE_NAME,
            "cold",
            "missing",
            "warm",
            "other",
        ]
        .map(|name| TableName::new(DEFAULT_CATALOG_NAME, DEFAULT_SCHEMA_NAME, name));
        assert_eq!(
            manager.table_ids(&names).await.unwrap(),
            [
                Some(1027),
                Some(NUMBERS_TABLE_ID),
                Some(1025),
                None,
                Some(1024),
                Some(1027)
            ]
        );
        let tables = manager.tables_by_names(&names, None).await.unwrap();
        let ids = tables
            .into_iter()
            .map(|table| table.map(|table| table.table_info().table_id()))
            .collect::<Vec<_>>();
        assert_eq!(ids, manager.table_ids(&names).await.unwrap());
        let infos = manager
            .table_infos_by_ids(&[1026, 4040, 1024, 1025, 1026])
            .await
            .unwrap();
        let entries: Vec<_> = infos
            .iter()
            .map(|info| {
                info.as_ref()
                    .map(|info| (info.table_id(), info.name.as_str()))
            })
            .collect();
        assert_eq!(
            entries,
            [
                Some((1026, NUMBERS_TABLE_NAME)),
                None,
                Some((1024, "warm")),
                Some((1025, "cold")),
                Some((1026, NUMBERS_TABLE_NAME))
            ]
        );
    }

    #[tokio::test]
    async fn test_schema_options_preserve_user_options_and_system_schema() {
        use std::time::Duration;

        use common_meta::key::schema_name::SchemaNameValue;
        use datatypes::arrow_array::string_array_value_at_index;

        let backend = Arc::new(MemoryKvBackend::default());
        let registry = cache::build_datanode_layered_cache_registry(backend.clone());
        let manager = batch_lookup_manager(backend, Arc::new(registry));
        let options = SchemaNameValue {
            ttl: Some(Duration::from_secs(9).into()),
            extra_options: [("region".into(), "east".into())].into(),
            ..Default::default()
        };
        manager
            .table_metadata_manager
            .schema_manager()
            .create(
                SchemaNameKey::new(DEFAULT_CATALOG_NAME, "user_schema"),
                Some(options),
                true,
            )
            .await
            .unwrap();
        let schemata = manager
            .table(
                DEFAULT_CATALOG_NAME,
                INFORMATION_SCHEMA_NAME,
                "schemata",
                None,
            )
            .await
            .unwrap()
            .unwrap();
        let batches: Vec<_> = schemata
            .scan_to_stream(Default::default())
            .await
            .unwrap()
            .try_collect()
            .await
            .unwrap();
        let mut rows = Vec::new();
        for batch in &batches {
            let names = batch.column_by_name("schema_name").unwrap();
            let options = batch.column_by_name("options").unwrap();
            for row in 0..batch.num_rows() {
                rows.push((
                    string_array_value_at_index(names, row),
                    string_array_value_at_index(options, row),
                ));
            }
        }
        rows.sort_unstable();
        assert_eq!(
            rows,
            [
                (Some(INFORMATION_SCHEMA_NAME), Some("")),
                (Some("user_schema"), Some("'ttl'='9s'\n'region'='east'\n")),
            ]
        );
    }

    struct CurrentSchemaVisibility;

    impl MetadataVisibilityProvider for CurrentSchemaVisibility {
        fn is_visible(
            &self,
            ctx: &QueryContext,
            object: MetadataObject<'_>,
        ) -> std::result::Result<bool, BoxedError> {
            Ok(
                matches!(object, MetadataObject::Schema { schema, .. } if schema == ctx.current_schema()),
            )
        }
    }

    #[tokio::test]
    async fn test_schemata_scan_uses_execution_context() {
        use datafusion::prelude::{SessionConfig, SessionContext};
        use datatypes::arrow_array::string_array_value_at_index;
        use table::table::adapter::DfTableProviderAdapter;

        let backend = Arc::new(MemoryKvBackend::default());
        let registry = cache::build_datanode_layered_cache_registry(backend.clone());
        let manager = batch_lookup_manager(backend, Arc::new(registry));
        for schema in ["visible", "hidden"] {
            manager
                .table_metadata_manager
                .schema_manager()
                .create(SchemaNameKey::new(DEFAULT_CATALOG_NAME, schema), None, true)
                .await
                .unwrap();
        }
        manager.set_metadata_visibility_provider(Arc::new(CurrentSchemaVisibility));

        let planning_ctx = QueryContext::with(DEFAULT_CATALOG_NAME, "hidden");
        let schemata = manager
            .table(
                DEFAULT_CATALOG_NAME,
                INFORMATION_SCHEMA_NAME,
                "schemata",
                Some(&planning_ctx),
            )
            .await
            .unwrap()
            .unwrap();
        let table = Arc::new(DfTableProviderAdapter::new(schemata));

        let mut config = SessionConfig::new();
        config.set_extension(Arc::new(QueryContext::with(
            DEFAULT_CATALOG_NAME,
            "visible",
        )));
        let batches = SessionContext::new_with_config(config)
            .read_table(table.clone())
            .unwrap()
            .select_columns(&[
                "schema_name",
                "catalog_name",
                "options",
                "sql_path",
                "default_collation_name",
                "default_character_set_name",
            ])
            .unwrap()
            .collect()
            .await
            .unwrap();
        let schemas = batches
            .iter()
            .flat_map(|batch| {
                let names = batch.column_by_name("schema_name").unwrap();
                (0..batch.num_rows()).map(|row| string_array_value_at_index(names, row).unwrap())
            })
            .collect::<Vec<_>>();
        assert_eq!(schemas, ["visible"]);

        let error = SessionContext::new()
            .read_table(table)
            .unwrap()
            .collect()
            .await
            .unwrap_err();
        assert!(error.to_string().contains("information_schema"), "{error}");
    }

    #[tokio::test]
    async fn test_table_listings_use_execution_context() {
        use common_error::ext::PlainError;
        use common_error::status_code::StatusCode;
        use datafusion::prelude::{SessionConfig, SessionContext, col, lit};
        use datatypes::arrow_array::string_array_value_at_index;
        use table::metadata::FilterPushDownType;
        use table::table::adapter::DfTableProviderAdapter;

        use crate::information_schema::{
            KEY_COLUMN_USAGE, PARTITIONS, STATISTICS, TABLE_CONSTRAINTS, TABLE_SEMANTICS, TABLES,
        };

        #[derive(Default)]
        struct ListingVisibility {
            seen: std::sync::Mutex<BTreeSet<String>>,
        }

        impl MetadataVisibilityProvider for ListingVisibility {
            fn is_visible(
                &self,
                ctx: &QueryContext,
                object: MetadataObject<'_>,
            ) -> std::result::Result<bool, BoxedError> {
                let MetadataObject::Table {
                    catalog,
                    schema,
                    table,
                    is_physical_metric_table,
                    is_system_object,
                } = object
                else {
                    panic!("expected a table");
                };
                assert_eq!(catalog, DEFAULT_CATALOG_NAME);
                assert_eq!(
                    is_physical_metric_table,
                    table == "physical_metric",
                    "{table}"
                );
                assert_eq!(
                    is_system_object,
                    matches!(
                        schema,
                        INFORMATION_SCHEMA_NAME | DEFAULT_PRIVATE_SCHEMA_NAME
                    ),
                    "{schema}.{table}"
                );
                self.seen.lock().unwrap().insert(table.to_string());
                match ctx.current_schema().as_str() {
                    "planning" => Ok(true),
                    "executing" => Ok(matches!(table, "ordinary_visible" | "logical_metric")),
                    "failing" => Err(BoxedError::new(PlainError::new(
                        "visibility failed".into(),
                        StatusCode::Unexpected,
                    ))),
                    _ => panic!("unexpected caller"),
                }
            }
        }

        fn session(schema: &str) -> SessionContext {
            let mut config = SessionConfig::new();
            config.set_extension(Arc::new(QueryContext::with(DEFAULT_CATALOG_NAME, schema)));
            SessionContext::new_with_config(config)
        }

        let manager = table_listing_manager().await;
        let policy = Arc::new(ListingVisibility::default());
        manager.set_metadata_visibility_provider(policy.clone());
        let planning_ctx = QueryContext::with(DEFAULT_CATALOG_NAME, "planning");
        let executing = session("executing");
        let failing = session("failing");
        let missing = SessionContext::new();
        let logical = "logical_metric";
        let ordinary = "ordinary_visible";
        // Both tables have a time index and a primary key. Only the ordinary table
        // has an additional inverted index.
        let keys: &[&str] = &[logical, logical, ordinary, ordinary];
        let indexes: &[&str] = &[logical, logical, ordinary, ordinary, ordinary];
        for (name, column, expected) in [
            (KEY_COLUMN_USAGE, "table_name", keys),
            (TABLE_CONSTRAINTS, "table_name", keys),
            (STATISTICS, "table_name", indexes),
            (PARTITIONS, "table_name", &[logical, ordinary]),
            (TABLE_SEMANTICS, "table_name", &[logical, ordinary]),
            (TABLE_SEMANTICS, "signal_type", &["log", "metric"]),
        ] {
            let listing = manager
                .table(
                    DEFAULT_CATALOG_NAME,
                    INFORMATION_SCHEMA_NAME,
                    name,
                    Some(&planning_ctx),
                )
                .await
                .unwrap()
                .unwrap();
            assert!(listing.requires_frontend_scan(), "{name}");
            assert_eq!(
                listing
                    .supports_filters_pushdown(&[&col("table_name").eq(lit("ordinary_visible"))])
                    .unwrap(),
                [FilterPushDownType::Inexact],
                "{name}"
            );
            let table = Arc::new(DfTableProviderAdapter::new(listing));
            let scan = |session: &SessionContext| {
                session
                    .read_table(table.clone())
                    .unwrap()
                    .select_columns(&[column])
                    .unwrap()
                    .collect()
            };
            policy.seen.lock().unwrap().clear();
            let batches = scan(&executing).await.unwrap();
            let mut values = batches
                .iter()
                .flat_map(|batch| {
                    let values = batch.column(0);
                    (0..batch.num_rows())
                        .map(|row| string_array_value_at_index(values, row).unwrap())
                })
                .collect::<Vec<_>>();
            values.sort_unstable();
            assert_eq!(values, expected, "{name}.{column}");
            {
                let seen = policy.seen.lock().unwrap();
                for table in [
                    ordinary,
                    "ordinary_hidden",
                    "physical_metric",
                    logical,
                    "private_table",
                ] {
                    assert!(seen.contains(table), "{name} missed {table}");
                }
                // Partitions skips temporary system tables before checking visibility.
                if name != PARTITIONS {
                    assert!(seen.contains(TABLES), "{name}");
                }
            }
            let error = scan(&missing).await.unwrap_err();
            assert!(
                error.to_string().contains(INFORMATION_SCHEMA_NAME),
                "{name}: {error}"
            );
            let error = scan(&failing).await.unwrap_err();
            assert!(
                snafu::ChainCompat::new(&error).any(|err| err.to_string() == "visibility failed"),
                "{name}: {error:?}"
            );
        }
    }

    async fn table_listing_manager() -> Arc<KvBackendCatalogManager> {
        use common_meta::rpc::router::{Region, RegionRoute};
        use datatypes::schema::Schema;
        use store_api::metric_engine_consts::{
            LOGICAL_TABLE_METADATA_KEY, PHYSICAL_TABLE_METADATA_KEY,
        };
        use store_api::storage::RegionId;
        use table::requests::SEMANTIC_SIGNAL_TYPE;

        const PHYSICAL: TableId = 1026;
        let backend = Arc::new(MemoryKvBackend::default());
        let registry = cache::build_datanode_layered_cache_registry(backend.clone());
        let manager = batch_lookup_manager(backend, Arc::new(registry));
        let metadata = manager.table_metadata_manager_ref();
        for schema in [DEFAULT_SCHEMA_NAME, DEFAULT_PRIVATE_SCHEMA_NAME] {
            metadata
                .schema_manager()
                .create(SchemaNameKey::new(DEFAULT_CATALOG_NAME, schema), None, true)
                .await
                .unwrap();
        }
        for (name, id) in [
            ("ordinary_visible", 1024),
            ("ordinary_hidden", 1025),
            ("physical_metric", PHYSICAL),
            ("logical_metric", 1027),
            ("private_table", 1028),
        ] {
            let mut info = test_create_table_task(name, id).table_info;
            let options = &mut info.meta.options.extra_options;
            let signal = match name {
                "physical_metric" => {
                    info.meta.engine = METRIC_ENGINE_NAME.into();
                    options.insert(PHYSICAL_TABLE_METADATA_KEY.into(), String::new());
                    "metric"
                }
                "logical_metric" => {
                    info.meta.engine = METRIC_ENGINE_NAME.into();
                    options.insert(LOGICAL_TABLE_METADATA_KEY.into(), "physical_metric".into());
                    "metric"
                }
                "private_table" => {
                    info.schema_name = DEFAULT_PRIVATE_SCHEMA_NAME.into();
                    "trace"
                }
                _ => {
                    let mut columns = info.meta.schema.column_schemas().to_vec();
                    columns[2].set_inverted_index(true);
                    info.meta.schema = Arc::new(Schema::new(columns));
                    "log"
                }
            };
            options.insert(SEMANTIC_SIGNAL_TYPE.into(), signal.into());
            let route = if name == "logical_metric" {
                TableRouteValue::logical(PHYSICAL)
            } else {
                TableRouteValue::physical(vec![RegionRoute {
                    region: Region::new_test(RegionId::new(id, 1)),
                    ..Default::default()
                }])
            };
            metadata
                .create_table_metadata(info, route, Default::default())
                .await
                .unwrap();
        }
        manager
    }

    #[tokio::test]
    async fn test_tables_by_names_inherit_physical_metadata() {
        let manager = table_listing_manager().await;
        let targets = ["logical_metric", "missing", "physical_metric"]
            .map(|name| TableName::new(DEFAULT_CATALOG_NAME, DEFAULT_SCHEMA_NAME, name));
        let tables = manager.tables_by_names(&targets, None).await.unwrap();
        for (name, table) in targets.iter().zip(tables) {
            let single = manager
                .table(
                    &name.catalog_name,
                    &name.schema_name,
                    &name.table_name,
                    None,
                )
                .await
                .unwrap();
            assert_eq!(
                table.map(|t| t.table_info()),
                single.map(|t| t.table_info())
            );
        }
    }

    fn build_scan_manager(backend: KvBackendRef) -> Arc<KvBackendCatalogManager> {
        let registry = cache::with_default_composite_cache_registry(
            LayeredCacheRegistryBuilder::default()
                .add_cache_registry(cache::build_fundamental_cache_registry(backend.clone())),
        )
        .unwrap()
        .build();
        batch_lookup_manager(backend, Arc::new(registry))
    }

    fn mock_unavailable_metadata() -> common_meta::error::Error {
        use common_error::ext::RetryHint;
        use common_error::mock::MockError;
        use common_error::status_code::StatusCode;
        use snafu::IntoError;

        let source =
            MockError::new(StatusCode::StorageUnavailable).with_retry_hint(RetryHint::Retryable);
        common_meta::error::ExternalSnafu.into_error(BoxedError::new(source))
    }

    async fn assert_retryable_scan(backend: KvBackendRef, names: &[&str]) {
        use common_error::ext::{ErrorExt, RetryHint};
        use common_error::status_code::StatusCode;

        let manager = build_scan_manager(backend);
        let ctx = QueryContext::arc();
        for name in names {
            let table = manager
                .table(
                    DEFAULT_CATALOG_NAME,
                    INFORMATION_SCHEMA_NAME,
                    name,
                    Some(&ctx),
                )
                .await
                .unwrap()
                .unwrap();
            let stream = table.scan_to_stream(Default::default()).await.unwrap();
            let error = stream.try_collect::<Vec<_>>().await.unwrap_err();
            assert_eq!(
                error.status_code(),
                StatusCode::StorageUnavailable,
                "{name}"
            );
            assert_eq!(error.retry_hint(), RetryHint::Retryable, "{name}");
        }
    }

    #[tokio::test]
    async fn test_information_schema_range_error() {
        use crate::information_schema::{
            COLUMNS, KEY_COLUMN_USAGE, PARTITIONS, REGION_PEERS, SCHEMATA, STATISTICS,
            TABLE_CONSTRAINTS, TABLE_SEMANTICS, TABLES, VIEWS,
        };
        use common_meta::kv_backend::test_util::MockKvBackendBuilder;

        let backend = MockKvBackendBuilder::default()
            .range_fn(Arc::new(|_| Err(mock_unavailable_metadata())))
            .build()
            .unwrap();
        assert_retryable_scan(
            Arc::new(backend),
            &[
                SCHEMATA,
                TABLES,
                VIEWS,
                COLUMNS,
                STATISTICS,
                KEY_COLUMN_USAGE,
                TABLE_CONSTRAINTS,
                PARTITIONS,
                REGION_PEERS,
                TABLE_SEMANTICS,
            ],
        )
        .await;
    }

    #[tokio::test]
    async fn test_information_schema_batch_get_error() {
        use crate::information_schema::TABLES;
        use common_meta::key::MetadataValue;
        use common_meta::key::table_info::TableInfoKey;
        use common_meta::key::table_name::TableNameValue;
        use common_meta::kv_backend::test_util::MockKvBackendBuilder;
        use common_meta::rpc::KeyValue;
        use common_meta::rpc::store::RangeResponse;

        let keys = [
            KeyValue {
                key: SchemaNameKey::new(DEFAULT_CATALOG_NAME, DEFAULT_SCHEMA_NAME).to_bytes(),
                value: b"null".to_vec(),
            },
            KeyValue {
                key: TableNameKey::new(DEFAULT_CATALOG_NAME, DEFAULT_SCHEMA_NAME, "demo")
                    .to_bytes(),
                value: TableNameValue::new(1024).try_as_raw_value().unwrap(),
            },
        ];
        let backend = MockKvBackendBuilder::default()
            .range_fn(Arc::new(move |req| {
                Ok(RangeResponse {
                    kvs: keys
                        .iter()
                        .filter(|kv| kv.key.starts_with(&req.key))
                        .cloned()
                        .collect(),
                    more: false,
                })
            }))
            .batch_get_fn(Arc::new(|req| {
                assert_eq!(req.keys, [TableInfoKey::new(1024).to_bytes()]);
                Err(mock_unavailable_metadata())
            }))
            .max_txn_ops(128)
            .build()
            .unwrap();
        assert_retryable_scan(Arc::new(backend), &[TABLES]).await;
    }

    #[tokio::test]
    async fn test_tables_reuse_batch_loaded_metadata() {
        use std::collections::HashMap;
        use std::sync::Mutex;

        use common_meta::key::table_info::TableInfoKey;
        use common_meta::key::table_name::TableNameValue;
        use common_meta::key::{MetadataKey, MetadataValue};
        use common_meta::kv_backend::test_util::MockKvBackendBuilder;
        use common_meta::rpc::KeyValue;
        use common_meta::rpc::store::{BatchGetResponse, RangeResponse};

        let mut names = Vec::new();
        let mut infos = HashMap::new();
        for id in [1024, 1025] {
            let name = format!("table_{id}");
            names.push(KeyValue {
                key: TableNameKey::new(DEFAULT_CATALOG_NAME, "scan_test", &name).to_bytes(),
                value: TableNameValue::new(id).try_as_raw_value().unwrap(),
            });
            let info = test_create_table_task(&name, id).table_info;
            infos.insert(
                TableInfoKey::new(id).to_bytes(),
                TableInfoValue::new(info).try_as_raw_value().unwrap(),
            );
        }
        let name_keys = names.iter().map(|kv| kv.key.clone()).collect::<Vec<_>>();
        infos.extend(names.iter().map(|kv| (kv.key.clone(), kv.value.clone())));
        let reads = Arc::new(Mutex::new(Vec::new()));
        let observed = reads.clone();
        let backend = MockKvBackendBuilder::default()
            .range_fn(Arc::new(move |_| {
                Ok(RangeResponse {
                    kvs: names.clone(),
                    more: false,
                })
            }))
            .batch_get_fn(Arc::new(move |req| {
                let mut keys = req.keys;
                keys.sort();
                observed.lock().unwrap().push(keys.clone());
                Ok(BatchGetResponse {
                    kvs: keys
                        .into_iter()
                        .map(|key| KeyValue {
                            value: infos[&key].clone(),
                            key,
                        })
                        .collect(),
                })
            }))
            .max_txn_ops(128)
            .build()
            .unwrap();
        let backend = Arc::new(backend);
        let registry = cache::build_datanode_layered_cache_registry(backend.clone());
        let manager = batch_lookup_manager(backend, Arc::new(registry));
        let ids = [1024, 1025];
        let keys = ids.map(|id| TableInfoKey::new(id).to_bytes()).to_vec();
        for _ in 0..3 {
            let baseline = manager
                .table_metadata_manager
                .table_info_manager()
                .batch_get(&ids)
                .await
                .unwrap();
            assert_eq!(baseline.len(), ids.len());
        }
        assert_eq!(
            std::mem::take(&mut *reads.lock().unwrap()),
            vec![keys.clone(); 3]
        );
        for _ in 0..3 {
            let ids_read: Vec<_> = manager
                .tables(DEFAULT_CATALOG_NAME, "scan_test", None)
                .map_ok(|table| table.table_info().table_id())
                .try_collect()
                .await
                .unwrap();
            assert_eq!(ids_read, ids);
        }
        assert_eq!(std::mem::take(&mut *reads.lock().unwrap()), vec![keys]);
        let targets =
            ids.map(|id| TableName::new(DEFAULT_CATALOG_NAME, "scan_test", format!("table_{id}")));
        for _ in 0..2 {
            let tables = manager.tables_by_names(&targets, None).await.unwrap();
            let resolved = tables
                .into_iter()
                .map(|table| table.unwrap().table_info().table_id())
                .collect::<Vec<_>>();
            assert_eq!(resolved, ids);
        }
        // The scan warmed the info cache. Only the first name lookup reaches KV.
        assert_eq!(*reads.lock().unwrap(), vec![name_keys]);
    }

    #[tokio::test]
    async fn test_shadowed_physical_tables_hidden_from_listings() {
        use common_catalog::consts::{
            SEMANTIC_ENTITIES_TABLE_ID, SEMANTIC_ENTITIES_TABLE_NAME,
            SEMANTIC_RELATIONSHIPS_TABLE_ID, SEMANTIC_RELATIONSHIPS_TABLE_NAME,
        };
        use common_meta::rpc::router::{Region, RegionRoute};
        use datafusion::prelude::{SessionConfig, SessionContext};
        use datatypes::arrow_array::string_array_value_at_index;
        use datatypes::prelude::ConcreteDataType;
        use datatypes::schema::Schema;
        use store_api::storage::RegionId;
        use table::metadata::TableType;
        use table::requests::SEMANTIC_SIGNAL_TYPE;
        use table::table::adapter::DfTableProviderAdapter;

        let backend = Arc::new(MemoryKvBackend::default());
        let manager = build_scan_manager(backend);
        let metadata = manager.table_metadata_manager_ref();
        let catalog = DEFAULT_CATALOG_NAME;
        let public = DEFAULT_SCHEMA_NAME;
        let private = DEFAULT_PRIVATE_SCHEMA_NAME;
        let overlays = [
            (public, NUMBERS_TABLE_NAME, NUMBERS_TABLE_ID),
            (
                private,
                SEMANTIC_ENTITIES_TABLE_NAME,
                SEMANTIC_ENTITIES_TABLE_ID,
            ),
            (
                private,
                SEMANTIC_RELATIONSHIPS_TABLE_NAME,
                SEMANTIC_RELATIONSHIPS_TABLE_ID,
            ),
        ];
        for schema in [public, private] {
            metadata
                .schema_manager()
                .create(SchemaNameKey::new(catalog, schema), None, true)
                .await
                .unwrap();
        }
        for (schema, name, id, value_column, signal) in [
            (public, NUMBERS_TABLE_NAME, 1040, "numbers_value", "log"),
            (
                private,
                SEMANTIC_ENTITIES_TABLE_NAME,
                1041,
                "entities_value",
                "trace",
            ),
            (public, "user_table", 1043, "user_value", "log"),
            (
                private,
                "private_user_table",
                1044,
                "private_value",
                "trace",
            ),
        ] {
            let mut info = test_create_table_task(name, id).table_info;
            info.schema_name = schema.into();
            let mut columns = info.meta.schema.column_schemas().to_vec();
            columns[2].name = value_column.into();
            columns[2].data_type = ConcreteDataType::int32_datatype();
            columns[2].set_inverted_index(true);
            info.meta.schema = Arc::new(Schema::new(columns));
            info.meta
                .options
                .extra_options
                .insert(SEMANTIC_SIGNAL_TYPE.into(), signal.into());
            metadata
                .create_table_metadata(
                    info,
                    TableRouteValue::physical(vec![RegionRoute {
                        region: Region::new_test(RegionId::new(id, 1)),
                        ..Default::default()
                    }]),
                    Default::default(),
                )
                .await
                .unwrap();
        }
        let mut view = test_create_table_task(SEMANTIC_RELATIONSHIPS_TABLE_NAME, 1042).table_info;
        view.schema_name = private.into();
        view.table_type = TableType::View;
        metadata
            .create_view_metadata(
                view,
                vec![],
                Default::default(),
                vec![],
                vec![],
                "SELECT 1".into(),
            )
            .await
            .unwrap();

        let query_ctx = Arc::new(QueryContext::with(catalog, public));
        for (schema, control, control_id) in [
            (public, "user_table", 1043),
            (private, "private_user_table", 1044),
        ] {
            let mut expected = vec![(control.to_string(), control_id, TableType::Base)];
            for (_, name, id) in overlays.iter().filter(|(s, _, _)| *s == schema) {
                let table = manager
                    .table(catalog, schema, name, Some(&query_ctx))
                    .await
                    .unwrap()
                    .unwrap();
                assert_eq!(table.table_info().table_id(), *id);
                assert_eq!(table.table_type(), TableType::Temporary);
                expected.push((name.to_string(), *id, TableType::Temporary));
            }
            expected.sort_unstable_by(|a, b| a.0.cmp(&b.0));
            let mut names = manager
                .table_names(catalog, schema, Some(&query_ctx))
                .await
                .unwrap();
            names.sort_unstable();
            assert_eq!(
                names.iter().collect::<Vec<_>>(),
                expected.iter().map(|(name, _, _)| name).collect::<Vec<_>>()
            );

            let tables: Vec<_> = manager
                .tables(catalog, schema, Some(&query_ctx))
                .try_collect()
                .await
                .unwrap();
            let batches: Vec<_> = manager
                .sequential_table_batches(catalog, schema)
                .try_collect()
                .await
                .unwrap();
            for tables in [tables, batches.into_iter().flatten().collect()] {
                let mut actual: Vec<_> = tables
                    .iter()
                    .map(|table| {
                        let info = table.table_info();
                        (info.name.clone(), info.table_id(), table.table_type())
                    })
                    .collect();
                actual.sort_unstable_by(|a, b| a.0.cmp(&b.0));
                assert_eq!(actual, expected);
            }
        }

        let mut config = SessionConfig::new();
        config.set_extension(query_ctx.clone());
        let session = SessionContext::new_with_config(config);
        for name in [
            "tables",
            "columns",
            "statistics",
            "key_column_usage",
            "table_constraints",
            "table_semantics",
            "partitions",
            "views",
        ] {
            let table = manager
                .table(catalog, INFORMATION_SCHEMA_NAME, name, Some(&query_ctx))
                .await
                .unwrap()
                .unwrap();
            session
                .register_table(
                    format!("listing_{name}"),
                    Arc::new(DfTableProviderAdapter::new(table)),
                )
                .unwrap();
        }
        let read = async |sql: &str| {
            let batches = session.sql(sql).await.unwrap().collect().await.unwrap();
            batches
                .iter()
                .flat_map(|batch| {
                    (0..batch.num_rows()).map(|i| {
                        string_array_value_at_index(batch.column(0), i)
                            .unwrap()
                            .to_owned()
                    })
                })
                .collect::<Vec<_>>()
        };
        let listing = async |name: &str, projection: &str, schema: &str, table: &str| {
            read(&format!("SELECT {projection} FROM listing_{name} WHERE table_schema = '{schema}' AND table_name = '{table}'"))
                .await
        };
        for (schema, name, id) in overlays {
            assert_eq!(
                listing(
                    "tables",
                    "concat(table_type, ':', CAST(table_id AS VARCHAR))",
                    schema,
                    name
                )
                .await,
                [format!("LOCAL TEMPORARY:{id}")]
            );
        }
        for (schema, name, expected) in [
            (public, NUMBERS_TABLE_NAME, &["number:1"][..]),
            (
                private,
                SEMANTIC_ENTITIES_TABLE_NAME,
                &[
                    "observed_at:1",
                    "window_start:2",
                    "window_end:3",
                    "fresh_until:4",
                    "entity_type:5",
                    "entity_id:6",
                    "entity_id_attrs:7",
                    "scope:8",
                    "descriptive:9",
                    "source_tables:10",
                ][..],
            ),
        ] {
            let columns = listing(
                "columns",
                "concat(column_name, ':', CAST(ordinal_position AS VARCHAR))",
                schema,
                name,
            )
            .await;
            // The listing preserves column names and ordinals regardless of row order.
            assert_eq!(columns.len(), expected.len());
            assert!(
                expected
                    .iter()
                    .all(|column| columns.iter().any(|value| value == column))
            );
        }
        for (name, projection, numbers, entities) in [
            (
                "statistics",
                "concat(index_name, ':', column_name)",
                "PRIMARY:number",
                "TIME INDEX:observed_at",
            ),
            (
                "key_column_usage",
                "concat(constraint_name, ':', column_name)",
                "PRIMARY:number",
                "TIME INDEX:observed_at",
            ),
            (
                "table_constraints",
                "constraint_type",
                "PRIMARY KEY",
                "TIME INDEX",
            ),
        ] {
            assert_eq!(
                listing(name, projection, public, NUMBERS_TABLE_NAME).await,
                [numbers],
                "{name}"
            );
            assert_eq!(
                listing(name, projection, private, SEMANTIC_ENTITIES_TABLE_NAME).await,
                [entities],
                "{name}"
            );
        }
        for (schema, name, _) in &overlays[..2] {
            for listing_name in ["table_semantics", "partitions"] {
                assert!(
                    listing(listing_name, "table_name", schema, name)
                        .await
                        .is_empty(),
                    "{listing_name}: {name}"
                );
            }
        }
        let mut partitions =
            read("SELECT concat(table_schema, '.', table_name) FROM listing_partitions").await;
        partitions.sort_unstable();
        assert_eq!(
            partitions,
            ["greptime_private.private_user_table", "public.user_table"]
        );
        assert!(
            listing(
                "views",
                "table_name",
                private,
                SEMANTIC_RELATIONSHIPS_TABLE_NAME
            )
            .await
            .is_empty()
        );

        let (infos, routes) = manager.table_caches().unwrap();
        for id in [1040, 1041, 1042] {
            assert!(!infos.contains_key(&id), "loaded shadowed table info {id}");
            assert!(
                !routes.contains_key(&id),
                "loaded shadowed table route {id}"
            );
        }
    }

    #[tokio::test]
    async fn test_views_scan_yields_incremental_batches() {
        let backend = Arc::new(MemoryKvBackend::default());
        let manager = build_scan_manager(backend);
        let views = manager
            .table(DEFAULT_CATALOG_NAME, INFORMATION_SCHEMA_NAME, "views", None)
            .await
            .unwrap()
            .unwrap();
        let empty: Vec<_> = views
            .scan_to_stream(Default::default())
            .await
            .unwrap()
            .try_collect()
            .await
            .unwrap();
        assert_eq!(empty.len(), 1);
        assert_eq!(empty[0].num_rows(), 0);
        manager
            .table_metadata_manager
            .schema_manager()
            .create(
                SchemaNameKey::new(DEFAULT_CATALOG_NAME, DEFAULT_SCHEMA_NAME),
                None,
                true,
            )
            .await
            .unwrap();
        for id in 1024..1153 {
            let name = format!("view_{id}");
            let mut info = test_create_table_task(&name, id).table_info;
            info.catalog_name = DEFAULT_CATALOG_NAME.into();
            info.schema_name = DEFAULT_SCHEMA_NAME.into();
            info.table_type = table::metadata::TableType::View;
            manager
                .table_metadata_manager
                .create_view_metadata(
                    info,
                    vec![],
                    Default::default(),
                    vec![],
                    vec![],
                    format!("SELECT {id}"),
                )
                .await
                .unwrap();
        }
        let batches: Vec<_> = views
            .scan_to_stream(Default::default())
            .await
            .unwrap()
            .try_collect()
            .await
            .unwrap();
        assert!(batches.len() > 1);
        assert_eq!(
            batches.iter().map(|batch| batch.num_rows()).sum::<usize>(),
            129
        );
        let cache = manager.view_info_cache().unwrap();
        assert!(cache.contains_key(&1024));
        assert!(cache.contains_key(&1152));
    }

    fn metric_table_info(
        table_id: TableId,
        table_name: &str,
        partition_key_indices: Vec<usize>,
    ) -> TableInfo {
        let mut table_info = test_create_table_task(table_name, table_id).table_info;
        table_info.meta.engine = METRIC_ENGINE_NAME.to_string();
        table_info.meta.partition_key_indices = partition_key_indices;
        table_info
    }

    #[tokio::test]
    async fn test_logical_table_uses_cached_physical_table_info() {
        const LOGICAL_TABLE_ID: TableId = 1;
        const PHYSICAL_TABLE_ID: TableId = 2;

        let route = Arc::new(TableRoute::Logical(Arc::new(LogicalTableRouteValue::new(
            PHYSICAL_TABLE_ID,
        ))));
        let route_initializer: Initializer<TableId, Arc<TableRoute>> = Arc::new(move |_| {
            let route = route.clone();
            Box::pin(async move { Ok(Some(route)) })
        });
        let table_route_cache = Arc::new(CacheContainer::new(
            "test_table_route_cache".to_string(),
            FutureCache::new(16),
            route_initializer,
            CacheIdent::table_id_key,
        ));

        let load_count = Arc::new(AtomicUsize::new(0));
        let physical_table_info =
            Arc::new(metric_table_info(PHYSICAL_TABLE_ID, "physical", vec![1]));
        let table_info_initializer: Initializer<TableId, Arc<TableInfo>> = {
            let load_count = load_count.clone();
            let table_info = physical_table_info.clone();
            Arc::new(move |_| {
                load_count.fetch_add(1, Ordering::Relaxed);
                let table_info = table_info.clone();
                Box::pin(async move { Ok(Some(table_info)) })
            })
        };
        let table_info_cache = Arc::new(CacheContainer::new(
            "test_table_info_cache".to_string(),
            FutureCache::new(16),
            table_info_initializer,
            CacheIdent::table_id_key,
        ));

        let mut logical_info = metric_table_info(LOGICAL_TABLE_ID, "logical", vec![]);
        logical_info.meta.options.extra_options.insert(
            LOGICAL_TABLE_METADATA_KEY.to_string(),
            "stale_physical".to_string(),
        );
        let logical_table = DistTable::table(Arc::new(logical_info));
        for _ in 0..2 {
            let table = KvBackendCatalogManager::override_logical_table_with_physical_info(
                &table_route_cache,
                &table_info_cache,
                logical_table.clone(),
            )
            .await
            .unwrap();
            assert_eq!(table.table_info().meta.partition_key_indices, vec![1]);
            assert_eq!(
                table
                    .table_info()
                    .meta
                    .options
                    .extra_options
                    .get(LOGICAL_TABLE_METADATA_KEY)
                    .map(String::as_str),
                Some("physical")
            );
        }
        assert_eq!(load_count.load(Ordering::Relaxed), 1);
    }

    #[tokio::test]
    async fn test_schema_exists_uses_cached_get_and_invalidates() {
        use std::sync::RwLock;

        use common_meta::cache_invalidator::{CacheInvalidator, Context};
        use common_meta::key::schema_name::SchemaName;
        use common_meta::kv_backend::{KvBackend, TxnService};
        use common_meta::rpc::KeyValue;
        use common_meta::rpc::store::{
            BatchDeleteRequest, BatchDeleteResponse, BatchGetRequest, BatchGetResponse,
            BatchPutRequest, BatchPutResponse, DeleteRangeRequest, DeleteRangeResponse, PutRequest,
            PutResponse, RangeRequest, RangeResponse,
        };

        #[derive(Default)]
        struct CountingGetOnlyKv {
            entries: RwLock<HashMap<Vec<u8>, Vec<u8>>>,
            get_count: AtomicUsize,
        }

        impl TxnService for CountingGetOnlyKv {
            type Error = common_meta::error::Error;
        }

        #[async_trait::async_trait]
        impl KvBackend for CountingGetOnlyKv {
            fn name(&self) -> &str {
                "CountingGetOnlyKv"
            }

            fn as_any(&self) -> &dyn Any {
                self
            }

            async fn range(
                &self,
                _req: RangeRequest,
            ) -> std::result::Result<RangeResponse, Self::Error> {
                unreachable!("schema_exists must use cached get, not uncached range")
            }

            async fn get(&self, key: &[u8]) -> std::result::Result<Option<KeyValue>, Self::Error> {
                self.get_count.fetch_add(1, Ordering::SeqCst);
                Ok(self.entries.read().unwrap().get(key).map(|value| KeyValue {
                    key: key.to_vec(),
                    value: value.clone(),
                }))
            }

            async fn put(&self, req: PutRequest) -> std::result::Result<PutResponse, Self::Error> {
                self.entries.write().unwrap().insert(req.key, req.value);
                Ok(PutResponse { prev_kv: None })
            }

            async fn batch_put(
                &self,
                _req: BatchPutRequest,
            ) -> std::result::Result<BatchPutResponse, Self::Error> {
                unimplemented!()
            }

            async fn batch_get(
                &self,
                _req: BatchGetRequest,
            ) -> std::result::Result<BatchGetResponse, Self::Error> {
                unimplemented!()
            }

            async fn delete_range(
                &self,
                _req: DeleteRangeRequest,
            ) -> std::result::Result<DeleteRangeResponse, Self::Error> {
                unimplemented!()
            }

            async fn batch_delete(
                &self,
                _req: BatchDeleteRequest,
            ) -> std::result::Result<BatchDeleteResponse, Self::Error> {
                unimplemented!()
            }
        }

        let inner = Arc::new(CountingGetOnlyKv::default());
        let public_key = SchemaNameKey::new(DEFAULT_CATALOG_NAME, DEFAULT_SCHEMA_NAME).to_bytes();
        // Store legacy `b"null"` bytes to ensure existence checks do not fail JSON decoding.
        inner
            .entries
            .write()
            .unwrap()
            .insert(public_key.clone(), b"null".to_vec());

        let cached_kv =
            Arc::new(crate::kvbackend::CachedKvBackendBuilder::new(inner.clone()).build());
        let registry = cache::build_datanode_layered_cache_registry(cached_kv.clone());
        let manager = batch_lookup_manager(cached_kv.clone(), Arc::new(registry));

        // 1. System schemas short-circuit without touching KV.
        assert!(
            manager
                .schema_exists(DEFAULT_CATALOG_NAME, INFORMATION_SCHEMA_NAME, None)
                .await
                .unwrap()
        );
        assert_eq!(inner.get_count.load(Ordering::SeqCst), 0);

        // 2. Cold miss performs 1 remote `get`; warm hits perform 0 remote `get`s.
        for _ in 0..5 {
            assert!(
                manager
                    .schema_exists(DEFAULT_CATALOG_NAME, DEFAULT_SCHEMA_NAME, None)
                    .await
                    .unwrap()
            );
        }
        assert_eq!(inner.get_count.load(Ordering::SeqCst), 1);

        // 3. Missing schemas are not negative-cached, so creation becomes visible immediately.
        let analytics_key = SchemaNameKey::new(DEFAULT_CATALOG_NAME, "analytics").to_bytes();
        assert!(
            !manager
                .schema_exists(DEFAULT_CATALOG_NAME, "analytics", None)
                .await
                .unwrap()
        );
        assert_eq!(inner.get_count.load(Ordering::SeqCst), 2);
        inner
            .entries
            .write()
            .unwrap()
            .insert(analytics_key, br#"{}"#.to_vec());
        assert!(
            manager
                .schema_exists(DEFAULT_CATALOG_NAME, "analytics", None)
                .await
                .unwrap()
        );
        assert_eq!(inner.get_count.load(Ordering::SeqCst), 3);

        // 4. SchemaName invalidation evicts dropped schemas from `CachedKvBackend`.
        inner.entries.write().unwrap().remove(&public_key);
        CacheInvalidator::invalidate(
            cached_kv.as_ref(),
            &Context::default(),
            &[CacheIdent::SchemaName(SchemaName {
                catalog_name: DEFAULT_CATALOG_NAME.to_string(),
                schema_name: DEFAULT_SCHEMA_NAME.to_string(),
            })],
        )
        .await
        .unwrap();
        assert!(
            !manager
                .schema_exists(DEFAULT_CATALOG_NAME, DEFAULT_SCHEMA_NAME, None)
                .await
                .unwrap()
        );
        assert_eq!(inner.get_count.load(Ordering::SeqCst), 4);
    }
}
