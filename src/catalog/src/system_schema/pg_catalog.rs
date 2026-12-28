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

use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, RwLock, Weak};

use arrow::array::{Array, Int32Array, StringArray};
use arrow::record_batch::RecordBatch;
use arrow_schema::SchemaRef;
use async_stream::try_stream;
use async_trait::async_trait;
use common_catalog::consts::{DEFAULT_CATALOG_NAME, PG_CATALOG_NAME, PG_CATALOG_TABLE_ID_START};
use common_error::ext::BoxedError;
use common_recordbatch::SendableRecordBatchStream;
use common_recordbatch::adapter::RecordBatchStreamAdapter;
use common_telemetry::warn;
use datafusion::datasource::TableType;
use datafusion::error::{DataFusionError, Result as DfResult};
use datafusion::execution::{SendableRecordBatchStream as DfStream, TaskContext};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter as DfRecordBatchStreamAdapter;
use datafusion_pg_catalog::pg_catalog::catalog_info::CatalogInfo;
use datafusion_pg_catalog::pg_catalog::context::EmptyContextProvider;
use datafusion_pg_catalog::pg_catalog::{
    PG_CATALOG_TABLES, PgCatalogSchemaProvider, PgCatalogStaticTables, PgCatalogTable,
};
use futures::{Stream, TryStreamExt};
use session::context::QueryContextRef;
use snafu::{OptionExt, ResultExt};
use store_api::storage::ScanRequest;
use table::TableRef;
use table::metadata::{FilterPushDownType, TableId, TableInfo};

use crate::error::{InternalSnafu, ProjectSchemaSnafu, Result, UpgradeWeakCatalogManagerRefSnafu};
use crate::system_schema::visibility::{
    MetadataObject, RowVisibility, bind_caller_scan, project_listing,
};
use crate::system_schema::{
    SystemSchemaProvider, SystemSchemaProviderInner, SystemTable, SystemTableRef,
};
use crate::{CatalogManager, CatalogManagerRef};

const PG_ATTRIBUTE: &str = "pg_attribute";
const PG_CLASS: &str = "pg_class";
const PG_DATABASE: &str = "pg_database";
const PG_NAMESPACE: &str = "pg_namespace";
const PG_TABLES: &str = "pg_tables";

/// Whether the normalized name exactly matches a table provided by `pg_catalog`.
pub fn is_pg_catalog_table(name: &str) -> bool {
    PG_CATALOG_TABLES.contains(&name)
}

/// Whether the table enumerates catalog objects visible to the executing caller.
pub fn is_caller_filtered_table(name: &str) -> bool {
    matches!(
        name,
        PG_ATTRIBUTE | PG_CLASS | PG_DATABASE | PG_NAMESPACE | PG_TABLES
    )
}

/// [`PGCatalogProvider`] is the provider for a schema named `pg_catalog`, it is not a catalog.
pub struct PGCatalogProvider {
    catalog_name: String,
    catalog_manager: Weak<dyn CatalogManager>,
    static_tables: Arc<PgCatalogStaticTables>,
    inner: PgCatalogSchemaProvider<EmptyCatalogInfo, EmptyContextProvider>,
    oid_registry: Arc<PgOidRegistry>,
    tables: HashMap<String, TableRef>,
    table_ids: HashMap<&'static str, u32>,
}

impl SystemSchemaProvider for PGCatalogProvider {
    fn tables(&self) -> &HashMap<String, TableRef> {
        assert!(!self.tables.is_empty());

        &self.tables
    }
}

impl PGCatalogProvider {
    /// Builds the PostgreSQL compatibility schema for a GreptimeDB catalog.
    pub fn new(catalog_name: String, catalog_manager: Weak<dyn CatalogManager>) -> Self {
        // safe to expect/unwrap because it contains only schema read, this can
        // be ensured by sqlness tests
        let static_tables =
            Arc::new(PgCatalogStaticTables::try_new().expect("Failed to initialize static tables"));
        let inner = PgCatalogSchemaProvider::try_new(
            EmptyCatalogInfo,
            static_tables.clone(),
            EmptyContextProvider,
        )
        .expect("Failed to initialize PgCatalogSchemaProvider");

        let table_ids: HashMap<_, _> = (PG_CATALOG_TABLE_ID_START..)
            .zip(PG_CATALOG_TABLES.iter())
            .map(|(id, name)| (*name, id))
            .collect();

        let mut provider = Self {
            catalog_name,
            catalog_manager,
            static_tables,
            inner,
            oid_registry: Arc::new(PgOidRegistry::new()),
            tables: HashMap::new(),
            table_ids,
        };
        provider.build_tables();
        provider
    }

    fn build_tables(&mut self) {
        for name in PG_CATALOG_TABLES {
            if let Some(table) = self.build_table_with_ctx(name, None) {
                self.tables.insert(name.to_string(), table);
            }
        }
    }

    /// Direct scans use the resolving caller. SQL scans always use the execution context.
    pub fn table_for_query(
        &self,
        name: &str,
        query_ctx: Option<QueryContextRef>,
    ) -> Option<TableRef> {
        let shared = self.tables.get(name)?;
        if query_ctx.is_some() && is_caller_filtered_table(name) {
            self.build_table_with_ctx(name, query_ctx)
        } else {
            Some(shared.clone())
        }
    }

    fn build_table_with_ctx(
        &self,
        name: &str,
        query_ctx: Option<QueryContextRef>,
    ) -> Option<TableRef> {
        let base_table = SystemSchemaProviderInner::build_table(self, name)?;
        if !is_caller_filtered_table(name) {
            return Some(base_table);
        }

        let (&name, _) = self.table_ids.get_key_value(name)?;
        let arrow_schema = base_table.schema().arrow_schema().clone();
        let catalog_manager = self.catalog_manager.clone();
        let catalog_name = self.catalog_name.clone();
        let static_tables = self.static_tables.clone();
        let oid_registry = self.oid_registry.clone();
        Some(bind_caller_scan(
            base_table,
            query_ctx,
            FilterPushDownType::Unsupported,
            move |ctx, mut request| {
                let manager = catalog_manager
                    .upgrade()
                    .context(UpgradeWeakCatalogManagerRefSnafu)?;
                let visibility = RowVisibility::for_scan(
                    manager.as_ref(),
                    ctx.as_ref(),
                    &catalog_name,
                    PG_CATALOG_NAME,
                )?;
                let projection = request.projection.take();
                let stream = scan_caller_filtered_table(
                    name,
                    manager,
                    catalog_name.clone(),
                    visibility,
                    static_tables.clone(),
                    oid_registry.clone(),
                );
                let rows = RecordBatchStreamAdapter::try_new(Box::pin(
                    DfRecordBatchStreamAdapter::new(arrow_schema.clone(), stream),
                ))
                .map_err(BoxedError::new)
                .context(InternalSnafu)?;
                project_listing(Box::pin(rows), projection)
            },
        ))
    }
}

impl SystemSchemaProviderInner for PGCatalogProvider {
    fn schema_name() -> &'static str {
        PG_CATALOG_NAME
    }

    fn system_table(&self, name: &str) -> Option<SystemTableRef> {
        if let Some((table_name, table_id)) = self.table_ids.get_key_value(name) {
            let table = self.inner.build_table_by_name(name).expect(name);

            if let Some(table) = table {
                if let Ok(system_table) = DFTableProviderAsSystemTable::try_new(
                    *table_id,
                    table_name,
                    table::metadata::TableType::Temporary,
                    table,
                ) {
                    Some(Arc::new(system_table))
                } else {
                    warn!("failed to create pg_catalog system table {}", name);
                    None
                }
            } else {
                None
            }
        } else {
            None
        }
    }

    fn catalog_name(&self) -> &str {
        &self.catalog_name
    }
}

// Static pg_type and pg_proc rows reference the canonical pg_catalog namespace.
const PG_CATALOG_NAMESPACE_OID: i32 = 11;
const FIRST_NORMAL_OID: u32 = 16384;

#[derive(Hash, PartialEq, Eq)]
enum PgOidKey {
    Catalog(String),
    Schema(String, String),
    Table(String, String, String),
}

/// A caller's partial listing cannot establish that an object was dropped.
/// Keep assignments for the lifetime of this provider, across all callers.
struct PgOidRegistry {
    next_oid: AtomicU32,
    oids: RwLock<HashMap<PgOidKey, i32>>,
}

impl PgOidRegistry {
    fn new() -> Self {
        Self {
            next_oid: AtomicU32::new(FIRST_NORMAL_OID),
            oids: RwLock::new(HashMap::new()),
        }
    }

    fn catalog_oid(&self, catalog: &str) -> i32 {
        self.resolve(PgOidKey::Catalog(catalog.to_string()))
    }

    fn schema_oid(&self, catalog: &str, schema: &str) -> i32 {
        if schema == PG_CATALOG_NAME {
            PG_CATALOG_NAMESPACE_OID
        } else {
            self.resolve(PgOidKey::Schema(catalog.to_string(), schema.to_string()))
        }
    }

    fn table_oid(&self, catalog: &str, schema: &str, table: &str) -> i32 {
        self.resolve(PgOidKey::Table(
            catalog.to_string(),
            schema.to_string(),
            table.to_string(),
        ))
    }

    fn resolve(&self, key: PgOidKey) -> i32 {
        if let Some(&oid) = self
            .oids
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .get(&key)
        {
            return oid;
        }
        let mut oids = self.oids.write().unwrap_or_else(|e| e.into_inner());
        *oids
            .entry(key)
            .or_insert_with(|| self.next_oid.fetch_add(1, Ordering::Relaxed) as i32)
    }
}

async fn visible_catalogs(
    manager: &dyn CatalogManager,
    provider_catalog: &str,
    visibility: &RowVisibility,
) -> Result<Vec<String>> {
    let can_access = |catalog: &str| -> Result<bool> {
        let Some(ctx) = visibility.caller_context() else {
            return Ok(true);
        };
        Ok(catalog == ctx.current_catalog()
            || visibility.is_visible(MetadataObject::Schema {
                catalog,
                schema: PG_CATALOG_NAME,
            })?)
    };
    if !can_access(provider_catalog)? {
        return Ok(Vec::new());
    }
    if provider_catalog != DEFAULT_CATALOG_NAME {
        return Ok(vec![provider_catalog.to_string()]);
    }
    let catalogs = manager.catalog_names().await?;
    if visibility.caller_context().is_none() {
        return Ok(catalogs);
    }
    let mut visible = Vec::new();
    for catalog in catalogs {
        if can_access(&catalog)? {
            visible.push(catalog);
        }
    }
    Ok(visible)
}

async fn visible_namespaces(
    manager: &dyn CatalogManager,
    catalog: &str,
    visibility: &RowVisibility,
) -> Result<Vec<String>> {
    let mut visible = Vec::new();
    // Keep the PostgreSQL channel's virtual pg_catalog out of pg_namespace.
    for schema in manager.schema_names(catalog, None).await? {
        if visibility.is_visible(MetadataObject::Schema {
            catalog,
            schema: &schema,
        })? || has_visible_table(manager, catalog, &schema, visibility).await?
        {
            visible.push(schema);
        }
    }
    Ok(visible)
}

async fn has_visible_table(
    manager: &dyn CatalogManager,
    catalog: &str,
    schema: &str,
    visibility: &RowVisibility,
) -> Result<bool> {
    let mut tables = manager.tables(catalog, schema, None);
    while let Some(table) = tables.try_next().await? {
        let info = table.table_info();
        if visibility.is_visible(MetadataObject::table(catalog, schema, &info))? {
            return Ok(true);
        }
    }
    Ok(false)
}

async fn visible_table_names(
    manager: &dyn CatalogManager,
    catalog: &str,
    schema: &str,
    visibility: &RowVisibility,
) -> Result<Vec<String>> {
    if visibility.caller_context().is_none() {
        return manager.table_names(catalog, schema, None).await;
    }

    let mut names = Vec::new();
    visit_visible_tables(manager, catalog, schema, visibility, |info| {
        names.push(info.name.clone());
    })
    .await?;
    Ok(names)
}

async fn visit_visible_tables(
    manager: &dyn CatalogManager,
    catalog: &str,
    schema: &str,
    visibility: &RowVisibility,
    mut visit: impl FnMut(&TableInfo),
) -> Result<()> {
    let mut tables = manager.tables(catalog, schema, None);
    while let Some(table) = tables.try_next().await? {
        let info = table.table_info();
        if visibility.is_visible(MetadataObject::table(catalog, schema, &info))? {
            visit(&info);
        }
    }
    Ok(())
}

/// The shared provider must never be able to enumerate live catalog metadata.
#[derive(Clone, Debug)]
struct EmptyCatalogInfo;

#[async_trait]
impl CatalogInfo for EmptyCatalogInfo {
    async fn catalog_names(&self) -> DfResult<Vec<String>> {
        Ok(Vec::new())
    }

    async fn schema_names(&self, _: &str) -> DfResult<Option<Vec<String>>> {
        Ok(None)
    }

    async fn table_names(&self, _: &str, _: &str) -> DfResult<Option<Vec<String>>> {
        Ok(None)
    }

    async fn table_schema(&self, _: &str, _: &str, _: &str) -> DfResult<Option<SchemaRef>> {
        Ok(None)
    }

    async fn table_type(&self, _: &str, _: &str, _: &str) -> DfResult<Option<TableType>> {
        Ok(None)
    }
}

type VisibleTableNamesSnapshot = BTreeMap<String, BTreeMap<String, Vec<String>>>;

/// pg_tables needs only names across schemas. pg_class and pg_attribute
/// index one schema at a time to look up each table without more I/O.
#[derive(Clone, Debug)]
enum CatalogSnapshot {
    CatalogsOnly(Vec<String>),
    CatalogSchemas {
        catalog: String,
        schemas: Vec<String>,
    },
    SingleSchema {
        catalog: String,
        schema: String,
        tables: Arc<BTreeMap<String, (SchemaRef, TableType)>>,
    },
    VisibleTableNames(Arc<VisibleTableNamesSnapshot>),
}

impl CatalogSnapshot {
    fn table(&self, catalog: &str, schema: &str, table: &str) -> Option<&(SchemaRef, TableType)> {
        match self {
            Self::SingleSchema {
                catalog: c,
                schema: s,
                tables,
            } if c == catalog && s == schema => tables.get(table),
            _ => None,
        }
    }
}

#[async_trait]
impl CatalogInfo for CatalogSnapshot {
    async fn catalog_names(&self) -> DfResult<Vec<String>> {
        Ok(match self {
            Self::CatalogsOnly(catalogs) => catalogs.clone(),
            Self::CatalogSchemas { catalog, .. } | Self::SingleSchema { catalog, .. } => {
                vec![catalog.clone()]
            }
            Self::VisibleTableNames(names) => names.keys().cloned().collect(),
        })
    }

    async fn schema_names(&self, catalog: &str) -> DfResult<Option<Vec<String>>> {
        Ok(match self {
            Self::CatalogSchemas {
                catalog: c,
                schemas,
            } if c == catalog => Some(schemas.clone()),
            Self::SingleSchema {
                catalog: c, schema, ..
            } if c == catalog => Some(vec![schema.clone()]),
            Self::VisibleTableNames(names) => names
                .get(catalog)
                .map(|schemas| schemas.keys().cloned().collect()),
            _ => None,
        })
    }

    async fn table_names(&self, catalog: &str, schema: &str) -> DfResult<Option<Vec<String>>> {
        Ok(match self {
            Self::SingleSchema {
                catalog: c,
                schema: s,
                tables,
            } if c == catalog && s == schema => Some(tables.keys().cloned().collect()),
            Self::VisibleTableNames(names) => names
                .get(catalog)
                .and_then(|schemas| schemas.get(schema))
                .cloned(),
            _ => None,
        })
    }

    async fn table_schema(
        &self,
        catalog: &str,
        schema: &str,
        table: &str,
    ) -> DfResult<Option<SchemaRef>> {
        Ok(self
            .table(catalog, schema, table)
            .map(|(schema, _)| schema.clone()))
    }

    async fn table_type(
        &self,
        catalog: &str,
        schema: &str,
        table: &str,
    ) -> DfResult<Option<TableType>> {
        Ok(self
            .table(catalog, schema, table)
            .map(|(_, table_type)| *table_type))
    }
}

fn execute_dynamic(
    provider: &PgCatalogSchemaProvider<CatalogSnapshot, EmptyContextProvider>,
    name: &str,
    task: &Arc<TaskContext>,
) -> DfResult<DfStream> {
    let Some(PgCatalogTable::Dynamic(table)) = provider.build_table_by_name(name)? else {
        return Err(DataFusionError::Internal(format!(
            "Expected dynamic pg_catalog table {name}"
        )));
    };
    // This provider can only read the already authorized, in-memory snapshot.
    Ok(table.execute(task.clone()))
}

fn column<'a, T: Array + 'static>(batch: &'a RecordBatch, name: &str) -> DfResult<&'a T> {
    batch
        .column_by_name(name)
        .and_then(|column| column.as_any().downcast_ref::<T>())
        .filter(|column| column.null_count() == 0)
        .ok_or_else(|| DataFusionError::Internal(format!("Invalid pg_catalog column {name}")))
}

fn named_oids(
    batch: &RecordBatch,
    name: &str,
    resolve: impl Fn(&str) -> i32,
) -> DfResult<Int32Array> {
    let names = column::<StringArray>(batch, name)?;
    Ok(Int32Array::from_iter_values(
        (0..batch.num_rows()).map(|i| resolve(names.value(i))),
    ))
}

fn replace_oids<const N: usize>(
    batch: RecordBatch,
    replacements: [(&str, Int32Array); N],
) -> DfResult<RecordBatch> {
    // Reuse the original fields, including pg.oid_alias metadata.
    let (schema, mut columns, _) = batch.into_parts();
    for (name, values) in replacements {
        columns[schema.index_of(name)?] = Arc::new(values);
    }
    Ok(RecordBatch::try_new(schema, columns)?)
}

fn remap_attributes(
    batch: RecordBatch,
    local_to_global: &HashMap<i32, i32>,
) -> DfResult<RecordBatch> {
    let local_ids = column::<Int32Array>(&batch, "attrelid")?;
    let mut ids = Vec::with_capacity(batch.num_rows());
    for local_id in local_ids.values() {
        ids.push(*local_to_global.get(local_id).ok_or_else(|| {
            DataFusionError::Internal(format!("Missing pg_class OID for attrelid {local_id}"))
        })?);
    }
    replace_oids(batch, [("attrelid", Int32Array::from(ids))])
}

fn scan_caller_filtered_table(
    name: &'static str,
    manager: CatalogManagerRef,
    provider_catalog: String,
    visibility: RowVisibility,
    static_tables: Arc<PgCatalogStaticTables>,
    oid_registry: Arc<PgOidRegistry>,
) -> impl Stream<Item = DfResult<RecordBatch>> {
    try_stream! {
        let manager = manager.as_ref();
        let catalogs = visible_catalogs(manager, &provider_catalog, &visibility).await?;
        // pg_database would otherwise synthesize a "postgres" row even on a denied scan.
        if catalogs.is_empty() {
            return;
        }
        let task = Arc::new(TaskContext::default());
        let local_provider = |snapshot| {
            PgCatalogSchemaProvider::try_new(snapshot, static_tables.clone(), EmptyContextProvider)
        };
        if name == PG_DATABASE {
            let provider = local_provider(CatalogSnapshot::CatalogsOnly(catalogs))?;
            let mut rows = execute_dynamic(&provider, PG_DATABASE, &task)?;
            while let Some(batch) = rows.try_next().await? {
                let oids = named_oids(&batch, "datname", |db| oid_registry.catalog_oid(db))?;
                yield replace_oids(batch, [("oid", oids)])?;
            }
            return;
        }

        let mut names = VisibleTableNamesSnapshot::new();
        for catalog in catalogs {
            if name == PG_NAMESPACE {
                let schemas = visible_namespaces(manager, &catalog, &visibility).await?;
                if schemas.is_empty() {
                    continue;
                }
                let provider = local_provider(CatalogSnapshot::CatalogSchemas {
                    catalog: catalog.clone(),
                    schemas,
                })?;
                let mut rows = execute_dynamic(&provider, PG_NAMESPACE, &task)?;
                while let Some(batch) = rows.try_next().await? {
                    let oids = named_oids(&batch, "nspname", |s| oid_registry.schema_oid(&catalog, s))?;
                    yield replace_oids(batch, [("oid", oids)])?;
                }
                continue;
            }

            for schema in manager.schema_names(&catalog, None).await? {
                if name == PG_TABLES {
                    let tables = visible_table_names(manager, &catalog, &schema, &visibility).await?;
                    if !tables.is_empty() {
                        names.entry(catalog.clone()).or_default().insert(schema, tables);
                    }
                    continue;
                }

                let mut tables = BTreeMap::new();
                visit_visible_tables(manager, &catalog, &schema, &visibility, |info| {
                    tables.insert(
                        info.name.clone(),
                        (info.meta.schema.arrow_schema().clone(), info.table_type.into()),
                    );
                }).await?;
                if tables.is_empty() {
                    continue;
                }
                let schema_oid = (name == PG_CLASS).then(|| oid_registry.schema_oid(&catalog, &schema));
                let provider = local_provider(CatalogSnapshot::SingleSchema {
                    catalog: catalog.clone(),
                    schema: schema.clone(),
                    tables: Arc::new(tables),
                })?;
                // pg_attribute only reports attrelid. Read pg_class on the same private
                // provider to map its actual relation OIDs, independent of allocation order.
                let mut local_to_global = HashMap::new();
                let mut classes = execute_dynamic(&provider, PG_CLASS, &task)?;
                while let Some(batch) = classes.try_next().await? {
                    let oids = named_oids(&batch, "relname", |table| {
                        oid_registry.table_oid(&catalog, &schema, table)
                    })?;
                    if let Some(schema_oid) = schema_oid {
                        let namespaces = Int32Array::from_value(schema_oid, batch.num_rows());
                        yield replace_oids(batch, [
                            ("oid", oids.clone()),
                            ("relnamespace", namespaces),
                            ("relfilenode", oids),
                        ])?;
                    } else {
                        let local = column::<Int32Array>(&batch, "oid")?;
                        local_to_global.extend(local.values().iter().zip(oids.values()));
                    }
                }
                if name == PG_ATTRIBUTE {
                    let mut rows = execute_dynamic(&provider, PG_ATTRIBUTE, &task)?;
                    while let Some(batch) = rows.try_next().await? {
                        yield remap_attributes(batch, &local_to_global)?;
                    }
                }
            }
        }

        if !names.is_empty() {
            let provider = local_provider(CatalogSnapshot::VisibleTableNames(Arc::new(names)))?;
            let mut rows = execute_dynamic(&provider, PG_TABLES, &task)?;
            while let Some(batch) = rows.try_next().await? {
                yield batch;
            }
        }
    }
}

struct DFTableProviderAsSystemTable {
    pub table_id: TableId,
    pub table_name: &'static str,
    pub table_type: table::metadata::TableType,
    pub schema: Arc<datatypes::schema::Schema>,
    pub table_provider: PgCatalogTable,
}

impl DFTableProviderAsSystemTable {
    pub fn try_new(
        table_id: TableId,
        table_name: &'static str,
        table_type: table::metadata::TableType,
        table_provider: PgCatalogTable,
    ) -> Result<Self> {
        let arrow_schema = table_provider.schema();
        let schema = Arc::new(arrow_schema.try_into().context(ProjectSchemaSnafu)?);
        Ok(Self {
            table_id,
            table_name,
            table_type,
            schema,
            table_provider,
        })
    }
}

impl SystemTable for DFTableProviderAsSystemTable {
    fn table_id(&self) -> TableId {
        self.table_id
    }

    fn table_name(&self) -> &'static str {
        self.table_name
    }

    fn schema(&self) -> Arc<datatypes::schema::Schema> {
        self.schema.clone()
    }

    fn table_type(&self) -> table::metadata::TableType {
        self.table_type
    }

    fn to_stream(&self, _request: ScanRequest) -> Result<SendableRecordBatchStream> {
        match &self.table_provider {
            PgCatalogTable::Static(table) => {
                let schema = self.schema.arrow_schema().clone();
                let data = table
                    .data()
                    .iter()
                    .map(|rb| Ok(rb.clone()))
                    .collect::<Vec<_>>();
                let stream = Box::pin(DfRecordBatchStreamAdapter::new(
                    schema,
                    futures::stream::iter(data),
                ));
                Ok(Box::pin(
                    RecordBatchStreamAdapter::try_new(stream)
                        .map_err(BoxedError::new)
                        .context(InternalSnafu)?,
                ))
            }

            PgCatalogTable::Dynamic(table) => {
                let stream = table.execute(Arc::new(TaskContext::default()));
                Ok(Box::pin(
                    RecordBatchStreamAdapter::try_new(stream)
                        .map_err(BoxedError::new)
                        .context(InternalSnafu)?,
                ))
            }

            PgCatalogTable::Empty(_) => {
                let schema = self.schema.arrow_schema().clone();
                let stream = Box::pin(DfRecordBatchStreamAdapter::new(
                    schema,
                    futures::stream::iter(vec![]),
                ));
                Ok(Box::pin(
                    RecordBatchStreamAdapter::try_new(stream)
                        .map_err(BoxedError::new)
                        .context(InternalSnafu)?,
                ))
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashSet;

    use arrow::compute::concat_batches;
    use common_catalog::consts::{
        DEFAULT_PRIVATE_SCHEMA_NAME, DEFAULT_SCHEMA_NAME, INFORMATION_SCHEMA_NAME,
    };
    use common_error::ext::ErrorExt;
    use common_meta::ddl::test_util::create_table::test_create_table_task;
    use common_meta::key::catalog_name::CatalogNameKey;
    use common_meta::key::schema_name::SchemaNameKey;
    use common_meta::key::table_route::TableRouteValue;
    use common_meta::kv_backend::memory::MemoryKvBackend;
    use datafusion::prelude::{SessionConfig, SessionContext};
    use datafusion_pg_catalog::pg_catalog::oid_field::{OID_ALIAS_KEY, kind};
    use datatypes::schema::Schema;
    use session::context::{Channel, QueryContext};
    use store_api::metric_engine_consts::{
        LOGICAL_TABLE_METADATA_KEY, METRIC_ENGINE_NAME, PHYSICAL_TABLE_METADATA_KEY,
    };
    use table::table::adapter::DfTableProviderAdapter;

    use super::*;
    use crate::error::Error;
    use crate::information_schema::NoopInformationExtension;
    use crate::kvbackend::{KvBackendCatalogManager, KvBackendCatalogManagerBuilder};
    use crate::system_schema::visibility::MetadataVisibilityProvider;

    const OTHER: &str = "other_catalog";
    const TA_ID: TableId = 1024;
    const LISTINGS: [&str; 5] = [PG_DATABASE, PG_NAMESPACE, PG_CLASS, PG_ATTRIBUTE, PG_TABLES];

    fn caller(user: &str) -> QueryContext {
        let catalog = if user == "other" {
            OTHER
        } else {
            DEFAULT_CATALOG_NAME
        };
        let mut ctx = QueryContext::with_channel(catalog, DEFAULT_SCHEMA_NAME, Channel::Postgres);
        ctx.set_extension("test_user", user);
        ctx
    }

    struct TestVisibility;

    impl MetadataVisibilityProvider for TestVisibility {
        fn is_visible(
            &self,
            ctx: &QueryContext,
            object: MetadataObject<'_>,
        ) -> std::result::Result<bool, BoxedError> {
            let user = ctx.extension("test_user").unwrap();
            Ok(match object {
                MetadataObject::Schema { catalog, schema } => {
                    user == "admin"
                        || (catalog == ctx.current_catalog()
                            && match user {
                                "a" => matches!(schema, "db_a" | "public"),
                                "b" => schema == "db_b",
                                "system" => matches!(
                                    schema,
                                    INFORMATION_SCHEMA_NAME
                                        | DEFAULT_PRIVATE_SCHEMA_NAME
                                        | PG_CATALOG_NAME
                                ),
                                "other" => schema == "public",
                                // Table-only and resource-only callers have no schema grants.
                                _ => false,
                            })
                }
                MetadataObject::Table {
                    catalog,
                    schema,
                    table,
                    is_physical_metric_table,
                    is_system_object,
                } => {
                    assert_eq!(is_physical_metric_table, table == "physical_m");
                    assert_eq!(
                        is_system_object,
                        matches!(
                            schema,
                            INFORMATION_SCHEMA_NAME | DEFAULT_PRIVATE_SCHEMA_NAME | PG_CATALOG_NAME
                        )
                    );
                    if user == "failing_table" {
                        return Err(BoxedError::new(common_error::ext::PlainError::new(
                            "table visibility failed".into(),
                            common_error::status_code::StatusCode::Unexpected,
                        )));
                    }
                    if user == "admin" {
                        true
                    } else if user == "resource" {
                        catalog == ctx.current_catalog()
                            && is_system_object
                            && schema == DEFAULT_PRIVATE_SCHEMA_NAME
                            && table == "private_table"
                    } else if catalog != ctx.current_catalog() || is_physical_metric_table {
                        false
                    } else if is_system_object {
                        user == "system"
                            && matches!(
                                table,
                                "tables" | "semantic_entities" | "private_table" | PG_CLASS
                            )
                    } else {
                        matches!(
                            (user, schema, table),
                            ("a", "db_a", "ta")
                                | ("table_only", "db_a", "ta")
                                | ("a", "public", "logical_m" | "physical_m")
                                | ("b", "db_b", "tb")
                                | ("other", "public", "other_t")
                        )
                    }
                }
                MetadataObject::Resource { .. } => panic!("unexpected resource"),
            })
        }
    }

    async fn seeded_manager() -> Arc<KvBackendCatalogManager> {
        let backend = Arc::new(MemoryKvBackend::default());
        let registry = cache::build_datanode_layered_cache_registry(backend.clone());
        let manager = KvBackendCatalogManagerBuilder::new(
            Arc::new(NoopInformationExtension),
            backend,
            Arc::new(registry),
        )
        .build();
        let metadata = manager.table_metadata_manager_ref();
        for catalog in [DEFAULT_CATALOG_NAME, OTHER] {
            metadata
                .catalog_manager()
                .create(CatalogNameKey::new(catalog), false)
                .await
                .unwrap();
        }
        const PHYSICAL: u32 = 1027;
        for (catalog, schema, name, id) in [
            (DEFAULT_CATALOG_NAME, "db_a", "ta", TA_ID),
            (DEFAULT_CATALOG_NAME, "db_a", "hidden", 1025),
            (DEFAULT_CATALOG_NAME, "db_b", "tb", 1026),
            (DEFAULT_CATALOG_NAME, "public", "physical_m", PHYSICAL),
            (DEFAULT_CATALOG_NAME, "public", "logical_m", 1028),
            (
                DEFAULT_CATALOG_NAME,
                DEFAULT_PRIVATE_SCHEMA_NAME,
                "private_table",
                1029,
            ),
            (
                DEFAULT_CATALOG_NAME,
                DEFAULT_PRIVATE_SCHEMA_NAME,
                "semantic_entities",
                1030,
            ),
            (OTHER, "public", "other_t", 1031),
        ] {
            metadata
                .schema_manager()
                .create(SchemaNameKey::new(catalog, schema), None, true)
                .await
                .unwrap();
            let mut info = test_create_table_task(name, id).table_info;
            info.catalog_name = catalog.into();
            info.schema_name = schema.into();
            let mut columns = info.meta.schema.column_schemas().to_vec();
            columns[2].name = format!("{name}_value");
            info.meta.schema = Arc::new(Schema::new(columns));
            let mut route = TableRouteValue::physical(vec![]);
            if matches!(name, "physical_m" | "logical_m") {
                info.meta.engine = METRIC_ENGINE_NAME.into();
                let options = &mut info.meta.options.extra_options;
                if name == "physical_m" {
                    options.insert(PHYSICAL_TABLE_METADATA_KEY.into(), String::new());
                } else {
                    options.insert(LOGICAL_TABLE_METADATA_KEY.into(), "physical_m".into());
                    route = TableRouteValue::logical(PHYSICAL);
                }
            }
            metadata
                .create_table_metadata(info, route, Default::default())
                .await
                .unwrap();
        }
        manager
    }

    async fn restricted_manager() -> Arc<KvBackendCatalogManager> {
        let manager = seeded_manager().await;
        manager.set_metadata_visibility_provider(Arc::new(TestVisibility));
        manager
    }

    async fn read(table: &TableRef, projection: Option<Vec<usize>>) -> RecordBatch {
        let mut stream = table
            .scan_to_stream(ScanRequest {
                projection,
                ..Default::default()
            })
            .await
            .unwrap();
        let schema = stream.schema().arrow_schema().clone();
        let mut batches = Vec::new();
        while let Some(batch) = stream.try_next().await.unwrap() {
            let batch = batch.into_df_record_batch();
            assert_eq!(batch.schema(), schema);
            batches.push(batch);
        }
        concat_batches(&schema, &batches).unwrap()
    }

    async fn lookup(manager: &KvBackendCatalogManager, user: &str, name: &str) -> TableRef {
        manager
            .table(
                DEFAULT_CATALOG_NAME,
                PG_CATALOG_NAME,
                name,
                Some(&caller(user)),
            )
            .await
            .unwrap()
            .unwrap()
    }

    async fn scan(manager: &KvBackendCatalogManager, user: &str, name: &str) -> RecordBatch {
        read(&lookup(manager, user, name).await, None).await
    }

    fn strings<'a>(batch: &'a RecordBatch, name: &str) -> Vec<&'a str> {
        let mut values: Vec<_> = column::<StringArray>(batch, name)
            .unwrap()
            .iter()
            .map(Option::unwrap)
            .collect();
        values.sort_unstable();
        values
    }

    #[tokio::test]
    async fn test_missing_caller_fails_closed() {
        let manager = restricted_manager().await;
        let weak = Arc::downgrade(&manager);
        let provider = PGCatalogProvider::new(DEFAULT_CATALOG_NAME.into(), weak);
        assert_eq!(provider.table_names(), PG_CATALOG_TABLES);
        for (id, &name) in (PG_CATALOG_TABLE_ID_START..).zip(PG_CATALOG_TABLES) {
            let table = provider.table(name).unwrap();
            assert_eq!(table.table_info().table_id(), id);
            assert_eq!(table.table_type(), table::metadata::TableType::Temporary);
            assert_eq!(
                table.requires_frontend_scan(),
                LISTINGS.contains(&name),
                "{name}"
            );
            if !LISTINGS.contains(&name) {
                let bound = provider
                    .table_for_query(name, Some(Arc::new(caller("a"))))
                    .unwrap();
                assert!(Arc::ptr_eq(&bound, &table));
                continue;
            }

            let error = table
                .scan_to_stream(Default::default())
                .await
                .err()
                .unwrap();
            let table::error::Error::TablesRecordBatch { source, .. } = error else {
                panic!("unexpected error for {name}: {error}");
            };
            assert!(matches!(
                source.as_any().downcast_ref::<Error>(),
                Some(Error::QueryAccessDenied { .. })
            ));

            // Even a table resolved by an admin cannot supply a missing execution identity.
            for table in [table, lookup(&manager, "admin", name).await] {
                let plan = table.scan_to_plan(Default::default()).unwrap().unwrap();
                let mut rows = plan.execute(0, Arc::new(TaskContext::default())).unwrap();
                let error = rows.try_next().await.unwrap_err();
                assert!(
                    snafu::ChainCompat::new(&error).any(|e| matches!(
                        e.downcast_ref::<Error>(),
                        Some(Error::QueryAccessDenied { .. })
                    )),
                    "{name}: {error:?}"
                );
            }
        }
    }

    #[tokio::test]
    async fn test_table_visibility_error_propagates() {
        let manager = restricted_manager().await;
        for name in [PG_NAMESPACE, PG_TABLES, PG_CLASS, PG_ATTRIBUTE] {
            let table = lookup(&manager, "failing_table", name).await;
            let error: Box<dyn std::error::Error> =
                match table.scan_to_stream(Default::default()).await {
                    Err(error) => Box::new(error),
                    Ok(stream) => Box::new(stream.try_collect::<Vec<_>>().await.unwrap_err()),
                };
            assert!(
                snafu::ChainCompat::new(error.as_ref())
                    .any(|e| e.to_string().contains("table visibility failed")),
                "{name}: {error:?}"
            );
        }
    }

    #[tokio::test]
    async fn test_catalog_and_row_visibility() {
        use crate::information_schema::{SCHEMATA, TABLES};

        let manager = restricted_manager().await;
        for user in ["a", "none", "resource", "table_only"] {
            assert_eq!(
                strings(&scan(&manager, user, PG_DATABASE).await, "datname"),
                [DEFAULT_CATALOG_NAME, "postgres"]
            );
        }
        assert_eq!(
            strings(&scan(&manager, "a", PG_NAMESPACE).await, "nspname"),
            ["db_a", "public"]
        );
        assert_eq!(
            strings(&scan(&manager, "a", PG_ATTRIBUTE).await, "attname"),
            ["host", "host", "logical_m_value", "ta_value", "ts", "ts"]
        );
        assert_eq!(
            strings(&scan(&manager, "resource", PG_NAMESPACE).await, "nspname"),
            [DEFAULT_PRIVATE_SCHEMA_NAME]
        );
        assert_eq!(
            strings(&scan(&manager, "resource", PG_ATTRIBUTE).await, "attname"),
            ["host", "private_table_value", "ts"]
        );

        assert_eq!(
            strings(&scan(&manager, "table_only", PG_NAMESPACE).await, "nspname"),
            ["db_a"]
        );
        assert_eq!(
            strings(&scan(&manager, "table_only", PG_ATTRIBUTE).await, "attname"),
            ["host", "ta_value", "ts"]
        );

        for (user, expected) in [("resource", "private_table"), ("table_only", "ta")] {
            let listing = async |name: &str| {
                let table = manager
                    .information_schema_provider()
                    .table_for_query(name, Some(Arc::new(caller(user))))
                    .unwrap();
                read(&table, None).await
            };
            assert_eq!(strings(&listing(TABLES).await, "table_name"), [expected]);
            assert_eq!(listing(SCHEMATA).await.num_rows(), 0);
        }

        for (name, field) in [(PG_CLASS, "relname"), (PG_TABLES, "tablename")] {
            assert_eq!(
                strings(&scan(&manager, "a", name).await, field),
                ["logical_m", "ta"]
            );
            assert_eq!(strings(&scan(&manager, "b", name).await, field), ["tb"]);
            assert_eq!(
                strings(&scan(&manager, "system", name).await, field),
                ["private_table", "semantic_entities", "tables"]
            );
            assert_eq!(
                strings(&scan(&manager, "resource", name).await, field),
                ["private_table"]
            );
            assert_eq!(
                strings(&scan(&manager, "table_only", name).await, field),
                ["ta"]
            );
            let admin = scan(&manager, "admin", name).await;
            let tables = strings(&admin, field);
            for expected in [
                "ta",
                "tb",
                "hidden",
                "physical_m",
                "logical_m",
                "other_t",
                "tables",
                "private_table",
            ] {
                assert!(tables.contains(&expected), "{name} missed {expected}");
            }
            assert_eq!(
                tables.iter().filter(|&&t| t == "semantic_entities").count(),
                1
            );
        }
        let system = scan(&manager, "system", PG_ATTRIBUTE).await;
        let columns = strings(&system, "attname");
        assert!(columns.contains(&"entity_id"));
        assert!(!columns.contains(&"semantic_entities_value"));

        for name in LISTINGS {
            assert_eq!(scan(&manager, "other", name).await.num_rows(), 0, "{name}");
            if name != PG_DATABASE {
                assert_eq!(scan(&manager, "none", name).await.num_rows(), 0, "{name}");
            }
        }
        assert_eq!(
            strings(&scan(&manager, "admin", PG_DATABASE).await, "datname"),
            [DEFAULT_CATALOG_NAME, OTHER, "postgres"]
        );
        assert_eq!(
            strings(&scan(&manager, "admin", PG_NAMESPACE).await, "nspname"),
            [
                "db_a",
                "db_b",
                DEFAULT_PRIVATE_SCHEMA_NAME,
                INFORMATION_SCHEMA_NAME,
                INFORMATION_SCHEMA_NAME,
                "public",
                "public"
            ]
        );

        // The non-default provider comes from the catalog cache and is scoped to that catalog.
        for (user, expected) in [
            ("a", vec![]),
            ("other", vec!["other_t"]),
            ("admin", vec!["numbers", "other_t"]),
        ] {
            let table = manager
                .table(OTHER, PG_CATALOG_NAME, PG_CLASS, Some(&caller(user)))
                .await
                .unwrap()
                .unwrap();
            assert_eq!(
                strings(&read(&table, None).await, "relname")
                    .into_iter()
                    .filter(|name| ["ta", "tb", "other_t", "numbers"].contains(name))
                    .collect::<Vec<_>>(),
                expected
            );
        }
    }

    #[tokio::test]
    async fn test_pg_catalog_in_information_schema() {
        use datafusion::prelude::{col, lit};

        use crate::information_schema::{COLUMNS, SCHEMATA, TABLES};

        let manager = seeded_manager().await;
        let scan_listings = async |ctx: QueryContext| {
            let mut config = SessionConfig::new();
            config.set_extension(Arc::new(ctx));
            let session = SessionContext::new_with_config(config);
            let pg_rows = async |name: &str, schema_column: &str| {
                let table = manager.information_schema_provider().table(name).unwrap();
                let schema = table.schema().arrow_schema().clone();
                let batches = session
                    .read_table(Arc::new(DfTableProviderAdapter::new(table)))
                    .unwrap()
                    .filter(col(schema_column).eq(lit(PG_CATALOG_NAME)))
                    .unwrap()
                    .collect()
                    .await
                    .unwrap();
                concat_batches(&schema, &batches).unwrap()
            };
            [
                pg_rows(SCHEMATA, "schema_name").await,
                pg_rows(TABLES, "table_schema").await,
                pg_rows(COLUMNS, "table_schema").await,
            ]
        };

        let [schemata, tables, columns] = scan_listings(caller("admin")).await;
        assert_eq!(schemata.num_rows(), 1);
        for batch in [&tables, &columns] {
            let names = strings(batch, "table_name");
            assert!(names.contains(&PG_CLASS));
            assert!(names.contains(&PG_TABLES));
        }
        let names = strings(&columns, "column_name");
        assert!(names.contains(&"relname"));
        assert!(names.contains(&"tablename"));

        let mut mysql = caller("admin");
        mysql.set_channel(Channel::Mysql);
        for batch in scan_listings(mysql).await {
            assert_eq!(batch.num_rows(), 0);
        }

        manager.set_metadata_visibility_provider(Arc::new(TestVisibility));
        let [schemata, tables, columns] = scan_listings(caller("system")).await;
        assert_eq!(schemata.num_rows(), 1);
        assert_eq!(strings(&tables, "table_name"), [PG_CLASS]);
        assert!(
            strings(&columns, "table_name")
                .iter()
                .all(|&name| name == PG_CLASS)
        );
        assert!(strings(&columns, "column_name").contains(&"relname"));
    }

    #[tokio::test]
    async fn test_shadowed_physical_numbers_uses_computed_overlay() {
        use table::table::numbers::NUMBERS_TABLE_NAME;

        let backend = Arc::new(MemoryKvBackend::default());
        let registry = cache::build_datanode_layered_cache_registry(backend.clone());
        let manager = KvBackendCatalogManagerBuilder::new(
            Arc::new(NoopInformationExtension),
            backend,
            Arc::new(registry),
        )
        .build();
        let metadata = manager.table_metadata_manager_ref();
        metadata
            .catalog_manager()
            .create(CatalogNameKey::new(DEFAULT_CATALOG_NAME), false)
            .await
            .unwrap();
        metadata
            .schema_manager()
            .create(
                SchemaNameKey::new(DEFAULT_CATALOG_NAME, DEFAULT_SCHEMA_NAME),
                None,
                true,
            )
            .await
            .unwrap();
        let mut info = test_create_table_task(NUMBERS_TABLE_NAME, 1032).table_info;
        let mut columns = info.meta.schema.column_schemas().to_vec();
        columns[2].name = "numbers_value".into();
        info.meta.schema = Arc::new(Schema::new(columns));
        metadata
            .create_table_metadata(info, TableRouteValue::physical(vec![]), Default::default())
            .await
            .unwrap();

        let weak = Arc::downgrade(&manager);
        let provider = PGCatalogProvider::new(DEFAULT_CATALOG_NAME.into(), weak);
        for restricted in [false, true] {
            if restricted {
                manager.set_metadata_visibility_provider(Arc::new(TestVisibility));
            }
            let read_listing = async |name| {
                if restricted {
                    scan(&manager, "admin", name).await
                } else {
                    read(&provider.table(name).unwrap(), None).await
                }
            };
            let tables = read_listing(PG_TABLES).await;
            let classes = read_listing(PG_CLASS).await;
            for (batch, field) in [(&tables, "tablename"), (&classes, "relname")] {
                assert_eq!(
                    strings(batch, field)
                        .into_iter()
                        .filter(|&name| name == NUMBERS_TABLE_NAME)
                        .count(),
                    1,
                    "{field}, restricted={restricted}"
                );
            }
            let oid = ids(&classes, "oid")[named_row(&classes, "relname", NUMBERS_TABLE_NAME)];
            let attributes = read_listing(PG_ATTRIBUTE).await;
            let names = column::<StringArray>(&attributes, "attname").unwrap();
            let numbers_attributes: Vec<_> = ids(&attributes, "attrelid")
                .iter()
                .enumerate()
                .filter(|&(_, &relid)| relid == oid)
                .map(|(row, _)| names.value(row))
                .collect();
            assert_eq!(numbers_attributes, ["number"]);
            assert!(!strings(&attributes, "attname").contains(&"numbers_value"));
        }
    }

    #[tokio::test]
    async fn test_unrestricted_catalogs() {
        use common_meta::key::MetadataKey;
        use common_meta::key::table_info::TableInfoKey;

        let manager = seeded_manager().await;
        // Keep the name mapping for db_a.ta but make its table info unavailable.
        manager
            .table_metadata_manager_ref()
            .kv_backend()
            .delete(&TableInfoKey::new(TA_ID).to_bytes(), false)
            .await
            .unwrap();
        for (catalog, expected) in [
            (
                DEFAULT_CATALOG_NAME,
                vec![DEFAULT_CATALOG_NAME, OTHER, "postgres"],
            ),
            (OTHER, vec![OTHER, "postgres"]),
        ] {
            let weak = Arc::downgrade(&manager);
            let provider = PGCatalogProvider::new(catalog.into(), weak);
            let db = read(&provider.table(PG_DATABASE).unwrap(), None).await;
            assert_eq!(strings(&db, "datname"), expected);
            let ns = read(&provider.table(PG_NAMESPACE).unwrap(), None).await;
            assert!(!strings(&ns, "nspname").contains(&PG_CATALOG_NAME));
            let tables = read(&provider.table(PG_TABLES).unwrap(), None).await;
            let names = strings(&tables, "tablename");
            assert!(names.contains(&"other_t"));
            assert_eq!(names.contains(&"ta"), catalog == DEFAULT_CATALOG_NAME);
            if catalog == DEFAULT_CATALOG_NAME {
                assert_eq!(
                    names.iter().filter(|&&t| t == "semantic_entities").count(),
                    1
                );
            }
        }
        manager.set_metadata_visibility_provider(Arc::new(TestVisibility));
        let admin = scan(&manager, "admin", PG_TABLES).await;
        assert!(!strings(&admin, "tablename").contains(&"ta"));
        for name in [PG_NAMESPACE, PG_TABLES, PG_CLASS, PG_ATTRIBUTE] {
            assert_eq!(
                scan(&manager, "table_only", name).await.num_rows(),
                0,
                "{name}"
            );
        }
    }

    #[tokio::test]
    async fn test_projections_preserve_rows_and_oid_aliases() {
        let manager = restricted_manager().await;
        let weak = Arc::downgrade(&manager);
        let provider = PGCatalogProvider::new(DEFAULT_CATALOG_NAME.into(), weak);
        for name in LISTINGS {
            let table = provider
                .table_for_query(name, Some(Arc::new(caller("a"))))
                .unwrap();
            let original = provider
                .inner
                .build_table_by_name(name)
                .unwrap()
                .unwrap()
                .schema();
            let batch = read(&table, None).await;
            assert_eq!(batch.schema(), original);
            assert_eq!(batch.num_rows(), if name == PG_ATTRIBUTE { 6 } else { 2 });
            for projection in [vec![1], (0..batch.num_columns()).rev().collect(), vec![]] {
                let projected = read(&table, Some(projection.clone())).await;
                assert_eq!(projected.num_rows(), batch.num_rows());
                assert_eq!(projected, batch.project(&projection).unwrap());
            }
            // The pinned provider leaves pg_database.oid and pg_class.relfilenode unannotated.
            for (listing, field, alias) in [
                (PG_DATABASE, "oid", None),
                (PG_NAMESPACE, "oid", Some(kind::OID)),
                (PG_CLASS, "oid", Some(kind::OID)),
                (PG_CLASS, "relnamespace", Some(kind::REGNAMESPACE)),
                (PG_CLASS, "relfilenode", None),
                (PG_ATTRIBUTE, "attrelid", Some(kind::REGCLASS)),
            ] {
                if listing == name {
                    assert_eq!(
                        batch
                            .schema()
                            .field_with_name(field)
                            .unwrap()
                            .metadata()
                            .get(OID_ALIAS_KEY)
                            .map(String::as_str),
                        alias
                    );
                }
            }
            if name == PG_ATTRIBUTE {
                assert!(matches!(
                    remap_attributes(batch, &HashMap::new()),
                    Err(DataFusionError::Internal(_))
                ));
            }
        }
    }

    fn named_row(batch: &RecordBatch, field: &str, value: &str) -> usize {
        column::<StringArray>(batch, field)
            .unwrap()
            .iter()
            .position(|s| s == Some(value))
            .unwrap()
    }

    fn ids<'a>(batch: &'a RecordBatch, field: &str) -> &'a [i32] {
        let ids = column::<Int32Array>(batch, field).unwrap().values();
        assert!(ids.iter().all(|id| *id >= FIRST_NORMAL_OID as i32));
        ids
    }

    async fn check_oids(
        manager: &KvBackendCatalogManager,
        user: &str,
    ) -> BTreeMap<&'static str, i32> {
        let databases = scan(manager, user, PG_DATABASE).await;
        let namespaces = scan(manager, user, PG_NAMESPACE).await;
        // A memory KV read may complete without yielding to the other callers.
        tokio::task::yield_now().await;
        let classes = scan(manager, user, PG_CLASS).await;
        tokio::task::yield_now().await;
        let attributes = scan(manager, user, PG_ATTRIBUTE).await;

        let db_oids = ids(&databases, "oid");
        let ns_oids = ids(&namespaces, "oid");
        let table_oids = ids(&classes, "oid");
        let relation_ns = ids(&classes, "relnamespace");
        let attribute_ids = ids(&attributes, "attrelid");
        assert_eq!(table_oids, ids(&classes, "relfilenode"));
        let unique: HashSet<_> = db_oids.iter().chain(ns_oids).chain(table_oids).collect();
        assert_eq!(
            unique.len(),
            db_oids.len() + ns_oids.len() + table_oids.len()
        );
        assert!(relation_ns.iter().all(|id| ns_oids.contains(id)));
        assert!(attribute_ids.iter().all(|id| table_oids.contains(id)));

        let mut observed = BTreeMap::new();
        for db in [DEFAULT_CATALOG_NAME, "postgres"] {
            observed.insert(db, db_oids[named_row(&databases, "datname", db)]);
        }
        for (owners, schema, table) in [
            (&["a", "table_only"][..], "db_a", "ta"),
            (&["b"][..], "db_b", "tb"),
            (
                &["resource"][..],
                DEFAULT_PRIVATE_SCHEMA_NAME,
                "private_table",
            ),
        ] {
            if !owners.contains(&user) && user != "admin" {
                continue;
            }
            let namespace = ns_oids[named_row(&namespaces, "nspname", schema)];
            let row = named_row(&classes, "relname", table);
            let attr = named_row(&attributes, "attname", &format!("{table}_value"));
            assert_eq!(namespace, relation_ns[row]);
            assert_eq!(table_oids[row], attribute_ids[attr]);
            observed.insert(schema, namespace);
            observed.insert(table, table_oids[row]);
        }
        observed
    }

    #[tokio::test]
    async fn test_interleaved_caller_oids() {
        let manager = restricted_manager().await;
        let mut baseline = None;
        for _ in 0..3 {
            let (a, b, resource, table_only, admin) = tokio::join!(
                check_oids(&manager, "a"),
                check_oids(&manager, "b"),
                check_oids(&manager, "resource"),
                check_oids(&manager, "table_only"),
                check_oids(&manager, "admin"),
            );
            let baseline = baseline.get_or_insert_with(|| admin.clone());
            assert_eq!(&admin, baseline);
            for (key, oid) in a.into_iter().chain(b).chain(resource).chain(table_only) {
                assert_eq!(oid, baseline[key], "{key}");
            }
        }
        let baseline = baseline.unwrap();
        let namespaces = scan(&manager, "a", PG_NAMESPACE).await;
        let _ = scan(&manager, "b", PG_CLASS).await;
        let classes = scan(&manager, "a", PG_CLASS).await;
        let _ = scan(&manager, "b", PG_ATTRIBUTE).await;
        let attributes = scan(&manager, "a", PG_ATTRIBUTE).await;
        let ta = named_row(&classes, "relname", "ta");
        let db_a = named_row(&namespaces, "nspname", "db_a");
        let value = named_row(&attributes, "attname", "ta_value");
        assert_eq!(
            ids(&namespaces, "oid")[db_a],
            ids(&classes, "relnamespace")[ta]
        );
        assert_eq!(
            ids(&classes, "oid")[ta],
            ids(&attributes, "attrelid")[value]
        );
        assert_eq!(ids(&classes, "oid")[ta], baseline["ta"]);
        assert_eq!(ids(&namespaces, "oid")[db_a], baseline["db_a"]);
    }

    #[tokio::test]
    async fn test_sql_join_uses_execution_caller_on_shared_tables() {
        let manager = restricted_manager().await;
        let mut tables = Vec::new();
        for name in [PG_CLASS, PG_NAMESPACE, PG_ATTRIBUTE] {
            let table = lookup(&manager, "admin", name).await;
            tables.push((name, Arc::new(DfTableProviderAdapter::new(table))));
        }
        for user in ["admin", "a", "b", "resource", "table_only", "none", "other"] {
            let mut config = SessionConfig::new()
                .with_default_catalog_and_schema(DEFAULT_CATALOG_NAME, PG_CATALOG_NAME);
            config.set_extension(Arc::new(caller(user)));
            let session = SessionContext::new_with_config(config);
            for (name, table) in &tables {
                session.register_table(*name, table.clone()).unwrap();
            }
            let batches = session
                .sql(
                    "SELECT n.nspname, c.relname, a.attname
                 FROM pg_catalog.pg_class c
                 JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
                 JOIN pg_catalog.pg_attribute a ON a.attrelid = c.oid",
                )
                .await
                .unwrap()
                .collect()
                .await
                .unwrap();
            let mut rows = Vec::new();
            for batch in &batches {
                let schemas = column::<StringArray>(batch, "nspname").unwrap();
                let tables = column::<StringArray>(batch, "relname").unwrap();
                let columns = column::<StringArray>(batch, "attname").unwrap();
                for i in 0..batch.num_rows() {
                    rows.push((schemas.value(i), tables.value(i), columns.value(i)));
                }
            }
            rows.sort_unstable();
            match user {
                "a" => assert_eq!(
                    rows,
                    [
                        ("db_a", "ta", "host"),
                        ("db_a", "ta", "ta_value"),
                        ("db_a", "ta", "ts"),
                        ("public", "logical_m", "host"),
                        ("public", "logical_m", "logical_m_value"),
                        ("public", "logical_m", "ts"),
                    ]
                ),
                "b" => assert_eq!(
                    rows,
                    [
                        ("db_b", "tb", "host"),
                        ("db_b", "tb", "tb_value"),
                        ("db_b", "tb", "ts"),
                    ]
                ),
                "table_only" => assert_eq!(
                    rows,
                    [
                        ("db_a", "ta", "host"),
                        ("db_a", "ta", "ta_value"),
                        ("db_a", "ta", "ts"),
                    ]
                ),
                "resource" => assert_eq!(
                    rows,
                    [
                        (DEFAULT_PRIVATE_SCHEMA_NAME, "private_table", "host"),
                        (
                            DEFAULT_PRIVATE_SCHEMA_NAME,
                            "private_table",
                            "private_table_value"
                        ),
                        (DEFAULT_PRIVATE_SCHEMA_NAME, "private_table", "ts"),
                    ]
                ),
                "admin" => {
                    assert_eq!(
                        rows.len(),
                        scan(&manager, user, PG_ATTRIBUTE).await.num_rows()
                    );
                    for expected in [
                        ("db_a", "ta", "ta_value"),
                        ("db_b", "tb", "tb_value"),
                        ("public", "logical_m", "logical_m_value"),
                        ("public", "physical_m", "physical_m_value"),
                        ("public", "other_t", "other_t_value"),
                        (
                            DEFAULT_PRIVATE_SCHEMA_NAME,
                            "semantic_entities",
                            "entity_id",
                        ),
                    ] {
                        assert!(rows.contains(&expected), "missing {expected:?}");
                    }
                }
                _ => assert!(rows.is_empty(), "{user}: {rows:?}"),
            }
        }
    }
}
