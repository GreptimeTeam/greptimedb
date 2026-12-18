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

mod cluster_info;
pub mod columns;
mod compaction_tasks;
pub mod flow_statistics;
pub mod flows;
mod information_memory_table;
pub mod key_column_usage;
mod loaders;
mod partitions;
mod procedure_info;
pub mod process_list;
#[cfg(feature = "enterprise")]
mod recycle_bin;
mod region_info;
pub mod region_peers;
mod region_statistics;
pub mod schemata;
mod ssts;
pub mod statistics;
mod table_constraints;
mod table_names;
mod table_semantics;
pub mod tables;
mod views;

#[cfg(all(test, feature = "enterprise"))]
mod recycle_bin_test;

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Weak};

use common_catalog::consts::{self, DEFAULT_CATALOG_NAME, INFORMATION_SCHEMA_NAME};
use common_error::ext::ErrorExt;
use common_meta::cluster::NodeInfo;
use common_meta::datanode::RegionStat;
use common_meta::key::flow::FlowMetadataManager;
use common_meta::key::flow::flow_state::FlowStat;
use common_meta::kv_backend::KvBackendRef;
use common_procedure::ProcedureInfo;
use common_recordbatch::SendableRecordBatchStream;
use datafusion::error::DataFusionError;
use datafusion::logical_expr::LogicalPlan;
use datafusion::physical_plan::ExecutionPlan;
use datatypes::schema::SchemaRef;
use lazy_static::lazy_static;
use paste::paste;
use process_list::InformationSchemaProcessList;
use region_info::InformationSchemaRegionInfo;
use session::context::QueryContextRef;
use store_api::compaction_task::CompactionTaskEntry;
use store_api::metric_engine_consts::{
    MEMTABLE_PARTITION_TREE_PRIMARY_KEY_ENCODING, PRIMARY_KEY_ENCODING,
};
use store_api::region_info::RegionInfoEntry;
use store_api::sst_entry::{ManifestSstEntry, PuffinIndexMetaEntry, StorageSstEntry};
use store_api::storage::ScanRequest;
use table::TableRef;
use table::metadata::FilterPushDownType;
use table::requests::{SEMANTIC_TABLE_SCOPE, TableOptions};
pub use table_names::*;
use views::InformationSchemaViews;

use self::columns::InformationSchemaColumns;
use crate::CatalogManager;
use crate::error::Error;
use crate::process_manager::ProcessManagerRef;
use crate::system_schema::information_schema::cluster_info::InformationSchemaClusterInfo;
use crate::system_schema::information_schema::compaction_tasks::InformationSchemaCompactionTasks;
use crate::system_schema::information_schema::flow_statistics::InformationSchemaFlowStatistics;
use crate::system_schema::information_schema::flows::InformationSchemaFlows;
use crate::system_schema::information_schema::information_memory_table::get_schema_columns;
use crate::system_schema::information_schema::key_column_usage::InformationSchemaKeyColumnUsage;
use crate::system_schema::information_schema::partitions::InformationSchemaPartitions;
#[cfg(feature = "enterprise")]
use crate::system_schema::information_schema::recycle_bin::InformationSchemaRecycleBin;
use crate::system_schema::information_schema::region_peers::InformationSchemaRegionPeers;
use crate::system_schema::information_schema::schemata::InformationSchemaSchemata;
use crate::system_schema::information_schema::ssts::{
    InformationSchemaSstsIndexMeta, InformationSchemaSstsManifest, InformationSchemaSstsStorage,
};
use crate::system_schema::information_schema::statistics::InformationSchemaStatistics;
use crate::system_schema::information_schema::table_constraints::InformationSchemaTableConstraints;
use crate::system_schema::information_schema::table_semantics::InformationSchemaTableSemantics;
use crate::system_schema::information_schema::tables::InformationSchemaTables;
use crate::system_schema::memory_table::MemoryTable;
pub(crate) use crate::system_schema::predicate::Predicates;
use crate::system_schema::visibility::{
    MetadataResource, bind_caller_scan, project_listing, restrict_resource_table,
};
use crate::system_schema::{SystemSchemaProvider, SystemTable, build_system_table};

const DENSE_PRIMARY_KEY_ENCODING: &str = "dense";
const SPARSE_PRIMARY_KEY_ENCODING: &str = "sparse";

pub(crate) fn primary_key_encoding_index_type(options: &HashMap<String, String>) -> &'static str {
    options
        .get(PRIMARY_KEY_ENCODING)
        .or_else(|| options.get(MEMTABLE_PARTITION_TREE_PRIMARY_KEY_ENCODING))
        .map(|value| {
            if value.eq_ignore_ascii_case(SPARSE_PRIMARY_KEY_ENCODING) {
                SPARSE_PRIMARY_KEY_ENCODING
            } else {
                DENSE_PRIMARY_KEY_ENCODING
            }
        })
        .unwrap_or(DENSE_PRIMARY_KEY_ENCODING)
}

lazy_static! {
    // Memory tables in `information_schema`.
    static ref MEMORY_TABLES: &'static [&'static str] = &[
        ENGINES,
        COLUMN_PRIVILEGES,
        COLUMN_STATISTICS,
        CHARACTER_SETS,
        COLLATIONS,
        COLLATION_CHARACTER_SET_APPLICABILITY,
        CHECK_CONSTRAINTS,
        EVENTS,
        FILES,
        OPTIMIZER_TRACE,
        PARAMETERS,
        PROFILING,
        REFERENTIAL_CONSTRAINTS,
        ROUTINES,
        SCHEMA_PRIVILEGES,
        TABLE_PRIVILEGES,
        GLOBAL_STATUS,
        SESSION_STATUS,
        PLUGINS,
        USER_PRIVILEGES,
        PROCESSLIST,
    ];
}

macro_rules! setup_memory_table {
    ($name: expr, $scope: ident) => {
        paste! {
            {
                let (schema, columns) = get_schema_columns($name);
                Some(Arc::new(MemoryTable::new(
                    consts::[<INFORMATION_SCHEMA_ $name  _TABLE_ID>],
                    $name,
                    schema,
                    columns,
                    InformationSchemaTableScope::$scope
                )) as _)
            }
        }
    };
}

pub struct MakeInformationTableRequest {
    pub catalog_name: String,
    pub catalog_manager: Weak<dyn CatalogManager>,
    pub kv_backend: KvBackendRef,
}

/// The visibility guaranteed by an information-schema table provider.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum InformationSchemaTableScope {
    /// Every query is filtered to the catalog supplied when constructing the provider.
    Catalog,
    /// Catalog-independent data that is safe for authenticated non-admin users to read.
    PublicGlobal,
    /// Shared data without a non-admin visibility guarantee, including compatibility stubs.
    Global,
}

impl InformationSchemaTableScope {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Catalog => "catalog",
            Self::PublicGlobal => "public_global",
            Self::Global => "global",
        }
    }
}

/// A factory trait for making information schema tables.
///
/// This trait allows for extensibility of the information schema by providing
/// a way to dynamically create custom information schema tables.
pub trait InformationSchemaTableFactory {
    /// Creates a table whose scope is declared by its [`InformationTable`] implementation.
    fn make_information_table(&self, req: MakeInformationTableRequest) -> InformationTableRef;
}

pub type InformationSchemaTableFactoryRef = Arc<dyn InformationSchemaTableFactory + Send + Sync>;

/// The `information_schema` tables info provider.
pub struct InformationSchemaProvider {
    catalog_name: String,
    catalog_manager: Weak<dyn CatalogManager>,
    process_manager: Option<ProcessManagerRef>,
    flow_metadata_manager: Arc<FlowMetadataManager>,
    tables: HashMap<String, TableRef>,
    kv_backend: KvBackendRef,
    extra_table_factories: HashMap<String, InformationSchemaTableFactoryRef>,
}

impl SystemSchemaProvider for InformationSchemaProvider {
    fn tables(&self) -> &HashMap<String, TableRef> {
        assert!(!self.tables.is_empty());

        &self.tables
    }
}

impl InformationSchemaProvider {
    fn information_table(&self, name: &str) -> Option<InformationTableRef> {
        if let Some(factory) = self.extra_table_factories.get(name) {
            let req = MakeInformationTableRequest {
                catalog_name: self.catalog_name.clone(),
                catalog_manager: self.catalog_manager.clone(),
                kv_backend: self.kv_backend.clone(),
            };
            return Some(factory.make_information_table(req));
        }

        match name.to_ascii_lowercase().as_str() {
            ENGINES => setup_memory_table!(ENGINES, PublicGlobal),
            COLUMN_PRIVILEGES => setup_memory_table!(COLUMN_PRIVILEGES, Global),
            COLUMN_STATISTICS => setup_memory_table!(COLUMN_STATISTICS, Global),
            BUILD_INFO => setup_memory_table!(BUILD_INFO, PublicGlobal),
            CHARACTER_SETS => setup_memory_table!(CHARACTER_SETS, PublicGlobal),
            COLLATIONS => setup_memory_table!(COLLATIONS, PublicGlobal),
            COLLATION_CHARACTER_SET_APPLICABILITY => {
                setup_memory_table!(COLLATION_CHARACTER_SET_APPLICABILITY, PublicGlobal)
            }
            CHECK_CONSTRAINTS => setup_memory_table!(CHECK_CONSTRAINTS, Global),
            EVENTS => setup_memory_table!(EVENTS, Global),
            FILES => setup_memory_table!(FILES, Global),
            OPTIMIZER_TRACE => setup_memory_table!(OPTIMIZER_TRACE, Global),
            PARAMETERS => setup_memory_table!(PARAMETERS, Global),
            PROFILING => setup_memory_table!(PROFILING, Global),
            REFERENTIAL_CONSTRAINTS => setup_memory_table!(REFERENTIAL_CONSTRAINTS, Global),
            ROUTINES => setup_memory_table!(ROUTINES, Global),
            SCHEMA_PRIVILEGES => setup_memory_table!(SCHEMA_PRIVILEGES, Global),
            TABLE_PRIVILEGES => setup_memory_table!(TABLE_PRIVILEGES, Global),
            GLOBAL_STATUS => setup_memory_table!(GLOBAL_STATUS, Global),
            SESSION_STATUS => setup_memory_table!(SESSION_STATUS, Global),
            PLUGINS => setup_memory_table!(PLUGINS, Global),
            USER_PRIVILEGES => setup_memory_table!(USER_PRIVILEGES, Global),
            PROCESSLIST => setup_memory_table!(PROCESSLIST, Global),
            REGION_PEERS => Some(Arc::new(InformationSchemaRegionPeers::new(
                self.catalog_name.clone(),
                self.catalog_manager.clone(),
            )) as _),
            CLUSTER_INFO => Some(Arc::new(InformationSchemaClusterInfo::new(
                self.catalog_manager.clone(),
            )) as _),
            FLOWS => Some(Arc::new(InformationSchemaFlows::new(
                self.catalog_name.clone(),
                self.catalog_manager.clone(),
                self.flow_metadata_manager.clone(),
            )) as _),
            FLOW_STATISTICS => Some(Arc::new(InformationSchemaFlowStatistics::new(
                self.catalog_name.clone(),
                self.catalog_manager.clone(),
                self.flow_metadata_manager.clone(),
            )) as _),
            PROCEDURE_INFO => Some(
                Arc::new(procedure_info::InformationSchemaProcedureInfo::new(
                    self.catalog_manager.clone(),
                )) as _,
            ),
            #[cfg(feature = "enterprise")]
            RECYCLE_BIN => Some(Arc::new(InformationSchemaRecycleBin::new(
                self.catalog_name.clone(),
                self.catalog_manager.clone(),
            )) as _),
            REGION_STATISTICS => Some(Arc::new(
                region_statistics::InformationSchemaRegionStatistics::new(
                    self.catalog_manager.clone(),
                ),
            ) as _),
            COMPACTION_TASKS => Some(Arc::new(InformationSchemaCompactionTasks::new(
                self.catalog_manager.clone(),
            )) as _),
            REGION_INFO => Some(Arc::new(InformationSchemaRegionInfo::new(
                self.catalog_manager.clone(),
            )) as _),
            PROCESS_LIST => self
                .process_manager
                .as_ref()
                .map(|p| Arc::new(InformationSchemaProcessList::new(p.clone())) as _),
            SSTS_MANIFEST => Some(Arc::new(InformationSchemaSstsManifest::new(
                self.catalog_manager.clone(),
            )) as _),
            SSTS_STORAGE => Some(Arc::new(InformationSchemaSstsStorage::new(
                self.catalog_manager.clone(),
            )) as _),
            SSTS_INDEX_META => Some(Arc::new(InformationSchemaSstsIndexMeta::new(
                self.catalog_manager.clone(),
            )) as _),
            _ => None,
        }
    }
    pub fn new(
        catalog_name: String,
        catalog_manager: Weak<dyn CatalogManager>,
        flow_metadata_manager: Arc<FlowMetadataManager>,
        process_manager: Option<ProcessManagerRef>,
        kv_backend: KvBackendRef,
    ) -> Self {
        let mut provider = Self {
            catalog_name,
            catalog_manager,
            flow_metadata_manager,
            process_manager,
            tables: HashMap::new(),
            kv_backend,
            extra_table_factories: HashMap::new(),
        };

        provider.build_tables();

        provider
    }

    pub(crate) fn with_extra_table_factories(
        mut self,
        factories: HashMap<String, InformationSchemaTableFactoryRef>,
    ) -> Self {
        // Listing visibility depends on the execution-time caller, which extra factories never receive.
        for name in factories.keys() {
            assert!(
                metadata_listing(&name.to_ascii_lowercase()).is_none(),
                "cannot override caller-filtered information_schema table `{name}` with an extra factory"
            );
        }
        self.extra_table_factories = factories;
        self.build_tables();
        self
    }

    fn build_tables(&mut self) {
        let mut table_names = HashSet::new();

        // SECURITY NOTE:
        // Carefully consider the tables that may expose sensitive cluster configurations,
        // authentication details, and other critical information.
        // Only put these tables under `greptime` catalog to prevent info leak.
        if self.catalog_name == DEFAULT_CATALOG_NAME {
            table_names.extend([
                REGION_PEERS,
                CLUSTER_INFO,
                PROCEDURE_INFO,
                REGION_STATISTICS,
                COMPACTION_TASKS,
                REGION_INFO,
                SSTS_MANIFEST,
                SSTS_STORAGE,
                SSTS_INDEX_META,
            ]);
        }

        table_names.extend([
            BUILD_INFO,
            TABLES,
            VIEWS,
            SCHEMATA,
            COLUMNS,
            KEY_COLUMN_USAGE,
            TABLE_CONSTRAINTS,
            STATISTICS,
            FLOWS,
            FLOW_STATISTICS,
            #[cfg(feature = "enterprise")]
            RECYCLE_BIN,
            TABLE_SEMANTICS,
            PARTITIONS,
        ]);
        if self.process_manager.is_some() {
            table_names.insert(PROCESS_LIST);
        }
        table_names.extend(MEMORY_TABLES.iter().copied());
        table_names.extend(self.extra_table_factories.keys().map(String::as_str));
        self.tables = table_names
            .into_iter()
            .map(|name| {
                let table = self.build_table(name, None).expect(name);
                (name.to_string(), table)
            })
            .collect();
    }

    fn build_table(&self, name: &str, query_ctx: Option<QueryContextRef>) -> Option<TableRef> {
        let listing = metadata_listing(name);
        let table = if let Some(factory) = listing {
            factory(
                self.catalog_name.clone(),
                self.catalog_manager.clone(),
                None,
            )
        } else {
            self.information_table(name)?
        };
        let options = TableOptions {
            extra_options: HashMap::from([(
                SEMANTIC_TABLE_SCOPE.to_string(),
                table.scope().as_str().to_string(),
            )]),
            ..Default::default()
        };
        let table = build_system_table(
            self.catalog_name.clone(),
            INFORMATION_SCHEMA_NAME,
            table,
            options,
        );
        if let Some(factory) = listing {
            let catalog = self.catalog_name.clone();
            let catalog_manager = self.catalog_manager.clone();
            return Some(bind_caller_scan(
                table,
                query_ctx,
                FilterPushDownType::Inexact,
                move |ctx, mut request| {
                    let projection = request.projection.take();
                    let rows = factory(catalog.clone(), catalog_manager.clone(), ctx)
                        .to_stream(request)?;
                    project_listing(rows, projection)
                },
            ));
        }
        if let Some(kind) = resource_kind(name) {
            return Some(restrict_resource_table(
                table,
                kind,
                self.catalog_manager.clone(),
                query_ctx,
            ));
        }
        Some(table)
    }

    /// Direct stream scans can use the supplied context. SQL scans take their context from execution.
    pub fn table_for_query(
        &self,
        name: &str,
        query_ctx: Option<QueryContextRef>,
    ) -> Option<TableRef> {
        let shared = self.tables.get(name)?;
        if query_ctx.is_some()
            && (metadata_listing(name).is_some() || resource_kind(name).is_some())
        {
            self.build_table(name, query_ctx)
        } else {
            Some(shared.clone())
        }
    }
}

type MetadataListingFactory =
    fn(String, Weak<dyn CatalogManager>, Option<QueryContextRef>) -> InformationTableRef;

fn metadata_listing(name: &str) -> Option<MetadataListingFactory> {
    match name {
        TABLES => Some(|catalog, manager, ctx| {
            Arc::new(InformationSchemaTables::with_query_ctx(
                catalog, manager, ctx,
            ))
        }),
        COLUMNS => Some(|catalog, manager, ctx| {
            Arc::new(InformationSchemaColumns::with_query_ctx(
                catalog, manager, ctx,
            ))
        }),
        VIEWS => Some(|catalog, manager, ctx| {
            Arc::new(InformationSchemaViews::with_query_ctx(
                catalog, manager, ctx,
            ))
        }),
        SCHEMATA => Some(|catalog, manager, ctx| {
            Arc::new(InformationSchemaSchemata::with_query_ctx(
                catalog, manager, ctx,
            ))
        }),
        KEY_COLUMN_USAGE => Some(|catalog, manager, ctx| {
            Arc::new(InformationSchemaKeyColumnUsage::with_query_ctx(
                catalog, manager, ctx,
            ))
        }),
        TABLE_CONSTRAINTS => Some(|catalog, manager, ctx| {
            Arc::new(InformationSchemaTableConstraints::with_query_ctx(
                catalog, manager, ctx,
            ))
        }),
        STATISTICS => Some(|catalog, manager, ctx| {
            Arc::new(InformationSchemaStatistics::with_query_ctx(
                catalog, manager, ctx,
            ))
        }),
        PARTITIONS => Some(|catalog, manager, ctx| {
            Arc::new(InformationSchemaPartitions::with_query_ctx(
                catalog, manager, ctx,
            ))
        }),
        TABLE_SEMANTICS => Some(|catalog, manager, ctx| {
            Arc::new(InformationSchemaTableSemantics::with_query_ctx(
                catalog, manager, ctx,
            ))
        }),
        _ => None,
    }
}

fn resource_kind(name: &str) -> Option<MetadataResource> {
    match name {
        FLOWS | FLOW_STATISTICS => Some(MetadataResource::Flow),
        "triggers" | "alerts" => Some(MetadataResource::Trigger),
        _ => None,
    }
}

/// An information-schema table with an explicit visibility guarantee.
pub trait InformationTable: SystemTable {
    /// Returns the visibility guaranteed by this table's query implementation.
    fn scope(&self) -> InformationSchemaTableScope;
}

pub type InformationTableRef = Arc<dyn InformationTable + Send + Sync>;

pub type InformationExtensionRef = Arc<dyn InformationExtension<Error = Error> + Send + Sync>;

/// The `InformationExtension` trait provides the extension methods for the `information_schema` tables.
#[async_trait::async_trait]
pub trait InformationExtension {
    type Error: ErrorExt;

    /// Gets the nodes information.
    async fn nodes(&self) -> std::result::Result<Vec<NodeInfo>, Self::Error>;

    /// Gets the procedures information.
    async fn procedures(&self) -> std::result::Result<Vec<(String, ProcedureInfo)>, Self::Error>;

    /// Gets the region statistics.
    async fn region_stats(&self) -> std::result::Result<Vec<RegionStat>, Self::Error>;

    /// Get the flow statistics. If no flownode is available, return `None`.
    async fn flow_stats(&self) -> std::result::Result<Option<FlowStat>, Self::Error>;

    /// Inspects the datanode.
    async fn inspect_datanode(
        &self,
        request: DatanodeInspectRequest,
    ) -> std::result::Result<SendableRecordBatchStream, Self::Error>;

    /// Whether this extension can execute an inspection query on every datanode.
    fn supports_inspect_query_plan(&self) -> bool {
        false
    }

    /// Builds a plan that executes an inspection query independently on each datanode.
    /// The caller supplies a plan over reserved inspection tables and retains any
    /// required global aggregation. The returned schema is the query output schema.
    fn inspect_datanode_query_plan(
        &self,
        _plan: LogicalPlan,
    ) -> std::result::Result<Option<Arc<dyn ExecutionPlan>>, Self::Error> {
        Ok(None)
    }

    /// Builds a physical plan for datanode inspect if the extension can expose
    /// the distributed fan-in semantics to DataFusion.
    fn inspect_datanode_plan(
        &self,
        _request: DatanodeInspectRequest,
        _schema: SchemaRef,
    ) -> std::result::Result<Option<Arc<dyn ExecutionPlan>>, Self::Error> {
        Ok(None)
    }
}

/// The request to inspect the datanode.
#[derive(Debug, Clone, PartialEq)]
pub struct DatanodeInspectRequest {
    /// Kind to fetch from datanode.
    pub kind: DatanodeInspectKind,

    /// Pushdown scan configuration (projection/predicate/limit) for the returned stream.
    /// This allows server-side filtering to reduce I/O and network costs.
    pub scan: ScanRequest,
}

/// The kind of the datanode inspect request.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DatanodeInspectKind {
    /// Live compaction cycles.
    CompactionTasks,
    /// List SST entries recorded in manifest
    SstManifest,
    /// List SST entries discovered in storage layer
    SstStorage,
    /// List index metadata collected from manifest
    SstIndexMeta,
    /// List region runtime and manifest info
    RegionInfo,
}

impl DatanodeInspectRequest {
    /// Builds a logical plan for the datanode inspect request.
    pub fn build_plan(self) -> std::result::Result<LogicalPlan, DataFusionError> {
        match self.kind {
            DatanodeInspectKind::CompactionTasks => CompactionTaskEntry::build_plan(self.scan),
            DatanodeInspectKind::SstManifest => ManifestSstEntry::build_plan(self.scan),
            DatanodeInspectKind::SstStorage => StorageSstEntry::build_plan(self.scan),
            DatanodeInspectKind::SstIndexMeta => PuffinIndexMetaEntry::build_plan(self.scan),
            DatanodeInspectKind::RegionInfo => RegionInfoEntry::build_plan(self.scan),
        }
    }
}
pub struct NoopInformationExtension;

#[async_trait::async_trait]
impl InformationExtension for NoopInformationExtension {
    type Error = Error;

    async fn nodes(&self) -> std::result::Result<Vec<NodeInfo>, Self::Error> {
        Ok(vec![])
    }

    async fn procedures(&self) -> std::result::Result<Vec<(String, ProcedureInfo)>, Self::Error> {
        Ok(vec![])
    }

    async fn region_stats(&self) -> std::result::Result<Vec<RegionStat>, Self::Error> {
        Ok(vec![])
    }

    async fn flow_stats(&self) -> std::result::Result<Option<FlowStat>, Self::Error> {
        Ok(None)
    }

    async fn inspect_datanode(
        &self,
        _request: DatanodeInspectRequest,
    ) -> std::result::Result<SendableRecordBatchStream, Self::Error> {
        Ok(common_recordbatch::RecordBatches::empty().as_stream())
    }
}

#[cfg(test)]
mod tests {
    use cache::{build_fundamental_cache_registry, with_default_composite_cache_registry};
    use common_meta::cache::{CacheRegistryBuilder, LayeredCacheRegistryBuilder};
    use common_meta::ddl::test_util::create_table::test_create_table_task;
    use common_meta::key::schema_name::SchemaNameKey;
    use common_meta::key::table_route::TableRouteValue;
    use common_meta::kv_backend::memory::MemoryKvBackend;
    use common_meta::kv_backend::txn::TxnService;
    use common_meta::wal_provider::RegionWalOptions;
    use datatypes::schema::Schema;
    use futures_util::TryStreamExt;
    use store_api::region_info::RegionInfoEntry;
    use store_api::storage::TableId;

    use super::*;
    use crate::error::Result;
    use crate::information_schema::NoopInformationExtension;
    use crate::kvbackend::KvBackendCatalogManagerBuilder;
    use crate::memory::MemoryCatalogManager;
    use crate::process_manager::ProcessManager;

    struct ScopedFactory {
        name: &'static str,
        scope: InformationSchemaTableScope,
    }

    impl InformationSchemaTableFactory for ScopedFactory {
        fn make_information_table(&self, _req: MakeInformationTableRequest) -> InformationTableRef {
            Arc::new(ScopedTable {
                name: self.name,
                scope: self.scope,
            })
        }
    }

    struct ScopedTable {
        name: &'static str,
        scope: InformationSchemaTableScope,
    }

    impl InformationTable for ScopedTable {
        fn scope(&self) -> InformationSchemaTableScope {
            self.scope
        }
    }

    impl SystemTable for ScopedTable {
        fn table_id(&self) -> TableId {
            999
        }

        fn table_name(&self) -> &'static str {
            self.name
        }

        fn schema(&self) -> SchemaRef {
            Arc::new(Schema::new(vec![]))
        }

        fn to_stream(&self, _request: ScanRequest) -> Result<SendableRecordBatchStream> {
            Ok(common_recordbatch::RecordBatches::empty().as_stream())
        }
    }

    #[test]
    #[should_panic(expected = "cannot override caller-filtered information_schema table")]
    fn extra_factories_cannot_override_metadata_listings() {
        let manager: Arc<dyn CatalogManager> = MemoryCatalogManager::new();
        let backend = Arc::new(MemoryKvBackend::default());
        let provider = InformationSchemaProvider::new(
            DEFAULT_CATALOG_NAME.to_string(),
            Arc::downgrade(&manager),
            Arc::new(FlowMetadataManager::new(backend.clone())),
            None,
            backend,
        );
        let factory: InformationSchemaTableFactoryRef = Arc::new(ScopedFactory {
            name: STATISTICS,
            scope: InformationSchemaTableScope::Global,
        });
        provider.with_extra_table_factories(HashMap::from([(
            STATISTICS.to_ascii_uppercase(),
            factory,
        )]));
    }

    #[test]
    fn every_registered_information_schema_table_has_scope() {
        use InformationSchemaTableScope::{Catalog, Global, PublicGlobal};

        let manager: Arc<dyn CatalogManager> = MemoryCatalogManager::new();
        let backend = Arc::new(MemoryKvBackend::default());
        let factories: HashMap<_, InformationSchemaTableFactoryRef> = [
            ("future_catalog_table", Catalog),
            ("future_global_table", Global),
            ("future_public_table", PublicGlobal),
            (BUILD_INFO, Global),
        ]
        .into_iter()
        .map(|(name, scope)| {
            (
                name.to_string(),
                Arc::new(ScopedFactory { name, scope }) as _,
            )
        })
        .collect();
        let catalog_tables = [
            TABLES,
            VIEWS,
            SCHEMATA,
            COLUMNS,
            KEY_COLUMN_USAGE,
            TABLE_CONSTRAINTS,
            STATISTICS,
            FLOWS,
            FLOW_STATISTICS,
            TABLE_SEMANTICS,
            PARTITIONS,
            #[cfg(feature = "enterprise")]
            RECYCLE_BIN,
            "future_catalog_table",
        ];
        let public_global_tables = [
            ENGINES,
            CHARACTER_SETS,
            COLLATIONS,
            COLLATION_CHARACTER_SET_APPLICABILITY,
            "future_public_table",
        ];

        for (catalog, with_process_manager) in [
            (DEFAULT_CATALOG_NAME, true),
            (DEFAULT_CATALOG_NAME, false),
            ("tenant", true),
            ("tenant", false),
        ] {
            let provider = InformationSchemaProvider::new(
                catalog.to_string(),
                Arc::downgrade(&manager),
                Arc::new(FlowMetadataManager::new(backend.clone())),
                with_process_manager.then(|| Arc::new(ProcessManager::new(String::new(), None))),
                backend.clone(),
            );
            for name in [
                BUILD_INFO,
                ENGINES,
                CHARACTER_SETS,
                COLLATIONS,
                COLLATION_CHARACTER_SET_APPLICABILITY,
            ] {
                assert_eq!(
                    provider
                        .table(name)
                        .unwrap()
                        .table_info()
                        .meta
                        .options
                        .extra_options
                        .get(SEMANTIC_TABLE_SCOPE)
                        .map(String::as_str),
                    Some(PublicGlobal.as_str()),
                    "{catalog}.{name}"
                );
            }
            // An extension replacing a built-in supplies the replacement table's scope.
            let provider = provider.with_extra_table_factories(factories.clone());
            let expected_count =
                45 + usize::from(with_process_manager) + usize::from(cfg!(feature = "enterprise"))
                    - if catalog == DEFAULT_CATALOG_NAME {
                        0
                    } else {
                        9
                    };
            assert_eq!(provider.tables().len(), expected_count);
            for (name, table) in provider.tables() {
                let scope = if catalog_tables.contains(&name.as_str()) {
                    Catalog
                } else if public_global_tables.contains(&name.as_str()) {
                    PublicGlobal
                } else {
                    Global
                };
                assert_eq!(
                    table
                        .table_info()
                        .meta
                        .options
                        .extra_options
                        .get(SEMANTIC_TABLE_SCOPE)
                        .map(String::as_str),
                    Some(scope.as_str()),
                    "{catalog}.{name}"
                );
            }
            assert_eq!(
                provider.table(REGION_PEERS).is_some(),
                catalog == DEFAULT_CATALOG_NAME
            );
            assert_eq!(provider.table(PROCESS_LIST).is_some(), with_process_manager);
            if let Some(table) = provider.table(PROCESS_LIST) {
                assert!(table.schema().column_schema_by_name("catalog").is_some());
            }
        }
    }

    #[tokio::test]
    async fn newly_accessible_information_schema_tables_filter_catalogs() {
        let backend = Arc::new(MemoryKvBackend::default());
        let caches = LayeredCacheRegistryBuilder::default()
            .add_cache_registry(CacheRegistryBuilder::default().build())
            .add_cache_registry(build_fundamental_cache_registry(backend.clone()));
        let manager = KvBackendCatalogManagerBuilder::new(
            Arc::new(NoopInformationExtension),
            backend.clone(),
            Arc::new(
                with_default_composite_cache_registry(caches)
                    .unwrap()
                    .build(),
            ),
        )
        .build();
        let metadata = manager.table_metadata_manager_ref();
        let flow_metadata = FlowMetadataManager::new(backend.clone());
        for (catalog, name, id) in [
            ("tenant_a", "visible_a", 1024),
            ("tenant_b", "visible_b", 1025),
        ] {
            metadata
                .schema_manager()
                .create(SchemaNameKey::new(catalog, "public"), None, false)
                .await
                .unwrap();
            let mut info = test_create_table_task(name, id).table_info;
            info.catalog_name = catalog.to_string();
            info.meta
                .options
                .extra_options
                .insert(SEMANTIC_TABLE_SCOPE.to_string(), "catalog".to_string());
            metadata
                .create_table_metadata(
                    info,
                    TableRouteValue::physical(vec![]),
                    RegionWalOptions::default(),
                )
                .await
                .unwrap();
            let (txn, _) = flow_metadata
                .flow_name_manager()
                .build_create_txn(catalog, name, id)
                .unwrap();
            backend.txn(txn).await.unwrap();
        }

        for (catalog, visible, hidden) in [
            ("tenant_a", "visible_a", "visible_b"),
            ("tenant_b", "visible_b", "visible_a"),
        ] {
            for name in [TABLE_SEMANTICS, STATISTICS, FLOW_STATISTICS] {
                let table = manager
                    .table(catalog, INFORMATION_SCHEMA_NAME, name, None)
                    .await
                    .unwrap()
                    .unwrap();
                let batches = table
                    .scan_to_stream(ScanRequest::default())
                    .await
                    .unwrap()
                    .try_collect::<Vec<_>>()
                    .await
                    .unwrap();
                let output = batches
                    .iter()
                    .map(|batch| batch.pretty_print())
                    .collect::<Vec<_>>()
                    .join("\n");
                assert!(output.contains(visible), "{catalog}.{name}: {output}");
                assert!(!output.contains(hidden), "{catalog}.{name}: {output}");
            }
        }
        assert!(
            !manager
                .information_schema_provider()
                .tables()
                .contains_key("visible_a")
        );
    }

    #[test]
    fn test_compaction_tasks_build_plan() {
        let request = DatanodeInspectRequest {
            kind: DatanodeInspectKind::CompactionTasks,
            scan: ScanRequest {
                projection: Some(vec![0]),
                filters: vec![
                    datafusion::logical_expr::col("state")
                        .eq(datafusion::logical_expr::lit("running")),
                ],
                limit: Some(1),
                ..Default::default()
            },
        };
        let plan = request.build_plan().unwrap();
        assert_eq!(plan.schema().fields().len(), 1);
        assert!(
            plan.display_indent()
                .to_string()
                .contains("__compaction_tasks")
        );
    }

    #[test]
    fn test_datanode_inspect_region_info_build_plan() {
        let plan = DatanodeInspectRequest {
            kind: DatanodeInspectKind::RegionInfo,
            scan: ScanRequest::default(),
        }
        .build_plan()
        .unwrap();

        let LogicalPlan::TableScan(scan) = plan else {
            panic!("expected table scan");
        };
        assert_eq!(
            scan.table_name.to_string(),
            RegionInfoEntry::reserved_table_name_for_inspection()
        );
    }
}
