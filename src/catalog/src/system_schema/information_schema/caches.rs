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

use std::sync::{Arc, Weak};

use common_catalog::consts::{
    INFORMATION_SCHEMA_NODE_CACHES_TABLE_ID, INFORMATION_SCHEMA_SSTS_CACHE_TABLE_ID,
};
use common_recordbatch::SendableRecordBatchStream;
use datafusion::physical_plan::ExecutionPlan;
use datatypes::schema::SchemaRef;
use store_api::cache_inspect::{CacheEntry, SstCacheEntry};
use store_api::storage::{ScanRequest, TableId};

use crate::CatalogManager;
use crate::error::Result;
use crate::information_schema::{
    DatanodeInspectKind, InformationSchemaTableScope, InformationTable, NODE_CACHES, SSTS_CACHE,
};
use crate::system_schema::SystemTable;
use crate::system_schema::utils;

/// Local cache inspection through the shared datanode scan path.
pub(crate) struct InformationSchemaCache {
    schema: SchemaRef,
    catalog_manager: Weak<dyn CatalogManager>,
    kind: DatanodeInspectKind,
    name: &'static str,
    id: TableId,
}

impl InformationSchemaCache {
    pub(crate) fn new(name: &str, catalog_manager: Weak<dyn CatalogManager>) -> Self {
        let (name, id, kind, schema) = match name {
            NODE_CACHES => (
                NODE_CACHES,
                INFORMATION_SCHEMA_NODE_CACHES_TABLE_ID,
                DatanodeInspectKind::Caches,
                CacheEntry::schema(),
            ),
            SSTS_CACHE => (
                SSTS_CACHE,
                INFORMATION_SCHEMA_SSTS_CACHE_TABLE_ID,
                DatanodeInspectKind::SstCache,
                SstCacheEntry::schema(),
            ),
            _ => unreachable!("only cache inspection tables are registered"),
        };
        Self {
            schema,
            catalog_manager,
            kind,
            name,
            id,
        }
    }
}

impl InformationTable for InformationSchemaCache {
    fn scope(&self) -> InformationSchemaTableScope {
        InformationSchemaTableScope::Global
    }
}

impl SystemTable for InformationSchemaCache {
    fn table_id(&self) -> TableId {
        self.id
    }

    fn table_name(&self) -> &'static str {
        self.name
    }

    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }

    fn to_stream(&self, request: ScanRequest) -> Result<SendableRecordBatchStream> {
        utils::inspect_stream(&self.catalog_manager, self.kind, &self.schema, request)
    }

    fn scan_plan(&self, request: ScanRequest) -> Result<Option<Arc<dyn ExecutionPlan>>> {
        utils::inspect_plan(&self.catalog_manager, self.kind, &self.schema, request)
    }
}
