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

//! Information schema names and inspection hooks shared by the catalog and planner.

pub mod table_names;

use std::sync::Arc;

use common_error::ext::ErrorExt;
use common_meta::cluster::NodeInfo;
use common_meta::datanode::RegionStat;
use common_meta::key::flow::flow_state::FlowStat;
use common_procedure::ProcedureInfo;
use common_recordbatch::SendableRecordBatchStream;
use datafusion::error::DataFusionError;
use datafusion::logical_expr::LogicalPlan;
use datafusion::physical_plan::ExecutionPlan;
use datatypes::schema::SchemaRef;
use store_api::cache_inspect::{CacheEntry, SstCacheEntry};
use store_api::compaction_progress::CompactionProgressEntry;
use store_api::compaction_task::CompactionTaskEntry;
use store_api::region_info::RegionInfoEntry;
use store_api::sst_entry::{IndexMetaEntry, ManifestSstEntry, StorageSstEntry};
use store_api::storage::ScanRequest;

use crate::error::Error;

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
    /// Local cache budgets.
    Caches,
    /// File-cache residency of visible SSTs.
    SstCache,
    /// Live compaction cycles.
    CompactionTasks,
    /// Layout progress of the compaction time windows.
    CompactionProgress,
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
            DatanodeInspectKind::Caches => CacheEntry::build_plan(self.scan),
            DatanodeInspectKind::SstCache => SstCacheEntry::build_plan(self.scan),
            DatanodeInspectKind::CompactionTasks => CompactionTaskEntry::build_plan(self.scan),
            DatanodeInspectKind::CompactionProgress => {
                CompactionProgressEntry::build_plan(self.scan)
            }
            DatanodeInspectKind::SstManifest => ManifestSstEntry::build_plan(self.scan),
            DatanodeInspectKind::SstStorage => StorageSstEntry::build_plan(self.scan),
            DatanodeInspectKind::SstIndexMeta => IndexMetaEntry::build_plan(self.scan),
            DatanodeInspectKind::RegionInfo => RegionInfoEntry::build_plan(self.scan),
        }
    }
}

/// Column names of `information_schema.columns`.
pub mod columns {
    pub const TABLE_CATALOG: &str = "table_catalog";
    pub const TABLE_SCHEMA: &str = "table_schema";
    pub const TABLE_NAME: &str = "table_name";
    pub const COLUMN_NAME: &str = "column_name";
    pub const REGION_ID: &str = "region_id";
    pub const PEER_ID: &str = "peer_id";
    pub const COLLATION_NAME: &str = "collation_name";
    pub const COLUMN_KEY: &str = "column_key";
    pub const EXTRA: &str = "extra";
    pub const PRIVILEGES: &str = "privileges";
    // Extension field to keep greptime data type name
    pub const GREPTIME_DATA_TYPE: &str = "greptime_data_type";
    pub const DATA_TYPE: &str = "data_type";
    pub const SEMANTIC_TYPE: &str = "semantic_type";
    pub const COLUMN_DEFAULT: &str = "column_default";
    pub const IS_NULLABLE: &str = "is_nullable";
    pub const COLUMN_COMMENT: &str = "column_comment";
}

/// Column names of `information_schema.flow_statistics`.
///
/// The first six columns keep their original order and meaning. The columns
/// appended after them are runtime execution diagnostics read from the
/// per-flow execution summary reported by flownodes.
pub mod flow_statistics {
    pub const FLOW_ID: &str = "flow_id";
    pub const FLOW_NAME: &str = "flow_name";
    pub const START_TIME: &str = "start_time";
    pub const LAST_EXECUTION_TIME: &str = "last_execution_time";
    pub const UPTIME_SECONDS: &str = "uptime_seconds";
    pub const STATE_SIZE: &str = "state_size";
    pub const STATUS: &str = "status";
    pub const TRIGGER_TYPE: &str = "trigger_type";
    pub const LAST_SCHEDULED_TIME: &str = "last_scheduled_time";
    pub const LAST_START_TIME: &str = "last_start_time";
    pub const LAST_FINISH_TIME: &str = "last_finish_time";
    pub const LAST_SUCCESS_TIME: &str = "last_success_time";
    pub const LAST_ERROR_TIME: &str = "last_error_time";
    pub const LAST_DURATION_MS: &str = "last_duration_ms";
    pub const LAST_AFFECTED_ROWS: &str = "last_affected_rows";
    pub const LAST_ERROR_CODE: &str = "last_error_code";
    pub const LAST_ERROR_STAGE: &str = "last_error_stage";
    pub const LAST_ERROR_MESSAGE: &str = "last_error_message";
    pub const EXECUTION_COUNT: &str = "execution_count";
    pub const SUCCESS_COUNT: &str = "success_count";
    pub const FAILURE_COUNT: &str = "failure_count";
    pub const SKIPPED_COUNT: &str = "skipped_count";
    pub const FALLBACK_COUNT: &str = "fallback_count";
}

/// Column names of `information_schema.flows`.
pub mod flows {
    // The primary key is (flow_name, flow_id, table_catalog).
    pub const FLOW_NAME: &str = "flow_name";
    pub const FLOW_ID: &str = "flow_id";
    pub const STATE_SIZE: &str = "state_size";
    pub const TABLE_CATALOG: &str = "table_catalog";
    pub const FLOW_DEFINITION: &str = "flow_definition";
    pub const COMMENT: &str = "comment";
    pub const EXPIRE_AFTER: &str = "expire_after";
    pub const SOURCE_TABLE_IDS: &str = "source_table_ids";
    pub const SINK_TABLE_NAME: &str = "sink_table_name";
    pub const FLOWNODE_IDS: &str = "flownode_ids";
    pub const OPTIONS: &str = "options";
    pub const CREATED_TIME: &str = "created_time";
    pub const UPDATED_TIME: &str = "updated_time";
    pub const LAST_EXECUTION_TIME: &str = "last_execution_time";
    pub const SOURCE_TABLE_NAMES: &str = "source_table_names";
    pub const FLOWNODE_ADDRS: &str = "flownode_addrs";
}

/// Column names of `information_schema.process_list`.
pub mod process_list {
    pub const ID: &str = "id";
    pub const CATALOG: &str = "catalog";
    pub const SCHEMAS: &str = "schemas";
    pub const QUERY: &str = "query";
    pub const CLIENT: &str = "client";
    pub const FRONTEND: &str = "frontend";
    pub const START_TIMESTAMP: &str = "start_timestamp";
    pub const ELAPSED_TIME: &str = "elapsed_time";
}

/// Column names of `information_schema.region_peers`.
pub mod region_peers {
    pub const TABLE_CATALOG: &str = "table_catalog";
    pub const TABLE_SCHEMA: &str = "table_schema";
    pub const TABLE_NAME: &str = "table_name";
    pub const REGION_ID: &str = "region_id";
    pub const PEER_ID: &str = "peer_id";
    pub const IS_LEADER: &str = "is_leader";
}

/// Column names of `information_schema.schemata`.
pub mod schemata {
    pub const CATALOG_NAME: &str = "catalog_name";
    pub const SCHEMA_NAME: &str = "schema_name";
    /// The database options
    pub const SCHEMA_OPTS: &str = "options";
}

/// Column names of `information_schema.statistics`.
pub mod statistics {
    pub const TABLE_CATALOG: &str = "table_catalog";
    pub const TABLE_SCHEMA: &str = "table_schema";
    pub const TABLE_NAME: &str = "table_name";
    pub const NON_UNIQUE: &str = "non_unique";
    pub const INDEX_SCHEMA: &str = "index_schema";
    pub const INDEX_NAME: &str = "index_name";
    pub const SEQ_IN_INDEX: &str = "seq_in_index";
    pub const COLUMN_NAME: &str = "column_name";
    pub const COLLATION: &str = "collation";
    pub const CARDINALITY: &str = "cardinality";
    pub const SUB_PART: &str = "sub_part";
    pub const PACKED: &str = "packed";
    pub const NULLABLE: &str = "nullable";
    pub const INDEX_TYPE: &str = "index_type";
    pub const COMMENT: &str = "comment";
    pub const INDEX_COMMENT: &str = "index_comment";
    pub const IS_VISIBLE: &str = "is_visible";
    pub const EXPRESSION: &str = "expression";
    pub const GREPTIME_INDEX_TYPE: &str = "greptime_index_type";
}

/// Column names of `information_schema.tables`.
pub mod tables {
    pub const TABLE_CATALOG: &str = "table_catalog";
    pub const TABLE_SCHEMA: &str = "table_schema";
    pub const TABLE_NAME: &str = "table_name";
    pub const TABLE_TYPE: &str = "table_type";
    pub const VERSION: &str = "version";
    pub const ROW_FORMAT: &str = "row_format";
    pub const TABLE_ROWS: &str = "table_rows";
    pub const DATA_LENGTH: &str = "data_length";
    pub const INDEX_LENGTH: &str = "index_length";
    pub const MAX_DATA_LENGTH: &str = "max_data_length";
    pub const AVG_ROW_LENGTH: &str = "avg_row_length";
    pub const DATA_FREE: &str = "data_free";
    pub const AUTO_INCREMENT: &str = "auto_increment";
    pub const CREATE_TIME: &str = "create_time";
    pub const UPDATE_TIME: &str = "update_time";
    pub const CHECK_TIME: &str = "check_time";
    pub const TABLE_COLLATION: &str = "table_collation";
    pub const CHECKSUM: &str = "checksum";
    pub const CREATE_OPTIONS: &str = "create_options";
    pub const TABLE_COMMENT: &str = "table_comment";
    pub const MAX_INDEX_LENGTH: &str = "max_index_length";
    pub const TEMPORARY: &str = "temporary";
    pub const ENGINE: &str = "engine";
}
