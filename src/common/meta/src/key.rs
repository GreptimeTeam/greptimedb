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

//! This mod defines all the keys used in the metadata store (Metasrv).
//! Specifically, there are these kinds of keys:
//!
//! 1. Datanode table key: `__dn_table/{datanode_id}/{table_id}`
//!     - The value is a [DatanodeTableValue] struct; it contains `table_id` and the regions that
//!       belong to this Datanode.
//!     - This key is primary used in the startup of Datanode, to let Datanode know which tables
//!       and regions it should open.
//!
//! 2. Table info key: `__table_info/{table_id}`
//!     - The value is a [TableInfoValue] struct; it contains the whole table info (like column
//!       schemas).
//!     - This key is mainly used in constructing the table in Datanode and Frontend.
//!
//! 3. Catalog name key: `__catalog_name/{catalog_name}`
//!     - Indices all catalog names
//!
//! 4. Schema name key: `__schema_name/{catalog_name}/{schema_name}`
//!     - Indices all schema names belong to the {catalog_name}
//!
//! 5. Table name key: `__table_name/{catalog_name}/{schema_name}/{table_name}`
//!     - The value is a [TableNameValue] struct; it contains the table id.
//!     - Used in the table name to table id lookup.
//!
//! 6. Flow info key: `__flow/info/{flow_id}`
//!     - Stores metadata of the flow.
//!
//! 7. Flow route key: `__flow/route/{flow_id}/{partition_id}`
//!     - Stores route of the flow.
//!
//! 8. Flow name key: `__flow/name/{catalog}/{flow_name}`
//!     - Mapping {catalog}/{flow_name} to {flow_id}
//!
//! 9. Flownode flow key: `__flow/flownode/{flownode_id}/{flow_id}/{partition_id}`
//!     - Mapping {flownode_id} to {flow_id}
//!
//! 10. Table flow key: `__flow/source_table/{table_id}/{flownode_id}/{flow_id}/{partition_id}`
//!     - Mapping source table's {table_id} to {flownode_id}
//!     - Used in `Flownode` booting.
//!
//! 11. View info key: `__view_info/{view_id}`
//!     - The value is a [ViewInfoValue] struct; it contains the encoded logical plan.
//!     - This key is mainly used in constructing the view in Datanode and Frontend.
//!
//! 12. Kafka topic key: `__topic_name/kafka/{topic_name}`
//!     - The key is used to track existing topics in Kafka.
//!     - The value is a [TopicNameValue](crate::key::topic_name::TopicNameValue) struct; it contains the `pruned_entry_id` which represents
//!       the highest entry id that has been pruned from the remote WAL.
//!     - When a region uses this topic, it should start replaying entries from `pruned_entry_id + 1` (minimum available entry id).
//!
//! 13. Topic name to region map key `__topic_region/{topic_name}/{region_id}`
//!     - Mapping {topic_name} to {region_id}
//!
//! 14. Datanode epoch key: `__datanode_epoch/{datanode_id}`
//!     - The highest `node_epoch` the metasrv leader has accepted from the datanode
//!
//! All keys have related managers. The managers take care of the serialization and deserialization
//! of keys and values, and the interaction with the underlying KV store backend.
//!
//! To simplify the managers used in struct fields and function parameters, we define "unify"
//! table metadata manager: [TableMetadataManager]
//! and flow metadata manager: [FlowMetadataManager](crate::key::flow::FlowMetadataManager).
//! It contains all the managers defined above. It's recommended to just use this manager only.
//!
//! The whole picture of flow keys will be like this:
//!
//! __flow/
//!   info/
//!     {flow_id}
//!   route/
//!     {flow_id}/
//!      {partition_id}
//!
//!    name/
//!      {catalog_name}
//!        {flow_name}
//!
//!    flownode/
//!      {flownode_id}/
//!        {flow_id}/
//!          {partition_id}
//!
//!    source_table/
//!      {table_id}/
//!        {flownode_id}/
//!          {flow_id}/
//!            {partition_id}

pub mod catalog_name;
pub mod datanode_epoch;
pub mod datanode_table;
pub mod flow;
pub mod node_address;
pub mod runtime_switch;
mod schema_metadata_manager;
pub mod schema_name;
pub mod table_info;
pub mod table_name;
pub mod table_repart;
pub mod table_route;
#[cfg(any(test, feature = "testing"))]
pub mod test_utils;
pub mod tombstone;
pub mod topic_name;
pub mod topic_region;
pub mod txn_helper;
pub mod view_info;

use std::collections::{BTreeMap, HashMap, HashSet};
use std::fmt::Debug;
use std::ops::{Deref, DerefMut};
use std::sync::Arc;

use bytes::Bytes;
use common_base::regex_pattern::NAME_PATTERN;
use common_catalog::consts::{
    DEFAULT_CATALOG_NAME, DEFAULT_PRIVATE_SCHEMA_NAME, DEFAULT_SCHEMA_NAME, INFORMATION_SCHEMA_NAME,
};
use common_telemetry::warn;
use common_wal::options::WalOptions;
use datanode_table::{DatanodeTableKey, DatanodeTableManager, DatanodeTableValue};
use flow::flow_route::FlowRouteValue;
use flow::table_flow::TableFlowValue;
use futures_util::TryStreamExt;
use futures_util::stream::BoxStream;
use lazy_static::lazy_static;
use regex::Regex;
pub use schema_metadata_manager::{SchemaMetadataManager, SchemaMetadataManagerRef};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use snafu::{OptionExt, ResultExt, ensure};
use store_api::storage::{RegionId, RegionNumber};
use table::metadata::{TableId, TableInfo};
use table::table_name::TableName;
use table_info::{TableInfoKey, TableInfoManager, TableInfoValue};
use table_name::{TableNameKey, TableNameManager, TableNameValue};
use topic_name::TopicNameManager;
use topic_region::{TopicRegionKey, TopicRegionManager};
use view_info::{ViewInfoKey, ViewInfoManager, ViewInfoValue};

use self::catalog_name::{CatalogManager, CatalogNameKey, CatalogNameValue};
use self::datanode_epoch::DatanodeEpochValue;
use self::datanode_table::RegionInfo;
use self::flow::flow_info::FlowInfoValue;
use self::flow::flow_name::FlowNameValue;
use self::schema_name::{SchemaManager, SchemaNameKey, SchemaNameValue};
use self::table_route::{TableRouteManager, TableRouteValue};
use self::tombstone::TombstoneManager;
use crate::DatanodeId;
use crate::error::{self, Result, SerdeJsonSnafu};
use crate::key::flow::flow_state::FlowStateValue;
use crate::key::node_address::NodeAddressValue;
use crate::key::table_repart::{TableRepartKey, TableRepartManager};
use crate::key::table_route::TableRouteKey;
use crate::key::topic_region::TopicRegionValue;
use crate::key::txn_helper::TxnOpGetResponseSet;
use crate::kv_backend::KvBackendRef;
use crate::kv_backend::txn::{Compare, CompareOp, Txn, TxnOp};
use crate::rpc::KeyValue;
use crate::rpc::router::{LeaderState, RegionRoute, region_distribution};
use crate::rpc::store::{BatchDeleteRequest, BatchGetRequest, PutRequest};
use crate::state_store::PoisonValue;
use crate::wal_provider::RegionWalOptions;

pub const TOPIC_NAME_PATTERN: &str = r"[a-zA-Z0-9_:-][a-zA-Z0-9_:\-\.@#]*";
pub const LEGACY_MAINTENANCE_KEY: &str = "__maintenance";
pub const MAINTENANCE_KEY: &str = "__switches/maintenance";
pub const REPARTITION_GC_REQUIRED_KEY: &str = "__requirements/gc/repartition";
pub const PAUSE_PROCEDURE_KEY: &str = "__switches/pause_procedure";
pub const RECOVERY_MODE_KEY: &str = "__switches/recovery";

pub const DATANODE_TABLE_KEY_PREFIX: &str = "__dn_table";
pub const DATANODE_EPOCH_KEY_PREFIX: &str = "__datanode_epoch";
pub const TABLE_INFO_KEY_PREFIX: &str = "__table_info";
pub const VIEW_INFO_KEY_PREFIX: &str = "__view_info";
pub const TABLE_NAME_KEY_PREFIX: &str = "__table_name";
pub const CATALOG_NAME_KEY_PREFIX: &str = "__catalog_name";
pub const SCHEMA_NAME_KEY_PREFIX: &str = "__schema_name";
pub const TABLE_ROUTE_PREFIX: &str = "__table_route";
pub const TABLE_REPART_PREFIX: &str = "__table_repart";
pub const NODE_ADDRESS_PREFIX: &str = "__node_address";
pub const KAFKA_TOPIC_KEY_PREFIX: &str = "__topic_name/kafka";
// The legacy topic key prefix is used to store the topic name in previous versions.
pub const LEGACY_TOPIC_KEY_PREFIX: &str = "__created_wal_topics/kafka";
pub const TOPIC_REGION_PREFIX: &str = "__topic_region";

/// The election key.
pub const ELECTION_KEY: &str = "__metasrv_election";
/// The root key of metasrv election candidates.
pub const CANDIDATES_ROOT: &str = "__metasrv_election_candidates/";

/// The keys with these prefixes will be loaded into the cache when the leader starts.
pub const CACHE_KEY_PREFIXES: [&str; 6] = [
    TABLE_NAME_KEY_PREFIX,
    CATALOG_NAME_KEY_PREFIX,
    SCHEMA_NAME_KEY_PREFIX,
    TABLE_ROUTE_PREFIX,
    NODE_ADDRESS_PREFIX,
    DATANODE_EPOCH_KEY_PREFIX,
];

/// A set of regions with the same role.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize)]
pub struct RegionRoleSet {
    /// Leader regions.
    pub leader_regions: Vec<RegionNumber>,
    /// Follower regions.
    pub follower_regions: Vec<RegionNumber>,
}

impl<'de> Deserialize<'de> for RegionRoleSet {
    fn deserialize<D>(deserializer: D) -> std::result::Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        #[derive(Deserialize)]
        #[serde(untagged)]
        enum RegionRoleSetOrLeaderOnly {
            Full {
                leader_regions: Vec<RegionNumber>,
                follower_regions: Vec<RegionNumber>,
            },
            LeaderOnly(Vec<RegionNumber>),
        }
        match RegionRoleSetOrLeaderOnly::deserialize(deserializer)? {
            RegionRoleSetOrLeaderOnly::Full {
                leader_regions,
                follower_regions,
            } => Ok(RegionRoleSet::new(leader_regions, follower_regions)),
            RegionRoleSetOrLeaderOnly::LeaderOnly(leader_regions) => {
                Ok(RegionRoleSet::new(leader_regions, vec![]))
            }
        }
    }
}

impl RegionRoleSet {
    /// Create a new region role set.
    pub fn new(leader_regions: Vec<RegionNumber>, follower_regions: Vec<RegionNumber>) -> Self {
        Self {
            leader_regions,
            follower_regions,
        }
    }

    /// Add a leader region to the set.
    pub fn add_leader_region(&mut self, region_number: RegionNumber) {
        self.leader_regions.push(region_number);
    }

    /// Add a follower region to the set.
    pub fn add_follower_region(&mut self, region_number: RegionNumber) {
        self.follower_regions.push(region_number);
    }

    /// Sort the regions.
    pub fn sort(&mut self) {
        self.follower_regions.sort();
        self.leader_regions.sort();
    }
}

/// The distribution of regions.
///
/// The key is the datanode id, the value is the region role set.
pub type RegionDistribution = BTreeMap<DatanodeId, RegionRoleSet>;

/// The id of flow.
pub type FlowId = u32;
/// The partition of flow.
pub type FlowPartitionId = u32;

lazy_static! {
    pub static ref TOPIC_NAME_PATTERN_REGEX: Regex = Regex::new(TOPIC_NAME_PATTERN).unwrap();
}

lazy_static! {
    static ref TABLE_INFO_KEY_PATTERN: Regex =
        Regex::new(&format!("^{TABLE_INFO_KEY_PREFIX}/([0-9]+)$")).unwrap();
}

lazy_static! {
    static ref VIEW_INFO_KEY_PATTERN: Regex =
        Regex::new(&format!("^{VIEW_INFO_KEY_PREFIX}/([0-9]+)$")).unwrap();
}

lazy_static! {
    static ref TABLE_ROUTE_KEY_PATTERN: Regex =
        Regex::new(&format!("^{TABLE_ROUTE_PREFIX}/([0-9]+)$")).unwrap();
}

lazy_static! {
    pub(crate) static ref TABLE_REPART_KEY_PATTERN: Regex =
        Regex::new(&format!("^{TABLE_REPART_PREFIX}/([0-9]+)$")).unwrap();
}

lazy_static! {
    static ref DATANODE_TABLE_KEY_PATTERN: Regex =
        Regex::new(&format!("^{DATANODE_TABLE_KEY_PREFIX}/([0-9]+)/([0-9]+)$")).unwrap();
}

lazy_static! {
    static ref TABLE_NAME_KEY_PATTERN: Regex = Regex::new(&format!(
        "^{TABLE_NAME_KEY_PREFIX}/({NAME_PATTERN})/({NAME_PATTERN})/({NAME_PATTERN})$"
    ))
    .unwrap();
}

lazy_static! {
    /// CATALOG_NAME_KEY: {CATALOG_NAME_KEY_PREFIX}/{catalog_name}
    static ref CATALOG_NAME_KEY_PATTERN: Regex = Regex::new(&format!(
        "^{CATALOG_NAME_KEY_PREFIX}/({NAME_PATTERN})$"
    ))
        .unwrap();
}

lazy_static! {
    /// SCHEMA_NAME_KEY: {SCHEMA_NAME_KEY_PREFIX}/{catalog_name}/{schema_name}
    static ref SCHEMA_NAME_KEY_PATTERN:Regex=Regex::new(&format!(
        "^{SCHEMA_NAME_KEY_PREFIX}/({NAME_PATTERN})/({NAME_PATTERN})$"
    ))
        .unwrap();
}

lazy_static! {
    static ref NODE_ADDRESS_PATTERN: Regex =
        Regex::new(&format!("^{NODE_ADDRESS_PREFIX}/([0-9]+)/([0-9]+)$")).unwrap();
}

lazy_static! {
    pub static ref KAFKA_TOPIC_KEY_PATTERN: Regex =
        Regex::new(&format!("^{KAFKA_TOPIC_KEY_PREFIX}/(.*)$")).unwrap();
}

lazy_static! {
    pub static ref TOPIC_REGION_PATTERN: Regex = Regex::new(&format!(
        "^{TOPIC_REGION_PREFIX}/({TOPIC_NAME_PATTERN})/([0-9]+)$"
    ))
    .unwrap();
}

/// The key of metadata.
pub trait MetadataKey<'a, T> {
    fn to_bytes(&self) -> Vec<u8>;

    fn from_bytes(bytes: &'a [u8]) -> Result<T>;
}

#[derive(Debug, Clone, PartialEq)]
pub struct BytesAdapter(Vec<u8>);

impl From<Vec<u8>> for BytesAdapter {
    fn from(value: Vec<u8>) -> Self {
        Self(value)
    }
}

impl<'a> MetadataKey<'a, BytesAdapter> for BytesAdapter {
    fn to_bytes(&self) -> Vec<u8> {
        self.0.clone()
    }

    fn from_bytes(bytes: &'a [u8]) -> Result<BytesAdapter> {
        Ok(BytesAdapter(bytes.to_vec()))
    }
}

pub(crate) trait MetadataKeyGetTxnOp {
    fn build_get_op(
        &self,
    ) -> (
        TxnOp,
        impl for<'a> FnMut(&'a mut TxnOpGetResponseSet) -> Option<Vec<u8>>,
    );
}

pub trait MetadataValue {
    fn try_from_raw_value(raw_value: &[u8]) -> Result<Self>
    where
        Self: Sized;

    fn try_as_raw_value(&self) -> Result<Vec<u8>>;
}

pub type TableMetadataManagerRef = Arc<TableMetadataManager>;

pub struct TableMetadataManager {
    table_name_manager: TableNameManager,
    table_info_manager: TableInfoManager,
    view_info_manager: ViewInfoManager,
    datanode_table_manager: DatanodeTableManager,
    catalog_manager: CatalogManager,
    schema_manager: SchemaManager,
    table_route_manager: TableRouteManager,
    table_repart_manager: TableRepartManager,
    tombstone_manager: TombstoneManager,
    topic_name_manager: TopicNameManager,
    topic_region_manager: TopicRegionManager,
    kv_backend: KvBackendRef,
}

#[macro_export]
macro_rules! ensure_values {
    ($got:expr, $expected_value:expr, $name:expr) => {
        ensure!(
            $got == $expected_value,
            error::UnexpectedSnafu {
                err_msg: format!(
                    "Reads the different value: {:?} during {}, expected: {:?}",
                    $got, $name, $expected_value
                )
            }
        );
    };
}

/// A struct containing a deserialized value(`inner`) and an original bytes.
///
/// - Serialize behaviors:
///
/// The `inner` field will be ignored.
///
/// - Deserialize behaviors:
///
/// The `inner` field will be deserialized from the `bytes` field.
pub struct DeserializedValueWithBytes<T: DeserializeOwned + Serialize> {
    // The original bytes of the inner.
    bytes: Bytes,
    // The value was deserialized from the original bytes.
    inner: T,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DroppedTableName {
    /// Table id stored in the tombstoned table-name mapping.
    pub table_id: TableId,
    /// Original fully qualified table name.
    pub table_name: TableName,
    /// Unix timestamp in milliseconds when this table was soft-dropped.
    pub dropped_at: Option<i64>,
    /// Fixed automatic-GC deadline in Unix milliseconds.
    pub retention_expires_at: Option<i64>,
    /// Unique identity of this soft-drop generation.
    pub drop_generation: Option<String>,
    /// Whether an automatic purge has durably claimed this dropped table.
    pub purging: bool,
}

#[derive(Debug, Clone)]
pub struct DroppedTableMetadata {
    /// Table id of the dropped table.
    pub table_id: TableId,
    /// Original fully qualified table name.
    pub table_name: TableName,
    /// Tombstoned table info value.
    pub table_info_value: TableInfoValue,
    /// Tombstoned table route value.
    pub table_route_value: TableRouteValue,
    /// Per-region WAL options recovered from tombstoned datanode metadata.
    pub region_wal_options: HashMap<RegionNumber, WalOptions>,
    /// Unix timestamp in milliseconds when this table was soft-dropped.
    pub dropped_at: Option<i64>,
    /// Fixed automatic-GC deadline in Unix milliseconds.
    pub retention_expires_at: Option<i64>,
    /// Unique identity of this soft-drop generation.
    pub drop_generation: Option<String>,
}

/// Lifecycle markers stored with a logically deleted table.
pub struct DroppedTableLifecycle<'a> {
    pub dropped_at: Option<i64>,
    pub retention_expires_at: Option<i64>,
    pub drop_generation: Option<&'a str>,
}

const DROPPED_AT_KEY_PREFIX: &str = "__dropped_at";
const RETENTION_EXPIRES_AT_KEY_PREFIX: &str = "__retention_expires_at";
const DROP_GENERATION_KEY_PREFIX: &str = "__drop_generation";
const PURGING_KEY_PREFIX: &str = "__purging";

pub(crate) fn dropped_at_key(table_id: TableId) -> Vec<u8> {
    format!("{DROPPED_AT_KEY_PREFIX}/{table_id}").into_bytes()
}

pub(crate) fn retention_expires_at_key(table_id: TableId) -> Vec<u8> {
    format!("{RETENTION_EXPIRES_AT_KEY_PREFIX}/{table_id}").into_bytes()
}

pub(crate) fn drop_generation_key(table_id: TableId) -> Vec<u8> {
    format!("{DROP_GENERATION_KEY_PREFIX}/{table_id}").into_bytes()
}

pub(crate) fn purging_key(table_id: TableId) -> Vec<u8> {
    format!("{PURGING_KEY_PREFIX}/{table_id}").into_bytes()
}

impl<T: DeserializeOwned + Serialize> Deref for DeserializedValueWithBytes<T> {
    type Target = T;

    fn deref(&self) -> &Self::Target {
        &self.inner
    }
}

impl<T: DeserializeOwned + Serialize> DerefMut for DeserializedValueWithBytes<T> {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.inner
    }
}

impl<T: DeserializeOwned + Serialize + Debug> Debug for DeserializedValueWithBytes<T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "DeserializedValueWithBytes(inner: {:?}, bytes: {:?})",
            self.inner, self.bytes
        )
    }
}

impl<T: DeserializeOwned + Serialize> Serialize for DeserializedValueWithBytes<T> {
    /// - Serialize behaviors:
    ///
    /// The `inner` field will be ignored.
    fn serialize<S>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        // Safety: The original bytes are always JSON encoded.
        // It's more efficiently than `serialize_bytes`.
        serializer.serialize_str(&String::from_utf8_lossy(&self.bytes))
    }
}

impl<'de, T: DeserializeOwned + Serialize + MetadataValue> Deserialize<'de>
    for DeserializedValueWithBytes<T>
{
    /// - Deserialize behaviors:
    ///
    /// The `inner` field will be deserialized from the `bytes` field.
    fn deserialize<D>(deserializer: D) -> std::result::Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        let buf = String::deserialize(deserializer)?;
        let bytes = Bytes::from(buf);

        let value = DeserializedValueWithBytes::from_inner_bytes(bytes)
            .map_err(|err| serde::de::Error::custom(err.to_string()))?;

        Ok(value)
    }
}

impl<T: Serialize + DeserializeOwned + Clone> Clone for DeserializedValueWithBytes<T> {
    fn clone(&self) -> Self {
        Self {
            bytes: self.bytes.clone(),
            inner: self.inner.clone(),
        }
    }
}

impl<T: Serialize + DeserializeOwned + MetadataValue> DeserializedValueWithBytes<T> {
    /// Returns a struct containing a deserialized value and an original `bytes`.
    /// It accepts original bytes of inner.
    pub fn from_inner_bytes(bytes: Bytes) -> Result<Self> {
        let inner = T::try_from_raw_value(&bytes)?;
        Ok(Self { bytes, inner })
    }

    /// Returns a struct containing a deserialized value and an original `bytes`.
    /// It accepts original bytes of inner.
    pub fn from_inner_slice(bytes: &[u8]) -> Result<Self> {
        Self::from_inner_bytes(Bytes::copy_from_slice(bytes))
    }

    pub fn into_inner(self) -> T {
        self.inner
    }

    pub fn get_inner_ref(&self) -> &T {
        &self.inner
    }

    /// Returns original `bytes`
    pub fn get_raw_bytes(&self) -> Vec<u8> {
        self.bytes.to_vec()
    }

    #[cfg(any(test, feature = "testing"))]
    pub fn from_inner(inner: T) -> Self {
        let bytes = serde_json::to_vec(&inner).unwrap();

        Self {
            bytes: Bytes::from(bytes),
            inner,
        }
    }
}

impl TableMetadataManager {
    pub fn new(kv_backend: KvBackendRef) -> Self {
        TableMetadataManager {
            table_name_manager: TableNameManager::new(kv_backend.clone()),
            table_info_manager: TableInfoManager::new(kv_backend.clone()),
            view_info_manager: ViewInfoManager::new(kv_backend.clone()),
            datanode_table_manager: DatanodeTableManager::new(kv_backend.clone()),
            catalog_manager: CatalogManager::new(kv_backend.clone()),
            schema_manager: SchemaManager::new(kv_backend.clone()),
            table_route_manager: TableRouteManager::new(kv_backend.clone()),
            table_repart_manager: TableRepartManager::new(kv_backend.clone()),
            tombstone_manager: TombstoneManager::new(kv_backend.clone()),
            topic_name_manager: TopicNameManager::new(kv_backend.clone()),
            topic_region_manager: TopicRegionManager::new(kv_backend.clone()),
            kv_backend,
        }
    }

    /// Creates a new `TableMetadataManager` with a custom tombstone prefix.
    pub fn new_with_custom_tombstone_prefix(
        kv_backend: KvBackendRef,
        tombstone_prefix: &str,
    ) -> Self {
        Self {
            table_name_manager: TableNameManager::new(kv_backend.clone()),
            table_info_manager: TableInfoManager::new(kv_backend.clone()),
            view_info_manager: ViewInfoManager::new(kv_backend.clone()),
            datanode_table_manager: DatanodeTableManager::new(kv_backend.clone()),
            catalog_manager: CatalogManager::new(kv_backend.clone()),
            schema_manager: SchemaManager::new(kv_backend.clone()),
            table_route_manager: TableRouteManager::new(kv_backend.clone()),
            table_repart_manager: TableRepartManager::new(kv_backend.clone()),
            tombstone_manager: TombstoneManager::new_with_prefix(
                kv_backend.clone(),
                tombstone_prefix,
            ),
            topic_name_manager: TopicNameManager::new(kv_backend.clone()),
            topic_region_manager: TopicRegionManager::new(kv_backend.clone()),
            kv_backend,
        }
    }

    pub async fn init(&self) -> Result<()> {
        let catalog_name = CatalogNameKey::new(DEFAULT_CATALOG_NAME);

        self.catalog_manager().create(catalog_name, true).await?;

        let internal_schemas = [
            DEFAULT_SCHEMA_NAME,
            INFORMATION_SCHEMA_NAME,
            DEFAULT_PRIVATE_SCHEMA_NAME,
        ];

        for schema_name in internal_schemas {
            let schema_key = SchemaNameKey::new(DEFAULT_CATALOG_NAME, schema_name);

            self.schema_manager().create(schema_key, None, true).await?;
        }

        Ok(())
    }

    pub fn table_name_manager(&self) -> &TableNameManager {
        &self.table_name_manager
    }

    pub fn table_info_manager(&self) -> &TableInfoManager {
        &self.table_info_manager
    }

    pub fn view_info_manager(&self) -> &ViewInfoManager {
        &self.view_info_manager
    }

    pub fn datanode_table_manager(&self) -> &DatanodeTableManager {
        &self.datanode_table_manager
    }

    pub fn catalog_manager(&self) -> &CatalogManager {
        &self.catalog_manager
    }

    pub fn schema_manager(&self) -> &SchemaManager {
        &self.schema_manager
    }

    pub fn table_route_manager(&self) -> &TableRouteManager {
        &self.table_route_manager
    }

    pub fn table_repart_manager(&self) -> &TableRepartManager {
        &self.table_repart_manager
    }

    pub fn topic_name_manager(&self) -> &TopicNameManager {
        &self.topic_name_manager
    }

    pub fn topic_region_manager(&self) -> &TopicRegionManager {
        &self.topic_region_manager
    }

    pub fn kv_backend(&self) -> &KvBackendRef {
        &self.kv_backend
    }

    pub async fn get_full_table_info(
        &self,
        table_id: TableId,
    ) -> Result<(
        Option<DeserializedValueWithBytes<TableInfoValue>>,
        Option<DeserializedValueWithBytes<TableRouteValue>>,
    )> {
        let table_info_key = TableInfoKey::new(table_id);
        let table_route_key = TableRouteKey::new(table_id);
        let (table_info_txn, table_info_filter) = table_info_key.build_get_op();
        let (table_route_txn, table_route_filter) = table_route_key.build_get_op();

        let txn = Txn::new().and_then(vec![table_info_txn, table_route_txn]);
        let mut res = self.kv_backend.txn(txn).await?;
        let mut set = TxnOpGetResponseSet::from(&mut res.responses);
        let table_info_value = TxnOpGetResponseSet::decode_with(table_info_filter)(&mut set)?;
        let mut table_route_value = TxnOpGetResponseSet::decode_with(table_route_filter)(&mut set)?;
        if let Some(table_route_value) = &mut table_route_value {
            self.table_route_manager()
                .table_route_storage()
                .remap_table_route(table_route_value)
                .await?;
        }
        Ok((table_info_value, table_route_value))
    }

    /// Creates metadata for view and returns an error if different metadata exists.
    /// The caller MUST ensure it has the exclusive access to `TableNameKey`.
    /// Parameters include:
    /// - `view_info`: the encoded logical plan
    /// - `table_names`: the resolved fully table names in logical plan
    /// - `columns`: the view columns
    /// - `plan_columns`: the original plan columns
    /// - `definition`: The SQL to create the view
    ///
    pub async fn create_view_metadata(
        &self,
        view_info: TableInfo,
        raw_logical_plan: Vec<u8>,
        table_names: HashSet<TableName>,
        columns: Vec<String>,
        plan_columns: Vec<String>,
        definition: String,
    ) -> Result<()> {
        let view_id = view_info.ident.table_id;

        // Creates view name.
        let view_name = TableNameKey::new(
            &view_info.catalog_name,
            &view_info.schema_name,
            &view_info.name,
        );
        let create_table_name_txn = self
            .table_name_manager()
            .build_create_txn(&view_name, view_id)?;

        // Creates table info.
        let table_info_value = TableInfoValue::new(view_info);

        let (create_table_info_txn, on_create_table_info_failure) = self
            .table_info_manager()
            .build_create_txn(view_id, &table_info_value)?;

        // Creates view info
        let view_info_value = ViewInfoValue::new(
            raw_logical_plan.into(),
            table_names,
            columns,
            plan_columns,
            definition,
        );
        let (create_view_info_txn, on_create_view_info_failure) = self
            .view_info_manager()
            .build_create_txn(view_id, &view_info_value)?;

        let txn = Txn::merge_all(vec![
            create_table_name_txn,
            create_table_info_txn,
            create_view_info_txn,
        ]);

        let mut r = self.kv_backend.txn(txn).await?;

        // Checks whether metadata was already created.
        if !r.succeeded {
            let mut set = TxnOpGetResponseSet::from(&mut r.responses);
            let remote_table_info = on_create_table_info_failure(&mut set)?
                .context(error::UnexpectedSnafu {
                    err_msg: "Reads the empty table info in comparing operation of creating table metadata",
                })?
                .into_inner();

            let remote_view_info = on_create_view_info_failure(&mut set)?
                .context(error::UnexpectedSnafu {
                    err_msg: "Reads the empty view info in comparing operation of creating view metadata",
                })?
                .into_inner();

            let op_name = "the creating view metadata";
            ensure_values!(remote_table_info, table_info_value, op_name);
            ensure_values!(remote_view_info, view_info_value, op_name);
        }

        Ok(())
    }

    /// Creates metadata for table and returns an error if different metadata exists.
    /// The caller MUST ensure it has the exclusive access to `TableNameKey`.
    pub async fn create_table_metadata(
        &self,
        table_info: TableInfo,
        table_route_value: TableRouteValue,
        region_wal_options: RegionWalOptions,
    ) -> Result<()> {
        let table_id = table_info.ident.table_id;
        let engine = table_info.meta.engine.clone();

        // Creates table name.
        let table_name = TableNameKey::new(
            &table_info.catalog_name,
            &table_info.schema_name,
            &table_info.name,
        );
        let create_table_name_txn = self
            .table_name_manager()
            .build_create_txn(&table_name, table_id)?;

        let region_options = table_info.to_region_options();
        // Creates table info.
        let table_info_value = TableInfoValue::new(table_info);
        let (create_table_info_txn, on_create_table_info_failure) = self
            .table_info_manager()
            .build_create_txn(table_id, &table_info_value)?;

        let (create_table_route_txn, on_create_table_route_failure) = self
            .table_route_manager()
            .table_route_storage()
            .build_create_txn(table_id, &table_route_value)?;

        let create_topic_region_txn = self
            .topic_region_manager
            .build_create_txn(table_id, &region_wal_options)?;

        let mut txn = Txn::merge_all(vec![
            create_table_name_txn,
            create_table_info_txn,
            create_table_route_txn,
            create_topic_region_txn,
        ]);

        if let TableRouteValue::Physical(x) = &table_route_value {
            let region_storage_path = table_info_value.region_storage_path();
            let create_datanode_table_txn = self.datanode_table_manager().build_create_txn(
                table_id,
                &engine,
                &region_storage_path,
                region_options,
                region_wal_options,
                region_distribution(&x.region_routes),
            )?;
            txn = txn.merge(create_datanode_table_txn);
        }

        let mut r = self.kv_backend.txn(txn).await?;

        // Checks whether metadata was already created.
        if !r.succeeded {
            let mut set = TxnOpGetResponseSet::from(&mut r.responses);
            let remote_table_info = on_create_table_info_failure(&mut set)?
                .context(error::UnexpectedSnafu {
                    err_msg: "Reads the empty table info in comparing operation of creating table metadata",
                })?
                .into_inner();

            let remote_table_route = on_create_table_route_failure(&mut set)?
                .context(error::UnexpectedSnafu {
                    err_msg: "Reads the empty table route in comparing operation of creating table metadata",
                })?
                .into_inner();

            let op_name = "the creating table metadata";
            ensure_values!(remote_table_info, table_info_value, op_name);
            ensure_values!(remote_table_route, table_route_value, op_name);
        }

        Ok(())
    }

    pub fn create_logical_tables_metadata_chunk_size(&self) -> Result<usize> {
        // The batch size is max_txn_size / 3 because the size of the `tables_data`
        // is 3 times the size of the `tables_data`.
        Ok(self.max_txn_ops()? / 3)
    }

    /// Creates metadata for multiple logical tables and return an error if different metadata exists.
    pub async fn create_logical_tables_metadata(
        &self,
        tables_data: Vec<(TableInfo, TableRouteValue)>,
    ) -> Result<()> {
        let len = tables_data.len();
        let mut txns = Vec::with_capacity(3 * len);
        struct OnFailure<F1, R1, F2, R2>
        where
            F1: FnOnce(&mut TxnOpGetResponseSet) -> R1,
            F2: FnOnce(&mut TxnOpGetResponseSet) -> R2,
        {
            table_info_value: TableInfoValue,
            on_create_table_info_failure: F1,
            table_route_value: TableRouteValue,
            on_create_table_route_failure: F2,
        }
        let mut on_failures = Vec::with_capacity(len);
        for (table_info, table_route_value) in tables_data {
            let table_id = table_info.ident.table_id;

            // Creates table name.
            let table_name = TableNameKey::new(
                &table_info.catalog_name,
                &table_info.schema_name,
                &table_info.name,
            );
            let create_table_name_txn = self
                .table_name_manager()
                .build_create_txn(&table_name, table_id)?;
            txns.push(create_table_name_txn);

            // Creates table info.
            let table_info_value = TableInfoValue::new(table_info);
            let (create_table_info_txn, on_create_table_info_failure) =
                self.table_info_manager()
                    .build_create_txn(table_id, &table_info_value)?;
            txns.push(create_table_info_txn);

            let (create_table_route_txn, on_create_table_route_failure) = self
                .table_route_manager()
                .table_route_storage()
                .build_create_txn(table_id, &table_route_value)?;
            txns.push(create_table_route_txn);

            on_failures.push(OnFailure {
                table_info_value,
                on_create_table_info_failure,
                table_route_value,
                on_create_table_route_failure,
            });
        }

        let txn = Txn::merge_all(txns);
        let mut r = self.kv_backend.txn(txn).await?;

        // Checks whether metadata was already created.
        if !r.succeeded {
            let mut set = TxnOpGetResponseSet::from(&mut r.responses);
            for on_failure in on_failures {
                let remote_table_info = (on_failure.on_create_table_info_failure)(&mut set)?
                    .context(error::UnexpectedSnafu {
                        err_msg: "Reads the empty table info in comparing operation of creating table metadata",
                    })?
                    .into_inner();

                let remote_table_route = (on_failure.on_create_table_route_failure)(&mut set)?
                    .context(error::UnexpectedSnafu {
                        err_msg: "Reads the empty table route in comparing operation of creating table metadata",
                    })?
                    .into_inner();

                let op_name = "the creating logical tables metadata";
                ensure_values!(remote_table_info, on_failure.table_info_value, op_name);
                ensure_values!(remote_table_route, on_failure.table_route_value, op_name);
            }
        }

        Ok(())
    }

    const TABLE_IDENTITY_KEYS: usize = 4;

    /// Keys shared by physical and logical tables, independent of region placement.
    pub(crate) fn table_identity_keys(
        table_id: TableId,
        table_name: &TableName,
    ) -> [Vec<u8>; Self::TABLE_IDENTITY_KEYS] {
        [
            TableNameKey::new(
                &table_name.catalog_name,
                &table_name.schema_name,
                &table_name.table_name,
            )
            .to_bytes(),
            TableInfoKey::new(table_id).to_bytes(),
            TableRouteKey::new(table_id).to_bytes(),
            TableRepartKey::new(table_id).to_bytes(),
        ]
    }

    fn table_metadata_keys(
        &self,
        table_id: TableId,
        table_name: &TableName,
        table_route_value: &TableRouteValue,
        region_wal_options: &HashMap<RegionNumber, WalOptions>,
    ) -> Result<Vec<Vec<u8>>> {
        // Builds keys
        let datanode_ids = if table_route_value.is_physical() {
            region_distribution(table_route_value.region_routes()?)
                .into_keys()
                .collect()
        } else {
            vec![]
        };
        let mut keys = Vec::from(Self::table_identity_keys(table_id, table_name));
        let datanode_table_keys = datanode_ids
            .into_iter()
            .map(|datanode_id| DatanodeTableKey::new(datanode_id, table_id))
            .collect::<HashSet<_>>();
        let topic_region_map = self
            .topic_region_manager
            .get_topic_region_mapping(table_id, region_wal_options);
        let topic_region_keys = topic_region_map
            .iter()
            .map(|(region_id, topic)| TopicRegionKey::new(*region_id, topic))
            .collect::<Vec<_>>();
        for key in &datanode_table_keys {
            keys.push(key.to_bytes());
        }
        for key in topic_region_keys {
            keys.push(key.to_bytes());
        }
        Ok(keys)
    }

    /// Deletes metadata for table **logically**.
    /// The caller MUST ensure it has the exclusive access to `TableNameKey`.
    pub async fn delete_table_metadata(
        &self,
        table_id: TableId,
        table_name: &TableName,
        table_route_value: &TableRouteValue,
        region_wal_options: &HashMap<RegionNumber, WalOptions>,
        dropped_at: Option<i64>,
    ) -> Result<()> {
        self.delete_table_metadata_with_retention(
            table_id,
            table_name,
            table_route_value,
            region_wal_options,
            dropped_at,
            None,
        )
        .await
    }

    /// Deletes metadata logically and stores fixed soft-drop lifecycle markers.
    pub async fn delete_table_metadata_with_retention(
        &self,
        table_id: TableId,
        table_name: &TableName,
        table_route_value: &TableRouteValue,
        region_wal_options: &HashMap<RegionNumber, WalOptions>,
        dropped_at: Option<i64>,
        retention_expires_at: Option<i64>,
    ) -> Result<()> {
        self.delete_table_metadata_with_retention_and_generation(
            table_id,
            table_name,
            table_route_value,
            region_wal_options,
            DroppedTableLifecycle {
                dropped_at,
                retention_expires_at,
                drop_generation: None,
            },
        )
        .await
    }

    /// Deletes metadata logically and stores fixed soft-drop lifecycle markers.
    pub async fn delete_table_metadata_with_retention_and_generation(
        &self,
        table_id: TableId,
        table_name: &TableName,
        table_route_value: &TableRouteValue,
        region_wal_options: &HashMap<RegionNumber, WalOptions>,
        lifecycle: DroppedTableLifecycle<'_>,
    ) -> Result<()> {
        let keys =
            self.table_metadata_keys(table_id, table_name, table_route_value, region_wal_options)?;
        if let Some(dropped_at) = lifecycle.dropped_at {
            let mut markers = vec![(
                dropped_at_key(table_id),
                dropped_at.to_string().into_bytes(),
            )];
            if let Some(retention_expires_at) = lifecycle.retention_expires_at {
                markers.push((
                    retention_expires_at_key(table_id),
                    retention_expires_at.to_string().into_bytes(),
                ));
            }
            if let Some(drop_generation) = lifecycle.drop_generation {
                markers.push((
                    drop_generation_key(table_id),
                    drop_generation.as_bytes().to_vec(),
                ));
            }
            self.tombstone_manager
                .create_with_markers(keys, markers)
                .await
                .map(|_| ())
        } else {
            self.tombstone_manager.create(keys).await.map(|_| ())
        }
    }

    /// Lists dropped tables from tombstoned table-name entries.
    pub async fn list_dropped_tables(&self) -> Result<Vec<DroppedTableName>> {
        self.collect_dropped_tables(self.tombstone_manager.tombstoned_table_names())
            .await
    }

    /// Lists dropped tables from tombstoned table-name entries in the provided catalog.
    pub async fn list_dropped_tables_by_catalog(
        &self,
        catalog: &str,
    ) -> Result<Vec<DroppedTableName>> {
        self.collect_dropped_tables(
            self.tombstone_manager
                .tombstoned_table_names_by_catalog(catalog),
        )
        .await
    }

    async fn collect_dropped_tables(
        &self,
        mut stream: BoxStream<'static, Result<KeyValue>>,
    ) -> Result<Vec<DroppedTableName>> {
        let mut dropped_tables = Vec::new();

        while let Some(kv) = stream.try_next().await? {
            let raw_key = self.tombstone_manager.strip_tombstone_prefix(&kv.key)?;
            let table_name = TableNameKey::from_bytes(raw_key)?.into();
            let table_id = TableNameValue::try_from_raw_value(&kv.value)?.table_id();
            dropped_tables.push(DroppedTableName {
                table_id,
                table_name,
                dropped_at: None,
                retention_expires_at: None,
                drop_generation: None,
                purging: false,
            });
        }
        if dropped_tables.is_empty() {
            return Ok(dropped_tables);
        }

        // Each dropped table has four independent marker keys.
        for batch in dropped_tables.chunks_mut(128) {
            let marker_keys = batch
                .iter()
                .flat_map(|table| {
                    vec![
                        dropped_at_key(table.table_id),
                        retention_expires_at_key(table.table_id),
                        drop_generation_key(table.table_id),
                        purging_key(table.table_id),
                    ]
                })
                .collect::<Vec<_>>();
            let marker_values = self.tombstone_manager.batch_get(&marker_keys).await?;
            for table in batch {
                table.dropped_at = Self::parse_dropped_at(
                    table.table_id,
                    marker_values.get(&dropped_at_key(table.table_id)),
                )?;
                table.retention_expires_at = Self::parse_retention_expires_at(
                    table.table_id,
                    marker_values.get(&retention_expires_at_key(table.table_id)),
                )?;
                table.drop_generation = Self::parse_drop_generation(
                    marker_values.get(&drop_generation_key(table.table_id)),
                );
                table.purging = marker_values.contains_key(&purging_key(table.table_id));
            }
        }

        Ok(dropped_tables)
    }

    /// Gets dropped table metadata by its original full table name.
    pub async fn get_dropped_table(
        &self,
        table_name: &TableName,
    ) -> Result<Option<DroppedTableMetadata>> {
        let table_name_key = TableNameKey::from(table_name);
        let Some(kv) = self
            .tombstone_manager
            .get(&table_name_key.to_bytes())
            .await?
        else {
            return Ok(None);
        };

        let table_id = TableNameValue::try_from_raw_value(&kv.value)?.table_id();
        self.get_dropped_table_metadata(table_id, table_name.clone())
            .await
    }

    /// Gets dropped table metadata by table id.
    pub async fn get_dropped_table_by_id(
        &self,
        table_id: TableId,
    ) -> Result<Option<DroppedTableMetadata>> {
        self.get_dropped_table_metadata(table_id, None).await
    }

    /// Returns whether an automatic purge has durably claimed the dropped table.
    pub async fn is_dropped_table_purging(&self, table_id: TableId) -> Result<bool> {
        self.dropped_table_purge_claim(table_id)
            .await
            .map(|claim| claim.is_some())
    }

    /// Returns the soft-drop generation claimed by an automatic purge.
    pub async fn dropped_table_purge_claim(&self, table_id: TableId) -> Result<Option<String>> {
        self.tombstone_manager
            .get(&purging_key(table_id))
            .await
            .map(|marker| marker.map(|marker| String::from_utf8_lossy(&marker.value).into_owned()))
    }

    /// Durably claims a dropped table before automatic purge starts cleaning its regions.
    /// The caller MUST hold the table lock and revalidate the tombstone before calling this.
    pub async fn mark_dropped_table_purging(
        &self,
        table_id: TableId,
        drop_generation: Option<&str>,
    ) -> Result<()> {
        self.kv_backend
            .put(
                PutRequest::new()
                    .with_key(self.tombstone_manager.to_tombstone(&purging_key(table_id)))
                    .with_value(drop_generation.unwrap_or_default()),
            )
            .await?;
        Ok(())
    }

    /// Deletes metadata tombstone for table **permanently**.
    /// The caller MUST ensure it has the exclusive access to `TableNameKey`.
    pub async fn delete_table_metadata_tombstone(
        &self,
        table_id: TableId,
        table_name: &TableName,
        table_route_value: &TableRouteValue,
        region_wal_options: &HashMap<RegionNumber, WalOptions>,
    ) -> Result<()> {
        let table_metadata_keys =
            self.table_metadata_keys(table_id, table_name, table_route_value, region_wal_options)?;
        self.tombstone_manager
            .delete_with_markers(
                table_metadata_keys,
                vec![
                    dropped_at_key(table_id),
                    retention_expires_at_key(table_id),
                    drop_generation_key(table_id),
                    purging_key(table_id),
                ],
            )
            .await
            .map(|_| ())
    }

    /// Restores metadata for table.
    /// The caller MUST ensure it has the exclusive access to `TableNameKey`.
    pub async fn restore_table_metadata(
        &self,
        table_id: TableId,
        table_name: &TableName,
        table_route_value: &TableRouteValue,
        region_wal_options: &HashMap<RegionNumber, WalOptions>,
    ) -> Result<()> {
        let keys =
            self.table_metadata_keys(table_id, table_name, table_route_value, region_wal_options)?;
        self.tombstone_manager
            .restore_with_markers(
                keys,
                vec![
                    dropped_at_key(table_id),
                    retention_expires_at_key(table_id),
                    drop_generation_key(table_id),
                ],
            )
            .await
            .map(|_| ())
    }

    /// Deletes metadata for table **permanently**.
    /// The caller MUST ensure it has the exclusive access to `TableNameKey`.
    pub async fn destroy_table_metadata(
        &self,
        table_id: TableId,
        table_name: &TableName,
        table_route_value: &TableRouteValue,
        region_wal_options: &HashMap<RegionNumber, WalOptions>,
    ) -> Result<()> {
        let keys =
            self.table_metadata_keys(table_id, table_name, table_route_value, region_wal_options)?;
        let _ = self
            .kv_backend
            .batch_delete(BatchDeleteRequest::new().with_keys(keys))
            .await?;
        Ok(())
    }

    /// Permanently deletes a batch of logical tables. The caller holds their schema write lock
    /// and persists the deletion plan before calling, since backend requests may partially succeed.
    pub(crate) async fn destroy_logical_tables_metadata(
        &self,
        tables: &[(TableId, TableName)],
    ) -> Result<()> {
        // Without a transaction limit, delete one table's identity keys per request.
        let max_ops = self
            .kv_backend
            .txn_capability()
            .map_or(Self::TABLE_IDENTITY_KEYS, |txn| txn.max_ops.max(1));
        let tables_per_request = (max_ops / Self::TABLE_IDENTITY_KEYS).max(1);
        // Keep a table's keys together whenever they fit in one backend request. A backend
        // limit smaller than a single table still requires splitting, as with single-table drop.
        for tables in tables.chunks(tables_per_request) {
            let keys = tables
                .iter()
                .flat_map(|(id, name)| Self::table_identity_keys(*id, name))
                .collect::<Vec<_>>();
            for keys in keys.chunks(max_ops) {
                self.kv_backend
                    .batch_delete(BatchDeleteRequest::new().with_keys(keys.to_vec()))
                    .await?;
            }
        }
        Ok(())
    }

    /// Rebuilds dropped table metadata from tombstoned keys.
    async fn get_dropped_table_metadata<T>(
        &self,
        table_id: TableId,
        table_name: T,
    ) -> Result<Option<DroppedTableMetadata>>
    where
        T: Into<Option<TableName>>,
    {
        let table_info_key = TableInfoKey::new(table_id);
        let Some(table_info_kv) = self
            .tombstone_manager
            .get(&table_info_key.to_bytes())
            .await?
        else {
            return Ok(None);
        };

        let table_info_value = TableInfoValue::try_from_raw_value(&table_info_kv.value)?;
        let table_name = table_name
            .into()
            .unwrap_or_else(|| table_info_value.table_name());

        let table_route_key = TableRouteKey::new(table_id);
        let table_route_kv = self
            .tombstone_manager
            .get(&table_route_key.to_bytes())
            .await?
            .with_context(|| error::UnexpectedSnafu {
                err_msg: format!("Missing tombstoned table route metadata for table id {table_id}"),
            })?;
        let mut table_route_value = TableRouteValue::try_from_raw_value(&table_route_kv.value)?;
        self.table_route_manager
            .table_route_storage()
            .remap_table_route(&mut table_route_value)
            .await?;

        let region_wal_options = self
            .dropped_region_wal_options(table_id, &table_route_value)
            .await?;
        let dropped_at_key = dropped_at_key(table_id);
        let retention_expires_at_key = retention_expires_at_key(table_id);
        let drop_generation_key = drop_generation_key(table_id);
        let marker_values = self
            .tombstone_manager
            .batch_get(&[
                dropped_at_key.clone(),
                retention_expires_at_key.clone(),
                drop_generation_key.clone(),
            ])
            .await?;
        let dropped_at = Self::parse_dropped_at(table_id, marker_values.get(&dropped_at_key))?;
        let retention_expires_at = Self::parse_retention_expires_at(
            table_id,
            marker_values.get(&retention_expires_at_key),
        )?;
        let drop_generation = Self::parse_drop_generation(marker_values.get(&drop_generation_key));

        Ok(Some(DroppedTableMetadata {
            table_id,
            table_name,
            table_info_value,
            table_route_value,
            region_wal_options,
            dropped_at,
            retention_expires_at,
            drop_generation,
        }))
    }

    fn parse_dropped_at(table_id: TableId, kv: Option<&KeyValue>) -> Result<Option<i64>> {
        Self::parse_timestamp_marker(table_id, "dropped timestamp", kv)
    }

    fn parse_retention_expires_at(table_id: TableId, kv: Option<&KeyValue>) -> Result<Option<i64>> {
        Self::parse_timestamp_marker(table_id, "retention deadline", kv)
    }

    fn parse_drop_generation(kv: Option<&KeyValue>) -> Option<String> {
        kv.map(|kv| String::from_utf8_lossy(&kv.value).into_owned())
    }

    fn parse_timestamp_marker(
        table_id: TableId,
        description: &str,
        kv: Option<&KeyValue>,
    ) -> Result<Option<i64>> {
        let Some(kv) = kv else {
            return Ok(None);
        };
        let value = String::from_utf8_lossy(&kv.value);
        value.parse().map(Some).map_err(|err| {
            error::UnexpectedSnafu {
                err_msg: format!("Invalid {description} '{value}' for table id {table_id}: {err}"),
            }
            .build()
        })
    }

    /// Rebuilds region WAL options from tombstoned datanode-table entries.
    async fn dropped_region_wal_options(
        &self,
        table_id: TableId,
        table_route_value: &TableRouteValue,
    ) -> Result<HashMap<RegionNumber, WalOptions>> {
        let mut region_wal_options = HashMap::new();
        let Some(region_routes) = table_route_value.region_routes().ok() else {
            return Ok(region_wal_options);
        };
        let datanode_table_keys = region_distribution(region_routes)
            .into_keys()
            .map(|datanode_id| DatanodeTableKey::new(datanode_id, table_id))
            .collect::<Vec<_>>();
        let datanode_table_key_bytes = datanode_table_keys
            .iter()
            .map(|key| key.to_bytes())
            .collect::<Vec<_>>();
        let datanode_table_values = self
            .tombstone_manager
            .batch_get(&datanode_table_key_bytes)
            .await?;

        for datanode_table_key in datanode_table_keys {
            let Some(kv) = datanode_table_values.get(&datanode_table_key.to_bytes()) else {
                continue;
            };

            let datanode_table_value = DatanodeTableValue::try_from_raw_value(&kv.value)?;
            for (region_number, wal_options) in &datanode_table_value.region_info.region_wal_options
            {
                region_wal_options.insert(*region_number, wal_options.clone());
            }
        }

        Ok(region_wal_options)
    }

    fn view_info_keys(&self, view_id: TableId, view_name: &TableName) -> Result<Vec<Vec<u8>>> {
        let mut keys = Vec::with_capacity(3);
        let view_name = TableNameKey::new(
            &view_name.catalog_name,
            &view_name.schema_name,
            &view_name.table_name,
        );
        let table_info_key = TableInfoKey::new(view_id);
        let view_info_key = ViewInfoKey::new(view_id);
        keys.push(view_name.to_bytes());
        keys.push(table_info_key.to_bytes());
        keys.push(view_info_key.to_bytes());

        Ok(keys)
    }

    /// Deletes metadata for view **permanently**.
    /// The caller MUST ensure it has the exclusive access to `ViewNameKey`.
    pub async fn destroy_view_info(&self, view_id: TableId, view_name: &TableName) -> Result<()> {
        let keys = self.view_info_keys(view_id, view_name)?;
        let _ = self
            .kv_backend
            .batch_delete(BatchDeleteRequest::new().with_keys(keys))
            .await?;
        Ok(())
    }

    /// Renames the table name and returns an error if different metadata exists.
    /// The caller MUST ensure it has the exclusive access to old and new `TableNameKey`s,
    /// and the new `TableNameKey` MUST be empty.
    pub async fn rename_table(
        &self,
        current_table_info_value: &DeserializedValueWithBytes<TableInfoValue>,
        new_table_name: String,
    ) -> Result<()> {
        let current_table_info = &current_table_info_value.table_info;
        let table_id = current_table_info.ident.table_id;

        let table_name_key = TableNameKey::new(
            &current_table_info.catalog_name,
            &current_table_info.schema_name,
            &current_table_info.name,
        );

        let new_table_name_key = TableNameKey::new(
            &current_table_info.catalog_name,
            &current_table_info.schema_name,
            &new_table_name,
        );

        // Updates table name.
        let update_table_name_txn = self.table_name_manager().build_update_txn(
            &table_name_key,
            &new_table_name_key,
            table_id,
        )?;

        let new_table_info_value = current_table_info_value
            .inner
            .with_update(move |table_info| {
                table_info.name = new_table_name;
            });

        // Updates table info.
        let (update_table_info_txn, on_update_table_info_failure) = self
            .table_info_manager()
            .build_update_txn(table_id, current_table_info_value, &new_table_info_value)?;

        let txn = Txn::merge_all(vec![update_table_name_txn, update_table_info_txn]);

        let mut r = self.kv_backend.txn(txn).await?;

        // Checks whether metadata was already updated.
        if !r.succeeded {
            let mut set = TxnOpGetResponseSet::from(&mut r.responses);
            let remote_table_info = on_update_table_info_failure(&mut set)?
                .context(error::UnexpectedSnafu {
                    err_msg: "Reads the empty table info in comparing operation of the rename table metadata",
                })?
                .into_inner();

            let op_name = "the renaming table metadata";
            ensure_values!(remote_table_info, new_table_info_value, op_name);
        }

        Ok(())
    }

    /// Updates table info and returns an error if different metadata exists.
    /// And cascade-ly update all redundant table options for each region
    /// if region_distribution is present.
    pub async fn update_table_info(
        &self,
        current_table_info_value: &DeserializedValueWithBytes<TableInfoValue>,
        region_distribution: Option<RegionDistribution>,
        new_table_info: TableInfo,
    ) -> Result<()> {
        let new_table_info_value = current_table_info_value.update(new_table_info);
        self.update_table_info_value(
            current_table_info_value,
            region_distribution,
            new_table_info_value,
        )
        .await
    }

    /// Persists an already versioned [TableInfoValue] together with its region options.
    pub(crate) async fn update_table_info_value(
        &self,
        current_table_info_value: &DeserializedValueWithBytes<TableInfoValue>,
        region_distribution: Option<RegionDistribution>,
        new_table_info_value: TableInfoValue,
    ) -> Result<()> {
        let table_id = current_table_info_value.table_info.ident.table_id;

        // Updates table info.
        let (update_table_info_txn, on_update_table_info_failure) = self
            .table_info_manager()
            .build_update_txn(table_id, current_table_info_value, &new_table_info_value)?;

        let txn = if let Some(region_distribution) = region_distribution {
            // region options induced from table info.
            let new_region_options = new_table_info_value.table_info.to_region_options();
            let update_datanode_table_options_txn = self
                .datanode_table_manager
                .build_update_table_options_txn(table_id, region_distribution, new_region_options)
                .await?;
            Txn::merge_all([update_table_info_txn, update_datanode_table_options_txn])
        } else {
            update_table_info_txn
        };

        let mut r = self.kv_backend.txn(txn).await?;
        // Checks whether metadata was already updated.
        if !r.succeeded {
            let mut set = TxnOpGetResponseSet::from(&mut r.responses);
            let remote_table_info = on_update_table_info_failure(&mut set)?
                .context(error::UnexpectedSnafu {
                    err_msg: "Reads the empty table info in comparing operation of the updating table info",
                })?
                .into_inner();

            let op_name = "the updating table info";
            ensure_values!(remote_table_info, new_table_info_value, op_name);
        }
        Ok(())
    }

    /// Updates view info and returns an error if different metadata exists.
    /// Parameters include:
    /// - `view_id`: the view id
    /// - `current_view_info_value`: the current view info for CAS checking
    /// - `new_view_info`: the encoded logical plan
    /// - `table_names`: the resolved fully table names in logical plan
    /// - `columns`: the view columns
    /// - `plan_columns`: the original plan columns
    /// - `definition`: The SQL to create the view
    ///
    #[allow(clippy::too_many_arguments)]
    pub async fn update_view_info(
        &self,
        view_id: TableId,
        current_view_info_value: &DeserializedValueWithBytes<ViewInfoValue>,
        new_view_info: Vec<u8>,
        table_names: HashSet<TableName>,
        columns: Vec<String>,
        plan_columns: Vec<String>,
        definition: String,
    ) -> Result<()> {
        let new_view_info_value = current_view_info_value.update(
            new_view_info.into(),
            table_names,
            columns,
            plan_columns,
            definition,
        );

        // Updates view info.
        let (update_view_info_txn, on_update_view_info_failure) = self
            .view_info_manager()
            .build_update_txn(view_id, current_view_info_value, &new_view_info_value)?;

        let mut r = self.kv_backend.txn(update_view_info_txn).await?;

        // Checks whether metadata was already updated.
        if !r.succeeded {
            let mut set = TxnOpGetResponseSet::from(&mut r.responses);
            let remote_view_info = on_update_view_info_failure(&mut set)?
                .context(error::UnexpectedSnafu {
                    err_msg: "Reads the empty view info in comparing operation of the updating view info",
                })?
                .into_inner();

            let op_name = "the updating view info";
            ensure_values!(remote_view_info, new_view_info_value, op_name);
        }
        Ok(())
    }

    pub fn max_txn_ops(&self) -> Result<usize> {
        Ok(self
            .kv_backend
            .txn_capability()
            .context(error::UnsupportedSnafu { operation: "txn" })?
            .max_ops)
    }

    /// Deletes the topic-region keys of `region_ids` in `topic` that no table can use again, and
    /// returns the deleted region ids. A key is deleted when:
    /// - the table route no longer holds the region, or
    /// - the table is destroyed: neither the route nor its tombstone exists, or
    /// - the table is dropped and the tombstone holds the same key, so the live key was written
    ///   back after the drop and would block restoring the table.
    ///
    /// Each delete is guarded by the keys it was decided on, so a concurrent CREATE, DROP, UNDROP
    /// or route change keeps the keys. A DROP moving its keys to the tombstone in several
    /// transactions has moved the route but not yet this key, so the key is kept.
    pub async fn delete_orphan_topic_regions(
        &self,
        topic: &str,
        region_ids: &[RegionId],
    ) -> Result<Vec<RegionId>> {
        // Leaves room for the route compares of each transaction.
        let max_orphans_per_txn = self.max_txn_ops()?.saturating_sub(2).max(1);
        let mut regions_by_table = BTreeMap::<TableId, Vec<RegionId>>::new();
        for region_id in region_ids {
            regions_by_table
                .entry(region_id.table_id())
                .or_default()
                .push(*region_id);
        }

        let mut deleted = Vec::new();
        for (table_id, region_ids) in regions_by_table {
            let route_key = TableRouteKey::new(table_id).to_bytes();
            let mut compares = Vec::new();
            // Orphans to delete, each with an extra per-key guard.
            let mut orphans = Vec::<(RegionId, Option<Compare>)>::new();
            if let Some(route) = self.kv_backend.get(&route_key).await? {
                let TableRouteValue::Physical(route_value) =
                    TableRouteValue::try_from_raw_value(&route.value)?
                else {
                    continue;
                };
                let routed = route_value
                    .region_routes
                    .iter()
                    .map(|route| route.region.id)
                    .collect::<HashSet<_>>();
                orphans.extend(
                    region_ids
                        .into_iter()
                        .filter(|id| !routed.contains(id))
                        .map(|id| (id, None)),
                );
                compares.push(Compare::with_value(
                    route_key,
                    CompareOp::Equal,
                    route.value,
                ));
            } else {
                let tombstone_route_key = self.tombstone_manager.to_tombstone(&route_key);
                compares.push(Compare::with_value_not_exists(route_key, CompareOp::Equal));
                match self.kv_backend.get(&tombstone_route_key).await? {
                    None => {
                        orphans.extend(region_ids.into_iter().map(|id| (id, None)));
                        compares.push(Compare::with_value_not_exists(
                            tombstone_route_key,
                            CompareOp::Equal,
                        ));
                    }
                    Some(tombstone_route) => {
                        let tombstone_keys = region_ids
                            .iter()
                            .map(|id| {
                                self.tombstone_manager
                                    .to_tombstone(&TopicRegionKey::new(*id, topic).to_bytes())
                            })
                            .collect::<Vec<_>>();
                        let existing = self
                            .kv_backend
                            .batch_get(BatchGetRequest::new().with_keys(tombstone_keys.clone()))
                            .await?
                            .kvs
                            .into_iter()
                            .map(|kv| kv.key)
                            .collect::<HashSet<_>>();
                        for (region_id, tombstone_key) in region_ids.into_iter().zip(tombstone_keys)
                        {
                            if existing.contains(&tombstone_key) {
                                let compare = Compare::with_value_not_exists(
                                    tombstone_key,
                                    CompareOp::NotEqual,
                                );
                                orphans.push((region_id, Some(compare)));
                            }
                        }
                        compares.push(Compare::with_value(
                            tombstone_route_key,
                            CompareOp::Equal,
                            tombstone_route.value,
                        ));
                    }
                }
            }
            for chunk in orphans.chunks(max_orphans_per_txn) {
                let mut chunk_compares = compares.clone();
                chunk_compares.extend(chunk.iter().filter_map(|(_, compare)| compare.clone()));
                let deletes = chunk
                    .iter()
                    .map(|(id, _)| TxnOp::Delete(TopicRegionKey::new(*id, topic).to_bytes()))
                    .collect::<Vec<_>>();
                let txn = Txn::new().when(chunk_compares).and_then(deletes);
                if !self.kv_backend.txn(txn).await?.succeeded {
                    break;
                }
                deleted.extend(chunk.iter().map(|(id, _)| *id));
            }
        }
        Ok(deleted)
    }

    pub async fn batch_update_table_info_values(
        &self,
        table_info_value_pairs: Vec<(DeserializedValueWithBytes<TableInfoValue>, TableInfo)>,
    ) -> Result<()> {
        let len = table_info_value_pairs.len();
        let mut txns = Vec::with_capacity(len);
        struct OnFailure<F, R>
        where
            F: FnOnce(&mut TxnOpGetResponseSet) -> R,
        {
            table_info_value: TableInfoValue,
            on_update_table_info_failure: F,
        }
        let mut on_failures = Vec::with_capacity(len);

        for (table_info_value, new_table_info) in table_info_value_pairs {
            let table_id = table_info_value.table_info.ident.table_id;

            let new_table_info_value = table_info_value.update(new_table_info);

            let (update_table_info_txn, on_update_table_info_failure) =
                self.table_info_manager().build_update_txn(
                    table_id,
                    &table_info_value,
                    &new_table_info_value,
                )?;

            txns.push(update_table_info_txn);

            on_failures.push(OnFailure {
                table_info_value: new_table_info_value,
                on_update_table_info_failure,
            });
        }

        let txn = Txn::merge_all(txns);
        let mut r = self.kv_backend.txn(txn).await?;

        if !r.succeeded {
            let mut set = TxnOpGetResponseSet::from(&mut r.responses);
            for on_failure in on_failures {
                let remote_table_info = (on_failure.on_update_table_info_failure)(&mut set)?
                    .context(error::UnexpectedSnafu {
                        err_msg: "Reads the empty table info in comparing operation of the updating table info",
                    })?
                    .into_inner();

                let op_name = "the batch updating table info";
                ensure_values!(remote_table_info, on_failure.table_info_value, op_name);
            }
        }

        Ok(())
    }

    /// Updates region routes while preserving the table's region and WAL options.
    pub async fn update_region_routes(
        &self,
        table_id: TableId,
        region_info: &RegionInfo,
        current_table_route_value: &DeserializedValueWithBytes<TableRouteValue>,
        new_region_routes: Vec<RegionRoute>,
    ) -> Result<()> {
        self.update_table_route(
            table_id,
            region_info.clone(),
            current_table_route_value,
            new_region_routes,
            &region_info.region_options,
            &region_info.region_wal_options,
        )
        .await
    }

    pub async fn update_table_route(
        &self,
        table_id: TableId,
        region_info: RegionInfo,
        current_table_route_value: &DeserializedValueWithBytes<TableRouteValue>,
        new_region_routes: Vec<RegionRoute>,
        new_region_options: &HashMap<String, String>,
        new_region_wal_options: &RegionWalOptions,
    ) -> Result<()> {
        // Updates the datanode table key value pairs.
        let current_region_distribution =
            region_distribution(current_table_route_value.region_routes()?);
        let new_region_distribution = region_distribution(&new_region_routes);

        let update_topic_region_txn = self.topic_region_manager.build_update_txn(
            table_id,
            &region_info.region_wal_options,
            new_region_wal_options,
        )?;
        let update_datanode_table_txn = self.datanode_table_manager().build_update_txn(
            table_id,
            region_info,
            current_region_distribution,
            new_region_distribution,
            new_region_options,
            new_region_wal_options,
        )?;

        // Updates the table_route.
        let new_table_route_value = current_table_route_value.update(new_region_routes)?;
        let (update_table_route_txn, on_update_table_route_failure) = self
            .table_route_manager()
            .table_route_storage()
            .build_update_txn(table_id, current_table_route_value, &new_table_route_value)?;

        let txn = Txn::merge_all(vec![
            update_datanode_table_txn,
            update_table_route_txn,
            update_topic_region_txn,
        ]);

        let mut r = self.kv_backend.txn(txn).await?;

        // Checks whether metadata was already updated.
        if !r.succeeded {
            let mut set = TxnOpGetResponseSet::from(&mut r.responses);
            let remote_table_route = on_update_table_route_failure(&mut set)?
                .context(error::UnexpectedSnafu {
                    err_msg: "Reads the empty table route in comparing operation of the updating table route",
                })?
                .into_inner();

            let op_name = "the updating table route";
            ensure_values!(remote_table_route, new_table_route_value, op_name);
        }

        Ok(())
    }

    /// Updates the leader status of the [RegionRoute].
    ///
    /// Marking a leader as downgrading issues a new ownership term, also when it already is
    /// downgrading: the last term may belong to another migration target. Clearing the mark
    /// issues one too.
    pub async fn update_leader_region_status<F>(
        &self,
        table_id: TableId,
        current_table_route_value: &DeserializedValueWithBytes<TableRouteValue>,
        next_region_route_status: F,
    ) -> Result<()>
    where
        F: Fn(&RegionRoute) -> Option<Option<LeaderState>>,
    {
        let mut new_region_routes = current_table_route_value.region_routes()?.clone();

        let mut updated = 0;
        for route in &mut new_region_routes {
            let Some(state) = next_region_route_status(route) else {
                continue;
            };
            let issues_term =
                state == Some(LeaderState::Downgrading) || route.is_leader_downgrading();
            if issues_term {
                route.issue_owner_term();
            }
            if route.set_leader_state(state) || issues_term {
                updated += 1;
            }
        }

        if updated == 0 {
            warn!("No leader status updated");
            return Ok(());
        }

        // Updates the table_route.
        let new_table_route_value = current_table_route_value.update(new_region_routes)?;

        let (update_table_route_txn, on_update_table_route_failure) = self
            .table_route_manager()
            .table_route_storage()
            .build_update_txn(table_id, current_table_route_value, &new_table_route_value)?;

        let mut r = self.kv_backend.txn(update_table_route_txn).await?;

        // Checks whether metadata was already updated.
        if !r.succeeded {
            let mut set = TxnOpGetResponseSet::from(&mut r.responses);
            let remote_table_route = on_update_table_route_failure(&mut set)?
                .context(error::UnexpectedSnafu {
                    err_msg: "Reads the empty table route in comparing operation of the updating leader region status",
                })?
                .into_inner();

            let op_name = "the updating leader region status";
            ensure_values!(remote_table_route, new_table_route_value, op_name);
        }

        Ok(())
    }
}

#[macro_export]
macro_rules! impl_metadata_value {
    ($($val_ty: ty), *) => {
        $(
            impl $crate::key::MetadataValue for $val_ty {
                fn try_from_raw_value(raw_value: &[u8]) -> Result<Self> {
                    serde_json::from_slice(raw_value).context(SerdeJsonSnafu)
                }

                fn try_as_raw_value(&self) -> Result<Vec<u8>> {
                    serde_json::to_vec(self).context(SerdeJsonSnafu)
                }
            }
        )*
    }
}

macro_rules! impl_metadata_key_get_txn_op {
    ($($key: ty), *) => {
        $(
            impl $crate::key::MetadataKeyGetTxnOp for $key {
                /// Returns a [TxnOp] to retrieve the corresponding value
                /// and a filter to retrieve the value from the [TxnOpGetResponseSet]
                fn build_get_op(
                    &self,
                ) -> (
                    TxnOp,
                    impl for<'a> FnMut(
                        &'a mut TxnOpGetResponseSet,
                    ) -> Option<Vec<u8>>,
                ) {
                    let raw_key = self.to_bytes();
                    (
                        TxnOp::Get(raw_key.clone()),
                        TxnOpGetResponseSet::filter(raw_key),
                    )
                }
            }
        )*
    }
}

impl_metadata_key_get_txn_op! {
    TableNameKey<'_>,
    TableInfoKey,
    ViewInfoKey,
    TableRouteKey,
    DatanodeTableKey
}

#[macro_export]
macro_rules! impl_optional_metadata_value {
    ($($val_ty: ty), *) => {
        $(
            impl $val_ty {
                pub fn try_from_raw_value(raw_value: &[u8]) -> Result<Option<Self>> {
                    serde_json::from_slice(raw_value).context(SerdeJsonSnafu)
                }

                pub fn try_as_raw_value(&self) -> Result<Vec<u8>> {
                    serde_json::to_vec(self).context(SerdeJsonSnafu)
                }
            }
        )*
    }
}

impl_metadata_value! {
    TableNameValue,
    TableInfoValue,
    ViewInfoValue,
    DatanodeTableValue,
    FlowInfoValue,
    FlowNameValue,
    FlowRouteValue,
    TableFlowValue,
    NodeAddressValue,
    SchemaNameValue,
    FlowStateValue,
    PoisonValue,
    TopicRegionValue,
    DatanodeEpochValue
}

impl_optional_metadata_value! {
    CatalogNameValue,
    SchemaNameValue
}

#[cfg(test)]
mod tests {
    use std::collections::{BTreeMap, HashMap, HashSet};
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

    use bytes::Bytes;
    use common_catalog::consts::{DEFAULT_CATALOG_NAME, DEFAULT_SCHEMA_NAME};
    use common_time::util::current_time_millis;
    use common_wal::options::{KafkaWalOptions, WalOptions};
    use futures::TryStreamExt;
    use store_api::storage::{RegionId, RegionNumber};
    use table::metadata::{TableId, TableInfo};
    use table::table_name::TableName;

    use super::datanode_table::DatanodeTableKey;
    use super::test_utils;
    use crate::ddl::allocator::wal_options::WalOptionsAllocator;
    use crate::ddl::test_util::create_table::test_create_table_task;
    use crate::ddl::utils::region_storage_path;
    use crate::error::{Error, Result};
    use crate::key::datanode_table::RegionInfo;
    use crate::key::node_address::{NodeAddressKey, NodeAddressValue};
    use crate::key::table_info::TableInfoValue;
    use crate::key::table_name::TableNameKey;
    use crate::key::table_route::{TableRouteKey, TableRouteValue};
    use crate::key::topic_region::TopicRegionKey;
    use crate::key::{
        DeserializedValueWithBytes, DroppedTableMetadata, MetadataKey, MetadataValue,
        RegionDistribution, RegionRoleSet, TOPIC_REGION_PREFIX, TableMetadataManager,
        ViewInfoValue,
    };
    use crate::kv_backend::KvBackend;
    use crate::kv_backend::memory::MemoryKvBackend;
    use crate::kv_backend::read_only::ReadOnlyKvBackend;
    use crate::kv_backend::test_util::{MockKvBackend, TxnObservingKvBackend};
    use crate::peer::Peer;
    use crate::rpc::router::{
        LeaderState, Region, RegionOwnership, RegionRoute, region_distribution,
    };
    use crate::rpc::store::{BatchGetResponse, PutRequest, RangeRequest, RangeResponse};
    use crate::wal_provider::{RegionWalOptions, WalProvider};

    #[test]
    fn test_deserialized_value_with_bytes() {
        let region_route = new_test_region_route();
        let region_routes = vec![region_route.clone()];

        let expected_region_routes =
            TableRouteValue::physical(vec![region_route.clone(), region_route.clone()]);
        let expected = serde_json::to_vec(&expected_region_routes).unwrap();

        // Serialize behaviors:
        // The inner field will be ignored.
        let value = DeserializedValueWithBytes {
            // ignored
            inner: TableRouteValue::physical(region_routes.clone()),
            bytes: Bytes::from(expected.clone()),
        };

        let encoded = serde_json::to_vec(&value).unwrap();

        // Deserialize behaviors:
        // The inner field will be deserialized from the bytes field.
        let decoded: DeserializedValueWithBytes<TableRouteValue> =
            serde_json::from_slice(&encoded).unwrap();

        assert_eq!(decoded.inner, expected_region_routes);
        assert_eq!(decoded.bytes, expected);
    }

    fn new_test_region_route() -> RegionRoute {
        new_region_route(1, 2)
    }

    fn new_region_route(region_id: u64, datanode: u64) -> RegionRoute {
        RegionRoute {
            region: Region {
                id: region_id.into(),
                name: "r1".to_string(),
                attrs: BTreeMap::new(),
                partition_expr: Default::default(),
            },
            leader_peer: Some(Peer::new(datanode, "a2")),
            follower_peers: vec![],
            leader_state: None,
            leader_down_since: None,
            write_route_policy: None,
            ..Default::default()
        }
    }

    fn new_test_table_info() -> TableInfo {
        test_utils::new_test_table_info(10)
    }

    fn new_test_table_names() -> HashSet<TableName> {
        let mut set = HashSet::new();
        set.insert(TableName {
            catalog_name: "greptime".to_string(),
            schema_name: "public".to_string(),
            table_name: "a_table".to_string(),
        });
        set.insert(TableName {
            catalog_name: "greptime".to_string(),
            schema_name: "public".to_string(),
            table_name: "b_table".to_string(),
        });
        set
    }

    async fn create_physical_table_metadata(
        table_metadata_manager: &TableMetadataManager,
        table_info: TableInfo,
        region_routes: Vec<RegionRoute>,
        region_wal_options: RegionWalOptions,
    ) -> Result<()> {
        table_metadata_manager
            .create_table_metadata(
                table_info,
                TableRouteValue::physical(region_routes),
                region_wal_options,
            )
            .await
    }

    fn create_mock_region_wal_options() -> HashMap<RegionNumber, WalOptions> {
        let topics = (0..2)
            .map(|i| format!("greptimedb_topic{}", i))
            .collect::<Vec<_>>();
        let wal_options = topics
            .iter()
            .map(|topic| WalOptions::Kafka(KafkaWalOptions::new(topic.clone())))
            .collect::<Vec<_>>();

        (0..16)
            .enumerate()
            .map(|(i, region_number)| (region_number, wal_options[i % wal_options.len()].clone()))
            .collect()
    }

    fn create_mixed_region_wal_options() -> HashMap<RegionNumber, WalOptions> {
        HashMap::from([
            (
                0,
                WalOptions::Kafka(KafkaWalOptions::new("greptimedb_topic0".to_string())),
            ),
            (1, WalOptions::RaftEngine),
            (2, WalOptions::Noop),
            (
                3,
                WalOptions::Kafka(KafkaWalOptions::new("greptimedb_topic1".to_string())),
            ),
        ])
    }

    fn test_physical_region_route(
        table_id: TableId,
        region_number: RegionNumber,
        leader_peer: u64,
        follower_peers: Vec<u64>,
    ) -> RegionRoute {
        RegionRoute {
            region: Region::new_test(RegionId::new(table_id, region_number)),
            leader_peer: Some(Peer::empty(leader_peer)),
            follower_peers: follower_peers.into_iter().map(Peer::empty).collect(),
            leader_state: None,
            leader_down_since: None,
            write_route_policy: None,
            ..Default::default()
        }
    }

    async fn create_dropped_physical_table_metadata(
        table_id: TableId,
        table_name: &str,
        region_routes: Vec<RegionRoute>,
        region_wal_options: HashMap<RegionNumber, WalOptions>,
    ) -> (
        Arc<MemoryKvBackend<Error>>,
        TableMetadataManager,
        TableName,
        TableInfo,
        Vec<RegionRoute>,
        HashMap<RegionNumber, WalOptions>,
    ) {
        let mem_kv = Arc::new(MemoryKvBackend::default());
        let table_metadata_manager = TableMetadataManager::new(mem_kv.clone());
        let task = test_create_table_task(table_name, table_id);
        let table_info = task.table_info.clone();
        table_metadata_manager
            .create_table_metadata(
                table_info.clone(),
                TableRouteValue::physical(region_routes),
                region_wal_options.clone(),
            )
            .await
            .unwrap();

        let table_route_value = table_metadata_manager
            .table_route_manager
            .table_route_storage()
            .get_with_raw_bytes(table_id)
            .await
            .unwrap()
            .unwrap();
        let region_routes = table_route_value.region_routes().unwrap().clone();
        let table_name = TableName::new(DEFAULT_CATALOG_NAME, DEFAULT_SCHEMA_NAME, table_name);
        let table_route_value = TableRouteValue::physical(region_routes.clone());
        table_metadata_manager
            .delete_table_metadata(
                table_id,
                &table_name,
                &table_route_value,
                &region_wal_options,
                None,
            )
            .await
            .unwrap();

        (
            mem_kv,
            table_metadata_manager,
            table_name,
            table_info,
            region_routes,
            region_wal_options,
        )
    }

    fn assert_dropped_table_metadata(
        dropped_table: &DroppedTableMetadata,
        table_id: TableId,
        table_name: &TableName,
        table_info: &TableInfo,
        region_routes: &[RegionRoute],
        region_wal_options: &HashMap<RegionNumber, WalOptions>,
    ) {
        assert_eq!(dropped_table.table_id, table_id);
        assert_eq!(&dropped_table.table_name, table_name);
        assert_eq!(&dropped_table.table_info_value.table_info, table_info);
        assert_eq!(
            dropped_table.table_route_value.region_routes().unwrap(),
            region_routes
        );
        assert_eq!(&dropped_table.region_wal_options, region_wal_options);
    }

    #[tokio::test]
    async fn test_raft_engine_topic_region_map() {
        let mem_kv = Arc::new(MemoryKvBackend::default());
        let table_metadata_manager = TableMetadataManager::new(mem_kv.clone());
        let region_route = new_test_region_route();
        let region_routes = &vec![region_route.clone()];
        let table_info = new_test_table_info();
        let wal_provider = WalProvider::RaftEngine;
        let regions: Vec<_> = (0..16).collect();
        let region_wal_options = wal_provider.allocate(&regions, false).await.unwrap();
        create_physical_table_metadata(
            &table_metadata_manager,
            table_info.clone(),
            region_routes.clone(),
            region_wal_options.clone(),
        )
        .await
        .unwrap();

        let topic_region_key = TOPIC_REGION_PREFIX.to_string();
        let range_req = RangeRequest::new().with_prefix(topic_region_key);
        let resp = mem_kv.range(range_req).await.unwrap();
        // Should be empty because the topic region map is empty for raft engine.
        assert!(resp.kvs.is_empty());
    }

    #[tokio::test]
    async fn test_create_table_metadata() {
        let mem_kv = Arc::new(MemoryKvBackend::default());
        let table_metadata_manager = TableMetadataManager::new(mem_kv);
        let region_route = new_test_region_route();
        let region_routes = &vec![region_route.clone()];
        let table_info = new_test_table_info();
        let region_wal_options = create_mock_region_wal_options();

        // creates metadata.
        create_physical_table_metadata(
            &table_metadata_manager,
            table_info.clone(),
            region_routes.clone(),
            region_wal_options.clone(),
        )
        .await
        .unwrap();

        // if metadata was already created, it should be ok.
        assert!(
            create_physical_table_metadata(
                &table_metadata_manager,
                table_info.clone(),
                region_routes.clone(),
                region_wal_options.clone(),
            )
            .await
            .is_ok()
        );

        let mut modified_region_routes = region_routes.clone();
        modified_region_routes.push(region_route.clone());
        // if remote metadata was exists, it should return an error.
        assert!(
            create_physical_table_metadata(
                &table_metadata_manager,
                table_info.clone(),
                modified_region_routes,
                region_wal_options.clone(),
            )
            .await
            .is_err()
        );

        let (remote_table_info, remote_table_route) = table_metadata_manager
            .get_full_table_info(10)
            .await
            .unwrap();

        assert_eq!(
            remote_table_info.unwrap().into_inner().table_info,
            table_info
        );
        assert_eq!(
            remote_table_route
                .unwrap()
                .into_inner()
                .region_routes()
                .unwrap(),
            region_routes
        );

        for i in 0..2 {
            let region_number = i as u32;
            let region_id = RegionId::new(table_info.ident.table_id, region_number);
            let topic = format!("greptimedb_topic{}", i);
            let regions = table_metadata_manager
                .topic_region_manager
                .regions(&topic)
                .await
                .unwrap()
                .into_keys()
                .collect::<Vec<_>>();
            assert_eq!(regions.len(), 8);
            assert!(regions.contains(&region_id));
        }
    }

    #[tokio::test]
    async fn test_get_full_table_info_remaps_route_address() {
        let mem_kv = Arc::new(MemoryKvBackend::default());
        let table_metadata_manager = TableMetadataManager::new(mem_kv.clone());

        let mut region_route = new_test_region_route();
        region_route.follower_peers = vec![Peer::empty(3)];
        let region_routes = vec![region_route];
        let table_info = new_test_table_info();
        let table_id = table_info.ident.table_id;

        create_physical_table_metadata(
            &table_metadata_manager,
            table_info,
            region_routes,
            HashMap::new(),
        )
        .await
        .unwrap();

        mem_kv
            .put(PutRequest {
                key: NodeAddressKey::with_datanode(2).to_string().into_bytes(),
                value: NodeAddressValue::new(Peer::new(2, "new-a2"))
                    .try_as_raw_value()
                    .unwrap(),
                ..Default::default()
            })
            .await
            .unwrap();
        mem_kv
            .put(PutRequest {
                key: NodeAddressKey::with_datanode(3).to_string().into_bytes(),
                value: NodeAddressValue::new(Peer::new(3, "new-a3"))
                    .try_as_raw_value()
                    .unwrap(),
                ..Default::default()
            })
            .await
            .unwrap();

        let (_, table_route) = table_metadata_manager
            .get_full_table_info(table_id)
            .await
            .unwrap();
        let table_route = table_route.unwrap().into_inner();
        let region_routes = table_route.region_routes().unwrap();

        assert_eq!(
            region_routes[0].leader_peer.as_ref().unwrap().addr,
            "new-a2"
        );
        assert_eq!(region_routes[0].follower_peers[0].addr, "new-a3");
    }

    #[tokio::test]
    async fn test_get_full_table_info_with_read_only_kv_backend() {
        let mem_kv = Arc::new(MemoryKvBackend::default());
        let writable_manager = TableMetadataManager::new(mem_kv.clone());

        let region_routes = vec![new_test_region_route()];
        let table_info = new_test_table_info();
        let table_id = table_info.ident.table_id;

        create_physical_table_metadata(
            &writable_manager,
            table_info.clone(),
            region_routes.clone(),
            HashMap::new(),
        )
        .await
        .unwrap();

        let read_only_kv = Arc::new(ReadOnlyKvBackend::new(mem_kv));
        let read_only_manager = TableMetadataManager::new(read_only_kv);

        let (remote_table_info, remote_table_route) = read_only_manager
            .get_full_table_info(table_id)
            .await
            .unwrap();

        assert_eq!(
            remote_table_info.unwrap().into_inner().table_info,
            table_info
        );
        assert_eq!(
            remote_table_route
                .unwrap()
                .into_inner()
                .region_routes()
                .unwrap(),
            &region_routes
        );
    }

    #[tokio::test]
    async fn test_create_logic_tables_metadata() {
        let mem_kv = Arc::new(MemoryKvBackend::default());
        let table_metadata_manager = TableMetadataManager::new(mem_kv);
        let region_route = new_test_region_route();
        let region_routes = vec![region_route.clone()];
        let table_info = new_test_table_info();
        let table_id = table_info.ident.table_id;
        let table_route_value = TableRouteValue::physical(region_routes.clone());

        let tables_data = vec![(table_info.clone(), table_route_value.clone())];
        // creates metadata.
        table_metadata_manager
            .create_logical_tables_metadata(tables_data.clone())
            .await
            .unwrap();

        // if metadata was already created, it should be ok.
        assert!(
            table_metadata_manager
                .create_logical_tables_metadata(tables_data)
                .await
                .is_ok()
        );

        let mut modified_region_routes = region_routes.clone();
        modified_region_routes.push(new_region_route(2, 3));
        let modified_table_route_value = TableRouteValue::physical(modified_region_routes.clone());
        let modified_tables_data = vec![(table_info.clone(), modified_table_route_value)];
        // if remote metadata was exists, it should return an error.
        assert!(
            table_metadata_manager
                .create_logical_tables_metadata(modified_tables_data)
                .await
                .is_err()
        );

        let (remote_table_info, remote_table_route) = table_metadata_manager
            .get_full_table_info(table_id)
            .await
            .unwrap();

        assert_eq!(
            remote_table_info.unwrap().into_inner().table_info,
            table_info
        );
        assert_eq!(
            remote_table_route
                .unwrap()
                .into_inner()
                .region_routes()
                .unwrap(),
            &region_routes
        );
    }

    #[tokio::test]
    async fn test_create_many_logical_tables_metadata() {
        let kv_backend = Arc::new(MemoryKvBackend::default());
        let table_metadata_manager = TableMetadataManager::new(kv_backend);

        let mut tables_data = vec![];
        for i in 0..128 {
            let table_id = i + 1;
            let regin_number = table_id * 3;
            let region_id = RegionId::new(table_id, regin_number);
            let region_route = new_region_route(region_id.as_u64(), 2);
            let region_routes = vec![region_route.clone()];
            let table_info = test_utils::new_test_table_info_with_name(
                table_id,
                &format!("my_table_{}", table_id),
            );
            let table_route_value = TableRouteValue::physical(region_routes.clone());

            tables_data.push((table_info, table_route_value));
        }

        // creates metadata.
        table_metadata_manager
            .create_logical_tables_metadata(tables_data)
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn test_delete_table_metadata() {
        let mem_kv = Arc::new(MemoryKvBackend::default());
        let table_metadata_manager = TableMetadataManager::new(mem_kv);
        let region_route = new_test_region_route();
        let region_routes = &vec![region_route.clone()];
        let table_info = new_test_table_info();
        let table_id = table_info.ident.table_id;
        let datanode_id = 2;
        let region_wal_options = create_mock_region_wal_options();
        let serialized_region_wal_options = region_wal_options.clone();

        // creates metadata.
        create_physical_table_metadata(
            &table_metadata_manager,
            table_info.clone(),
            region_routes.clone(),
            serialized_region_wal_options,
        )
        .await
        .unwrap();

        let table_name = TableName::new(
            table_info.catalog_name,
            table_info.schema_name,
            table_info.name,
        );
        let table_route_value = &TableRouteValue::physical(region_routes.clone());
        // deletes metadata.
        table_metadata_manager
            .delete_table_metadata(
                table_id,
                &table_name,
                table_route_value,
                &region_wal_options,
                None,
            )
            .await
            .unwrap();
        // Should be ignored.
        table_metadata_manager
            .delete_table_metadata(
                table_id,
                &table_name,
                table_route_value,
                &region_wal_options,
                None,
            )
            .await
            .unwrap();
        assert!(
            table_metadata_manager
                .table_info_manager()
                .get(table_id)
                .await
                .unwrap()
                .is_none()
        );
        assert!(
            table_metadata_manager
                .table_route_manager()
                .table_route_storage()
                .get(table_id)
                .await
                .unwrap()
                .is_none()
        );
        assert!(
            table_metadata_manager
                .datanode_table_manager()
                .tables(datanode_id)
                .try_collect::<Vec<_>>()
                .await
                .unwrap()
                .is_empty()
        );
        // Checks removed values
        let table_info = table_metadata_manager
            .table_info_manager()
            .get(table_id)
            .await
            .unwrap();
        assert!(table_info.is_none());
        let table_route = table_metadata_manager
            .table_route_manager()
            .table_route_storage()
            .get(table_id)
            .await
            .unwrap();
        assert!(table_route.is_none());
        // Logical delete removes the topic region mapping as well.
        let regions = table_metadata_manager
            .topic_region_manager
            .regions("greptimedb_topic0")
            .await
            .unwrap();
        assert_eq!(regions.len(), 0);
        let regions = table_metadata_manager
            .topic_region_manager
            .regions("greptimedb_topic1")
            .await
            .unwrap();
        assert_eq!(regions.len(), 0);
    }

    #[tokio::test]
    async fn test_rename_table() {
        let mem_kv = Arc::new(MemoryKvBackend::default());
        let table_metadata_manager = TableMetadataManager::new(mem_kv);
        let region_route = new_test_region_route();
        let region_routes = vec![region_route.clone()];
        let table_info = new_test_table_info();
        let table_id = table_info.ident.table_id;
        // creates metadata.
        create_physical_table_metadata(
            &table_metadata_manager,
            table_info.clone(),
            region_routes.clone(),
            HashMap::new(),
        )
        .await
        .unwrap();

        let new_table_name = "another_name".to_string();
        let table_info_value =
            DeserializedValueWithBytes::from_inner(TableInfoValue::new(table_info.clone()));

        table_metadata_manager
            .rename_table(&table_info_value, new_table_name.clone())
            .await
            .unwrap();
        // if remote metadata was updated, it should be ok.
        table_metadata_manager
            .rename_table(&table_info_value, new_table_name.clone())
            .await
            .unwrap();
        let mut modified_table_info = table_info.clone();
        modified_table_info.name = "hi".to_string();
        let modified_table_info_value =
            DeserializedValueWithBytes::from_inner(table_info_value.update(modified_table_info));
        // if the table_info_value is wrong, it should return an error.
        // The ABA problem.
        assert!(
            table_metadata_manager
                .rename_table(&modified_table_info_value, new_table_name.clone())
                .await
                .is_err()
        );

        let old_table_name = TableNameKey::new(
            &table_info.catalog_name,
            &table_info.schema_name,
            &table_info.name,
        );
        let new_table_name = TableNameKey::new(
            &table_info.catalog_name,
            &table_info.schema_name,
            &new_table_name,
        );

        assert!(
            table_metadata_manager
                .table_name_manager()
                .get(old_table_name)
                .await
                .unwrap()
                .is_none()
        );

        assert_eq!(
            table_metadata_manager
                .table_name_manager()
                .get(new_table_name)
                .await
                .unwrap()
                .unwrap()
                .table_id(),
            table_id
        );
    }

    #[tokio::test]
    async fn test_update_table_info() {
        let mem_kv = Arc::new(MemoryKvBackend::default());
        let table_metadata_manager = TableMetadataManager::new(mem_kv);
        let region_route = new_test_region_route();
        let region_routes = vec![region_route.clone()];
        let table_info = new_test_table_info();
        let table_id = table_info.ident.table_id;
        // creates metadata.
        create_physical_table_metadata(
            &table_metadata_manager,
            table_info.clone(),
            region_routes.clone(),
            HashMap::new(),
        )
        .await
        .unwrap();

        let mut new_table_info = table_info.clone();
        new_table_info.name = "hi".to_string();
        let current_table_info_value =
            DeserializedValueWithBytes::from_inner(TableInfoValue::new(table_info.clone()));
        // should be ok.
        table_metadata_manager
            .update_table_info(&current_table_info_value, None, new_table_info.clone())
            .await
            .unwrap();
        // if table info was updated, it should be ok.
        table_metadata_manager
            .update_table_info(&current_table_info_value, None, new_table_info.clone())
            .await
            .unwrap();

        // updated table_info should equal the `new_table_info`
        let updated_table_info = table_metadata_manager
            .table_info_manager()
            .get(table_id)
            .await
            .unwrap()
            .unwrap()
            .into_inner();
        assert_eq!(updated_table_info.table_info, new_table_info);

        let mut wrong_table_info = table_info.clone();
        wrong_table_info.name = "wrong".to_string();
        let wrong_table_info_value = DeserializedValueWithBytes::from_inner(
            current_table_info_value.update(wrong_table_info),
        );
        // if the current_table_info_value is wrong, it should return an error.
        // The ABA problem.
        assert!(
            table_metadata_manager
                .update_table_info(&wrong_table_info_value, None, new_table_info)
                .await
                .is_err()
        )
    }

    #[tokio::test]
    async fn test_update_table_leader_region_status() {
        let mem_kv = Arc::new(MemoryKvBackend::default());
        let table_metadata_manager = TableMetadataManager::new(mem_kv);
        let datanode = 1;
        let region_routes = vec![
            RegionRoute {
                region: Region {
                    id: 1.into(),
                    name: "r1".to_string(),
                    attrs: BTreeMap::new(),
                    partition_expr: Default::default(),
                },
                leader_peer: Some(Peer::new(datanode, "a2")),
                leader_state: Some(LeaderState::Downgrading),
                follower_peers: vec![],
                leader_down_since: Some(current_time_millis()),
                write_route_policy: None,
                ..Default::default()
            },
            RegionRoute {
                region: Region {
                    id: 2.into(),
                    name: "r2".to_string(),
                    attrs: BTreeMap::new(),
                    partition_expr: Default::default(),
                },
                leader_peer: Some(Peer::new(datanode, "a1")),
                leader_state: None,
                follower_peers: vec![],
                leader_down_since: None,
                write_route_policy: None,
                ..Default::default()
            },
        ];
        let table_info = new_test_table_info();
        let table_id = table_info.ident.table_id;
        let current_table_route_value = DeserializedValueWithBytes::from_inner(
            TableRouteValue::physical(region_routes.clone()),
        );

        // creates metadata.
        create_physical_table_metadata(
            &table_metadata_manager,
            table_info.clone(),
            region_routes.clone(),
            HashMap::new(),
        )
        .await
        .unwrap();

        table_metadata_manager
            .update_leader_region_status(table_id, &current_table_route_value, |region_route| {
                if region_route.leader_state.is_some() {
                    None
                } else {
                    Some(Some(LeaderState::Downgrading))
                }
            })
            .await
            .unwrap();

        let updated_route_value = table_metadata_manager
            .table_route_manager()
            .table_route_storage()
            .get(table_id)
            .await
            .unwrap()
            .unwrap();

        assert_eq!(
            updated_route_value.region_routes().unwrap()[0].leader_state,
            Some(LeaderState::Downgrading)
        );

        assert!(
            updated_route_value.region_routes().unwrap()[0]
                .leader_down_since
                .is_some()
        );

        assert_eq!(
            updated_route_value.region_routes().unwrap()[1].leader_state,
            Some(LeaderState::Downgrading)
        );
        assert!(
            updated_route_value.region_routes().unwrap()[1]
                .leader_down_since
                .is_some()
        );
        assert_eq!(
            updated_route_value.region_routes().unwrap()[0].ownership,
            None
        );
        let first = updated_route_value.region_routes().unwrap()[1]
            .ownership
            .unwrap();
        assert_eq!(first.leader_start_term, first.owner_term);
    }

    async fn assert_datanode_table(
        table_metadata_manager: &TableMetadataManager,
        table_id: u32,
        region_routes: &[RegionRoute],
    ) {
        let region_distribution = region_distribution(region_routes);
        for (datanode, regions) in region_distribution {
            let got = table_metadata_manager
                .datanode_table_manager()
                .get(&DatanodeTableKey::new(datanode, table_id))
                .await
                .unwrap()
                .unwrap();

            assert_eq!(got.regions, regions.leader_regions);
            assert_eq!(got.follower_regions, regions.follower_regions);
        }
    }

    #[tokio::test]
    async fn test_update_table_route() {
        let mem_kv = Arc::new(MemoryKvBackend::default());
        let table_metadata_manager = TableMetadataManager::new(mem_kv);
        let region_route = new_test_region_route();
        let region_routes = vec![region_route.clone()];
        let table_info = new_test_table_info();
        let table_id = table_info.ident.table_id;
        let engine = table_info.meta.engine.as_str();
        let region_storage_path =
            region_storage_path(&table_info.catalog_name, &table_info.schema_name);
        let current_table_route_value = DeserializedValueWithBytes::from_inner(
            TableRouteValue::physical(region_routes.clone()),
        );

        // creates metadata.
        create_physical_table_metadata(
            &table_metadata_manager,
            table_info.clone(),
            region_routes.clone(),
            HashMap::new(),
        )
        .await
        .unwrap();

        assert_datanode_table(&table_metadata_manager, table_id, &region_routes).await;
        let new_region_routes = vec![
            new_region_route(1, 1),
            new_region_route(2, 2),
            new_region_route(3, 3),
        ];
        // it should be ok.
        table_metadata_manager
            .update_table_route(
                table_id,
                RegionInfo {
                    engine: engine.to_string(),
                    region_storage_path: region_storage_path.clone(),
                    region_options: HashMap::new(),
                    region_wal_options: HashMap::new(),
                },
                &current_table_route_value,
                new_region_routes.clone(),
                &HashMap::new(),
                &HashMap::new(),
            )
            .await
            .unwrap();
        assert_datanode_table(&table_metadata_manager, table_id, &new_region_routes).await;

        // if the table route was updated. it should be ok.
        table_metadata_manager
            .update_table_route(
                table_id,
                RegionInfo {
                    engine: engine.to_string(),
                    region_storage_path: region_storage_path.clone(),
                    region_options: HashMap::new(),
                    region_wal_options: HashMap::new(),
                },
                &current_table_route_value,
                new_region_routes.clone(),
                &HashMap::new(),
                &HashMap::new(),
            )
            .await
            .unwrap();

        let current_table_route_value = DeserializedValueWithBytes::from_inner(
            current_table_route_value
                .inner
                .update(new_region_routes.clone())
                .unwrap(),
        );
        let new_region_routes = vec![new_region_route(2, 4), new_region_route(5, 5)];
        // it should be ok.
        table_metadata_manager
            .update_table_route(
                table_id,
                RegionInfo {
                    engine: engine.to_string(),
                    region_storage_path: region_storage_path.clone(),
                    region_options: HashMap::new(),
                    region_wal_options: HashMap::new(),
                },
                &current_table_route_value,
                new_region_routes.clone(),
                &HashMap::new(),
                &HashMap::new(),
            )
            .await
            .unwrap();
        assert_datanode_table(&table_metadata_manager, table_id, &new_region_routes).await;

        // if the current_table_route_value is wrong, it should return an error.
        // The ABA problem.
        let wrong_table_route_value = DeserializedValueWithBytes::from_inner(
            current_table_route_value
                .update(vec![
                    new_region_route(1, 1),
                    new_region_route(2, 2),
                    new_region_route(3, 3),
                    new_region_route(4, 4),
                ])
                .unwrap(),
        );
        assert!(
            table_metadata_manager
                .update_table_route(
                    table_id,
                    RegionInfo {
                        engine: engine.to_string(),
                        region_storage_path: region_storage_path.clone(),
                        region_options: HashMap::new(),
                        region_wal_options: HashMap::new(),
                    },
                    &wrong_table_route_value,
                    new_region_routes,
                    &HashMap::new(),
                    &HashMap::new(),
                )
                .await
                .is_err()
        );
    }

    #[tokio::test]
    async fn test_update_table_route_with_topic_region_mapping() {
        let mem_kv = Arc::new(MemoryKvBackend::default());
        let table_metadata_manager = TableMetadataManager::new(mem_kv.clone());
        let region_route = new_test_region_route();
        let region_routes = vec![region_route.clone()];
        let table_info = new_test_table_info();
        let table_id = table_info.ident.table_id;
        let engine = table_info.meta.engine.as_str();
        let region_storage_path =
            region_storage_path(&table_info.catalog_name, &table_info.schema_name);

        // Create initial metadata with Kafka WAL options
        let old_region_wal_options: RegionWalOptions = vec![
            (
                1,
                WalOptions::Kafka(KafkaWalOptions::new("topic_1".to_string())),
            ),
            (
                2,
                WalOptions::Kafka(KafkaWalOptions::new("topic_2".to_string())),
            ),
        ]
        .into_iter()
        .collect();

        create_physical_table_metadata(
            &table_metadata_manager,
            table_info.clone(),
            region_routes.clone(),
            old_region_wal_options.clone(),
        )
        .await
        .unwrap();

        let current_table_route_value = DeserializedValueWithBytes::from_inner(
            TableRouteValue::physical(region_routes.clone()),
        );

        // Verify initial topic region mappings exist
        let region_id_1 = RegionId::new(table_id, 1);
        let region_id_2 = RegionId::new(table_id, 2);
        let topic_1_key = TopicRegionKey::new(region_id_1, "topic_1");
        let topic_2_key = TopicRegionKey::new(region_id_2, "topic_2");
        assert!(
            table_metadata_manager
                .topic_region_manager
                .get(topic_1_key.clone())
                .await
                .unwrap()
                .is_some()
        );
        assert!(
            table_metadata_manager
                .topic_region_manager
                .get(topic_2_key.clone())
                .await
                .unwrap()
                .is_some()
        );

        // Test 1: Add new region with new topic
        let new_region_routes = vec![
            new_region_route(1, 1),
            new_region_route(2, 2),
            new_region_route(3, 3), // New region
        ];
        let new_region_wal_options: RegionWalOptions = vec![
            (
                1,
                WalOptions::Kafka(KafkaWalOptions::new("topic_1".to_string())), // Unchanged
            ),
            (
                2,
                WalOptions::Kafka(KafkaWalOptions::new("topic_2".to_string())), // Unchanged
            ),
            (
                3,
                WalOptions::Kafka(KafkaWalOptions::new("topic_3".to_string())), // New topic
            ),
        ]
        .into_iter()
        .collect();
        let current_table_route_value_updated = DeserializedValueWithBytes::from_inner(
            current_table_route_value
                .inner
                .update(new_region_routes.clone())
                .unwrap(),
        );
        table_metadata_manager
            .update_table_route(
                table_id,
                RegionInfo {
                    engine: engine.to_string(),
                    region_storage_path: region_storage_path.clone(),
                    region_options: HashMap::new(),
                    region_wal_options: old_region_wal_options.clone(),
                },
                &current_table_route_value,
                new_region_routes.clone(),
                &HashMap::new(),
                &new_region_wal_options,
            )
            .await
            .unwrap();
        // Verify new topic region mapping was created
        let region_id_3 = RegionId::new(table_id, 3);
        let topic_3_key = TopicRegionKey::new(region_id_3, "topic_3");
        assert!(
            table_metadata_manager
                .topic_region_manager
                .get(topic_3_key)
                .await
                .unwrap()
                .is_some()
        );
        // Test 2: Remove a region and change topic for another
        let newer_region_routes = vec![
            new_region_route(1, 1),
            // Region 2 removed
            // Region 3 now has different topic
        ];
        let newer_region_wal_options: RegionWalOptions = vec![
            (
                1,
                WalOptions::Kafka(KafkaWalOptions::new("topic_1".to_string())), // Unchanged
            ),
            (
                3,
                WalOptions::Kafka(KafkaWalOptions::new("topic_3_new".to_string())), // Changed topic
            ),
        ]
        .into_iter()
        .collect();
        table_metadata_manager
            .update_table_route(
                table_id,
                RegionInfo {
                    engine: engine.to_string(),
                    region_storage_path: region_storage_path.clone(),
                    region_options: HashMap::new(),
                    region_wal_options: new_region_wal_options.clone(),
                },
                &current_table_route_value_updated,
                newer_region_routes.clone(),
                &HashMap::new(),
                &newer_region_wal_options,
            )
            .await
            .unwrap();
        // Verify region 2 mapping was deleted
        let topic_2_key_new = TopicRegionKey::new(region_id_2, "topic_2");
        assert!(
            table_metadata_manager
                .topic_region_manager
                .get(topic_2_key_new)
                .await
                .unwrap()
                .is_none()
        );
        // Verify region 3 old topic mapping was deleted
        let topic_3_key_old = TopicRegionKey::new(region_id_3, "topic_3");
        assert!(
            table_metadata_manager
                .topic_region_manager
                .get(topic_3_key_old)
                .await
                .unwrap()
                .is_none()
        );
        // Verify region 3 new topic mapping was created
        let topic_3_key_new = TopicRegionKey::new(region_id_3, "topic_3_new");
        assert!(
            table_metadata_manager
                .topic_region_manager
                .get(topic_3_key_new)
                .await
                .unwrap()
                .is_some()
        );
        // Verify region 1 mapping still exists (unchanged)
        assert!(
            table_metadata_manager
                .topic_region_manager
                .get(topic_1_key)
                .await
                .unwrap()
                .is_some()
        );
    }

    #[tokio::test]
    async fn test_destroy_logical_tables_metadata_limits_and_partial_failure() {
        use crate::kv_backend::test_util::MockKvBackendBuilder;
        use crate::rpc::store::{BatchDeleteRequest, BatchDeleteResponse};
        use std::sync::Mutex;
        use std::sync::atomic::{AtomicUsize, Ordering};

        for txn_limit in [None, Some(1), Some(3), Some(127), Some(128), Some(129)] {
            let limit = txn_limit.unwrap_or(TableMetadataManager::TABLE_IDENTITY_KEYS);
            let tables = (0..65)
                .map(|id| {
                    (
                        id,
                        TableName::new("greptime", "public", format!("logical_{id}")),
                    )
                })
                .collect::<Vec<_>>();
            let remaining = Arc::new(Mutex::new(
                tables
                    .iter()
                    .flat_map(|(id, name)| TableMetadataManager::table_identity_keys(*id, name))
                    .collect::<HashSet<_>>(),
            ));
            let requests = Arc::new(AtomicUsize::new(0));
            let mut builder = MockKvBackendBuilder::default();
            if let Some(limit) = txn_limit {
                builder.max_txn_ops(limit);
            }
            let backend = builder
                .batch_delete_fn({
                    let remaining = remaining.clone();
                    let requests = requests.clone();
                    Arc::new(move |req: BatchDeleteRequest| {
                        assert!(!req.keys.is_empty());
                        assert!(req.keys.len() <= limit);
                        if limit >= 4 {
                            assert_eq!(req.keys.len() % 4, 0, "single-table keys stay together");
                        }
                        for key in &req.keys {
                            remaining.lock().unwrap().remove(key);
                        }
                        // Simulate a response lost after the second chunk committed.
                        if requests.fetch_add(1, Ordering::Relaxed) == 1 {
                            return crate::error::UnexpectedSnafu {
                                err_msg: "injected lost response",
                            }
                            .fail();
                        }
                        Ok(BatchDeleteResponse::default())
                    })
                })
                .build()
                .unwrap();
            let manager = TableMetadataManager::new(Arc::new(backend));
            assert!(
                manager
                    .destroy_logical_tables_metadata(&tables)
                    .await
                    .is_err()
            );
            assert!(!remaining.lock().unwrap().is_empty());
            manager
                .destroy_logical_tables_metadata(&tables)
                .await
                .unwrap();
            assert!(remaining.lock().unwrap().is_empty());
            assert_eq!(
                requests.load(Ordering::Relaxed),
                2 + if limit < 4 {
                    65_usize * 4_usize.div_ceil(limit)
                } else {
                    65_usize.div_ceil(limit / 4)
                }
            );
        }
    }

    #[tokio::test]
    async fn test_destroy_table_metadata() {
        let mem_kv = Arc::new(MemoryKvBackend::default());
        let table_metadata_manager = TableMetadataManager::new(mem_kv.clone());
        let table_id = 1025;
        let table_name = "foo";
        let task = test_create_table_task(table_name, table_id);
        let options = create_mixed_region_wal_options();
        let serialized_options = options.clone();
        table_metadata_manager
            .create_table_metadata(
                task.table_info,
                TableRouteValue::physical(vec![
                    RegionRoute {
                        region: Region::new_test(RegionId::new(table_id, 1)),
                        leader_peer: Some(Peer::empty(1)),
                        follower_peers: vec![Peer::empty(5)],
                        leader_state: None,
                        leader_down_since: None,
                        write_route_policy: None,
                        ..Default::default()
                    },
                    RegionRoute {
                        region: Region::new_test(RegionId::new(table_id, 2)),
                        leader_peer: Some(Peer::empty(2)),
                        follower_peers: vec![Peer::empty(4)],
                        leader_state: None,
                        leader_down_since: None,
                        write_route_policy: None,
                        ..Default::default()
                    },
                    RegionRoute {
                        region: Region::new_test(RegionId::new(table_id, 3)),
                        leader_peer: Some(Peer::empty(3)),
                        follower_peers: vec![],
                        leader_state: None,
                        leader_down_since: None,
                        write_route_policy: None,
                        ..Default::default()
                    },
                ]),
                serialized_options,
            )
            .await
            .unwrap();
        let table_name = TableName::new(DEFAULT_CATALOG_NAME, DEFAULT_SCHEMA_NAME, table_name);
        let table_route_value = table_metadata_manager
            .table_route_manager
            .table_route_storage()
            .get_with_raw_bytes(table_id)
            .await
            .unwrap()
            .unwrap();
        table_metadata_manager
            .destroy_table_metadata(table_id, &table_name, &table_route_value, &options)
            .await
            .unwrap();
        assert!(mem_kv.is_empty());
    }

    #[tokio::test]
    async fn test_restore_table_metadata() {
        let mem_kv = Arc::new(MemoryKvBackend::default());
        let table_metadata_manager = TableMetadataManager::new(mem_kv.clone());
        let table_id = 1025;
        let table_name = "foo";
        let task = test_create_table_task(table_name, table_id);
        let options = create_mixed_region_wal_options();
        let serialized_options = options.clone();
        table_metadata_manager
            .create_table_metadata(
                task.table_info,
                TableRouteValue::physical(vec![
                    RegionRoute {
                        region: Region::new_test(RegionId::new(table_id, 1)),
                        leader_peer: Some(Peer::empty(1)),
                        follower_peers: vec![Peer::empty(5)],
                        leader_state: None,
                        leader_down_since: None,
                        write_route_policy: None,
                        ownership: Some(RegionOwnership {
                            owner_term: 6,
                            leader_start_term: 5,
                        }),
                    },
                    RegionRoute {
                        region: Region::new_test(RegionId::new(table_id, 2)),
                        leader_peer: Some(Peer::empty(2)),
                        follower_peers: vec![Peer::empty(4)],
                        leader_state: None,
                        leader_down_since: None,
                        write_route_policy: None,
                        ..Default::default()
                    },
                    RegionRoute {
                        region: Region::new_test(RegionId::new(table_id, 3)),
                        leader_peer: Some(Peer::empty(3)),
                        follower_peers: vec![],
                        leader_state: None,
                        leader_down_since: None,
                        write_route_policy: None,
                        ..Default::default()
                    },
                ]),
                serialized_options,
            )
            .await
            .unwrap();
        let expected_result = mem_kv.dump();
        let table_route_value = table_metadata_manager
            .table_route_manager
            .table_route_storage()
            .get_with_raw_bytes(table_id)
            .await
            .unwrap()
            .unwrap();
        let region_routes = table_route_value.region_routes().unwrap();
        let table_name = TableName::new(DEFAULT_CATALOG_NAME, DEFAULT_SCHEMA_NAME, table_name);
        let table_route_value = TableRouteValue::physical(region_routes.clone());
        table_metadata_manager
            .delete_table_metadata(table_id, &table_name, &table_route_value, &options, None)
            .await
            .unwrap();
        table_metadata_manager
            .restore_table_metadata(table_id, &table_name, &table_route_value, &options)
            .await
            .unwrap();
        let kvs = mem_kv.dump();
        assert_eq!(kvs, expected_result);
        // Should be ignored.
        table_metadata_manager
            .restore_table_metadata(table_id, &table_name, &table_route_value, &options)
            .await
            .unwrap();
        let kvs = mem_kv.dump();
        assert_eq!(kvs, expected_result);
    }

    #[tokio::test]
    async fn test_delete_orphan_topic_regions_keeps_keys_of_restored_table() {
        let mem_kv = Arc::new(MemoryKvBackend::default());
        let restore_before_txn = Arc::new(AtomicBool::new(false));
        let kv_backend = {
            let mem_kv = mem_kv.clone();
            let restore_before_txn = restore_before_txn.clone();
            Arc::new(TxnObservingKvBackend {
                inner: mem_kv.clone(),
                // Brings the route back as UNDROP's first transaction does, after the orphan
                // check has read the dropped state.
                before_txn: Box::new(move || {
                    if !restore_before_txn.swap(false, Ordering::SeqCst) {
                        return;
                    }
                    let route_key = TableRouteKey::new(1025).to_bytes();
                    let tombstone_route_key = [b"__tombstone/".as_slice(), &route_key].concat();
                    let route = futures::executor::block_on(mem_kv.get(&tombstone_route_key))
                        .unwrap()
                        .unwrap();
                    futures::executor::block_on(mem_kv.put(PutRequest {
                        key: route_key,
                        value: route.value,
                        prev_kv: false,
                    }))
                    .unwrap();
                }),
            })
        };
        let table_metadata_manager = TableMetadataManager::new(kv_backend);
        let topic = "topic";
        let wal_options = HashMap::from([(
            1,
            WalOptions::Kafka(KafkaWalOptions::new(topic.to_string())),
        )]);
        let route = TableRouteValue::physical(vec![RegionRoute {
            region: Region::new_test(RegionId::new(1025, 1)),
            leader_peer: Some(Peer::empty(1)),
            ..Default::default()
        }]);
        let table_name = TableName::new(DEFAULT_CATALOG_NAME, DEFAULT_SCHEMA_NAME, "dropped");
        table_metadata_manager
            .create_table_metadata(
                test_create_table_task("dropped", 1025).table_info,
                route.clone(),
                wal_options.clone(),
            )
            .await
            .unwrap();
        table_metadata_manager
            .delete_table_metadata(1025, &table_name, &route, &wal_options, None)
            .await
            .unwrap();
        let region_id = RegionId::new(1025, 1);
        table_metadata_manager
            .topic_region_manager()
            .put(TopicRegionKey::new(region_id, topic))
            .await
            .unwrap();

        restore_before_txn.store(true, Ordering::SeqCst);
        let deleted = table_metadata_manager
            .delete_orphan_topic_regions(topic, &[region_id])
            .await
            .unwrap();
        assert!(deleted.is_empty());
        assert!(
            table_metadata_manager
                .topic_region_manager()
                .get(TopicRegionKey::new(region_id, topic))
                .await
                .unwrap()
                .is_some()
        );
    }

    #[tokio::test]
    async fn test_delete_orphan_topic_regions() {
        let mem_kv = Arc::new(MemoryKvBackend::default());
        let table_metadata_manager = TableMetadataManager::new(mem_kv.clone());
        let topic = "topic";
        let wal_options = |regions: &[RegionNumber]| {
            regions
                .iter()
                .map(|region| {
                    (
                        *region,
                        WalOptions::Kafka(KafkaWalOptions::new(topic.to_string())),
                    )
                })
                .collect::<HashMap<_, _>>()
        };
        let route = |table_id: TableId, regions: &[RegionNumber]| {
            TableRouteValue::physical(
                regions
                    .iter()
                    .map(|region| RegionRoute {
                        region: Region::new_test(RegionId::new(table_id, *region)),
                        leader_peer: Some(Peer::empty(1)),
                        ..Default::default()
                    })
                    .collect(),
            )
        };
        let (dropped_table, live_table, destroyed_table) = (1025, 1026, 2000);
        // The live table's route no longer holds region 2, which still has a key.
        for (table_id, name, routed) in [
            (dropped_table, "dropped", &[1, 2][..]),
            (live_table, "live", &[1][..]),
        ] {
            table_metadata_manager
                .create_table_metadata(
                    test_create_table_task(name, table_id).table_info,
                    route(table_id, routed),
                    wal_options(&[1, 2]),
                )
                .await
                .unwrap();
        }
        let dropped_name = TableName::new(DEFAULT_CATALOG_NAME, DEFAULT_SCHEMA_NAME, "dropped");
        table_metadata_manager
            .delete_table_metadata(
                dropped_table,
                &dropped_name,
                &route(dropped_table, &[1, 2]),
                &wal_options(&[1, 2]),
                None,
            )
            .await
            .unwrap();
        let resurrected = RegionId::new(dropped_table, 1);
        // No tombstone copy: a DROP that has moved the route but not yet this key.
        let not_moved = RegionId::new(dropped_table, 3);
        let destroyed = RegionId::new(destroyed_table, 1);
        let routed = RegionId::new(live_table, 1);
        let unrouted = RegionId::new(live_table, 2);
        let topic_region_manager = table_metadata_manager.topic_region_manager();
        for region_id in [resurrected, not_moved, destroyed] {
            topic_region_manager
                .put(TopicRegionKey::new(region_id, topic))
                .await
                .unwrap();
        }

        let mut deleted = table_metadata_manager
            .delete_orphan_topic_regions(
                topic,
                &[resurrected, not_moved, destroyed, routed, unrouted],
            )
            .await
            .unwrap();
        deleted.sort();
        assert_eq!(deleted, vec![resurrected, unrouted, destroyed]);
        let mut remaining = topic_region_manager
            .regions(topic)
            .await
            .unwrap()
            .into_keys()
            .collect::<Vec<_>>();
        remaining.sort();
        assert_eq!(remaining, vec![not_moved, routed]);

        topic_region_manager
            .delete(TopicRegionKey::new(not_moved, topic))
            .await
            .unwrap();
        // The resurrected key would make the restore fail with `TombstoneTargetAlreadyExists`.
        table_metadata_manager
            .restore_table_metadata(
                dropped_table,
                &dropped_name,
                &route(dropped_table, &[1, 2]),
                &wal_options(&[1, 2]),
            )
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn test_dropped_table_metadata_enumeration_and_lookup() {
        let table_id = 1025;
        let table_name = "foo";
        let (_, table_metadata_manager, table_name, table_info, region_routes, options) =
            create_dropped_physical_table_metadata(
                table_id,
                table_name,
                vec![
                    test_physical_region_route(table_id, 1, 1, vec![5]),
                    test_physical_region_route(table_id, 2, 2, vec![4]),
                    test_physical_region_route(table_id, 3, 3, vec![]),
                ],
                create_mixed_region_wal_options(),
            )
            .await;

        let dropped_tables = table_metadata_manager.list_dropped_tables().await.unwrap();
        assert_eq!(dropped_tables.len(), 1);
        assert_eq!(dropped_tables[0].table_id, table_id);
        assert_eq!(dropped_tables[0].table_name, table_name);

        let dropped_table = table_metadata_manager
            .get_dropped_table(&table_name)
            .await
            .unwrap()
            .unwrap();
        assert_dropped_table_metadata(
            &dropped_table,
            table_id,
            &table_name,
            &table_info,
            &region_routes,
            &options,
        );

        let dropped_table_by_id = table_metadata_manager
            .get_dropped_table_by_id(table_id)
            .await
            .unwrap()
            .unwrap();
        assert_dropped_table_metadata(
            &dropped_table_by_id,
            table_id,
            &table_name,
            &table_info,
            &region_routes,
            &options,
        );
    }

    #[tokio::test]
    async fn test_list_dropped_tables_batches_timestamp_lookup() {
        let mem_kv = Arc::new(MemoryKvBackend::default());
        let table_metadata_manager = TableMetadataManager::new(mem_kv.clone());
        for (table_id, table_name, dropped_at) in
            [(1025, "legacy", None), (1026, "marked", Some(1234))]
        {
            let task = test_create_table_task(table_name, table_id);
            let table_name = task.table_name();
            let table_route = TableRouteValue::physical(vec![]);
            table_metadata_manager
                .create_table_metadata(task.table_info, table_route.clone(), HashMap::new())
                .await
                .unwrap();
            table_metadata_manager
                .delete_table_metadata(
                    table_id,
                    &table_name,
                    &table_route,
                    &HashMap::new(),
                    dropped_at,
                )
                .await
                .unwrap();
        }
        let all_tombstones = mem_kv
            .range(RangeRequest::new().with_prefix("__tombstone/"))
            .await
            .unwrap()
            .kvs;
        let range_calls = Arc::new(AtomicUsize::new(0));
        let batch_get_calls = Arc::new(AtomicUsize::new(0));
        let mock = MockKvBackend {
            capabilities: Default::default(),
            range_fn: Some({
                let all_tombstones = all_tombstones.clone();
                let range_calls = range_calls.clone();
                Arc::new(move |req| {
                    range_calls.fetch_add(1, Ordering::Relaxed);
                    let kvs = all_tombstones
                        .iter()
                        .filter(|kv| {
                            if req.range_end.is_empty() {
                                kv.key == req.key
                            } else {
                                kv.key >= req.key && kv.key < req.range_end
                            }
                        })
                        .cloned()
                        .collect();
                    Ok(RangeResponse { kvs, more: false })
                })
            }),
            range_async_fn: None,
            batch_get_fn: Some({
                let batch_get_calls = batch_get_calls.clone();
                Arc::new(move |req| {
                    batch_get_calls.fetch_add(1, Ordering::Relaxed);
                    let kvs = all_tombstones
                        .iter()
                        .filter(|kv| req.keys.contains(&kv.key))
                        .cloned()
                        .collect();
                    Ok(BatchGetResponse { kvs })
                })
            }),
            put_fn: None,
            batch_put_fn: None,
            delete_range_fn: None,
            batch_delete_fn: None,
            txn: None,
            max_txn_ops: None,
        };
        let table_metadata_manager = TableMetadataManager::new(Arc::new(mock));

        let dropped_tables = table_metadata_manager.list_dropped_tables().await.unwrap();

        assert_eq!(
            dropped_tables
                .iter()
                .map(|table| (table.table_id, table.dropped_at))
                .collect::<Vec<_>>(),
            vec![(1025, None), (1026, Some(1234))]
        );
        assert_eq!(range_calls.load(Ordering::Relaxed), 1);
        assert_eq!(batch_get_calls.load(Ordering::Relaxed), 1);
    }

    #[tokio::test]
    async fn test_dropped_table_lookup_survives_live_name_recreation() {
        let dropped_table_id = 1025;
        let recreated_table_id = 1026;
        let table_name = "foo";
        let (
            _,
            table_metadata_manager,
            dropped_table_name,
            dropped_table_info,
            region_routes,
            options,
        ) = create_dropped_physical_table_metadata(
            dropped_table_id,
            table_name,
            vec![
                test_physical_region_route(dropped_table_id, 1, 1, vec![5]),
                test_physical_region_route(dropped_table_id, 2, 2, vec![4]),
            ],
            create_mock_region_wal_options(),
        )
        .await;

        let recreated_task = test_create_table_task(table_name, recreated_table_id);
        table_metadata_manager
            .create_table_metadata(
                recreated_task.table_info,
                TableRouteValue::physical(vec![test_physical_region_route(
                    recreated_table_id,
                    1,
                    4,
                    vec![],
                )]),
                HashMap::new(),
            )
            .await
            .unwrap();

        assert_eq!(
            table_metadata_manager
                .table_name_manager()
                .get(TableNameKey::from(&dropped_table_name))
                .await
                .unwrap()
                .unwrap()
                .table_id(),
            recreated_table_id
        );

        let dropped_table = table_metadata_manager
            .get_dropped_table(&dropped_table_name)
            .await
            .unwrap()
            .unwrap();
        assert_dropped_table_metadata(
            &dropped_table,
            dropped_table_id,
            &dropped_table_name,
            &dropped_table_info,
            &region_routes,
            &options,
        );

        let dropped_tables = table_metadata_manager.list_dropped_tables().await.unwrap();
        assert_eq!(dropped_tables.len(), 1);
        assert_eq!(dropped_tables[0].table_id, dropped_table_id);
        assert_eq!(dropped_tables[0].table_name, dropped_table_name);
    }

    #[tokio::test]
    async fn test_dropped_table_exact_lookup_ignores_unrelated_malformed_table_name_tombstone() {
        let table_id = 1025;
        let table_name = "foo";
        let (mem_kv, table_metadata_manager, table_name, table_info, region_routes, options) =
            create_dropped_physical_table_metadata(
                table_id,
                table_name,
                vec![
                    test_physical_region_route(table_id, 1, 1, vec![5]),
                    test_physical_region_route(table_id, 2, 2, vec![4]),
                ],
                create_mixed_region_wal_options(),
            )
            .await;

        mem_kv
            .put(
                PutRequest::new()
                    .with_key("__tombstone/__table_name/not-a-table-name-key")
                    .with_value("malformed"),
            )
            .await
            .unwrap();

        let dropped_table = table_metadata_manager
            .get_dropped_table(&table_name)
            .await
            .unwrap()
            .unwrap();
        assert_dropped_table_metadata(
            &dropped_table,
            table_id,
            &table_name,
            &table_info,
            &region_routes,
            &options,
        );
    }

    #[tokio::test]
    async fn test_dropped_table_exact_lookup_tracks_reused_name_after_purge() {
        let old_table_id = 1025;
        let new_table_id = 1026;
        let (_, manager, table_name, _, old_routes, old_options) =
            create_dropped_physical_table_metadata(
                old_table_id,
                "foo",
                vec![test_physical_region_route(old_table_id, 1, 1, vec![])],
                HashMap::new(),
            )
            .await;

        manager
            .delete_table_metadata_tombstone(
                old_table_id,
                &table_name,
                &TableRouteValue::physical(old_routes),
                &old_options,
            )
            .await
            .unwrap();
        let new_task = test_create_table_task("foo", new_table_id);
        let new_info = new_task.table_info.clone();
        let new_route =
            TableRouteValue::physical(vec![test_physical_region_route(new_table_id, 1, 1, vec![])]);
        manager
            .create_table_metadata(new_task.table_info, new_route.clone(), HashMap::new())
            .await
            .unwrap();
        manager
            .delete_table_metadata(new_table_id, &table_name, &new_route, &HashMap::new(), None)
            .await
            .unwrap();

        let dropped = manager
            .get_dropped_table(&table_name)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(new_table_id, dropped.table_id);
        assert_eq!(new_info, dropped.table_info_value.table_info);
    }

    #[tokio::test]
    async fn test_dropped_table_exact_lookup_missing() {
        let manager = TableMetadataManager::new(Arc::new(MemoryKvBackend::default()));

        assert!(
            manager
                .get_dropped_table(&TableName::new("greptime", "public", "missing"))
                .await
                .unwrap()
                .is_none()
        );
    }

    #[tokio::test]
    async fn test_create_update_view_info() {
        let mem_kv = Arc::new(MemoryKvBackend::default());
        let table_metadata_manager = TableMetadataManager::new(mem_kv);

        let view_info = new_test_table_info();

        let view_id = view_info.ident.table_id;

        let logical_plan: Vec<u8> = vec![1, 2, 3];
        let columns = vec!["a".to_string()];
        let plan_columns = vec!["number".to_string()];
        let table_names = new_test_table_names();
        let definition = "CREATE VIEW test AS SELECT * FROM numbers";

        // Create metadata
        table_metadata_manager
            .create_view_metadata(
                view_info.clone(),
                logical_plan.clone(),
                table_names.clone(),
                columns.clone(),
                plan_columns.clone(),
                definition.to_string(),
            )
            .await
            .unwrap();

        {
            // assert view info
            let current_view_info = table_metadata_manager
                .view_info_manager()
                .get(view_id)
                .await
                .unwrap()
                .unwrap()
                .into_inner();
            assert_eq!(current_view_info.view_info, logical_plan);
            assert_eq!(current_view_info.table_names, table_names);
            assert_eq!(current_view_info.definition, definition);
            assert_eq!(current_view_info.columns, columns);
            assert_eq!(current_view_info.plan_columns, plan_columns);
            // assert table info
            let current_table_info = table_metadata_manager
                .table_info_manager()
                .get(view_id)
                .await
                .unwrap()
                .unwrap()
                .into_inner();
            assert_eq!(current_table_info.table_info, view_info);
        }

        let new_logical_plan: Vec<u8> = vec![4, 5, 6];
        let new_table_names = {
            let mut set = HashSet::new();
            set.insert(TableName {
                catalog_name: "greptime".to_string(),
                schema_name: "public".to_string(),
                table_name: "b_table".to_string(),
            });
            set.insert(TableName {
                catalog_name: "greptime".to_string(),
                schema_name: "public".to_string(),
                table_name: "c_table".to_string(),
            });
            set
        };
        let new_columns = vec!["b".to_string()];
        let new_plan_columns = vec!["number2".to_string()];
        let new_definition = "CREATE VIEW test AS SELECT * FROM b_table join c_table";

        let current_view_info_value = DeserializedValueWithBytes::from_inner(ViewInfoValue::new(
            logical_plan.clone().into(),
            table_names,
            columns,
            plan_columns,
            definition.to_string(),
        ));
        // should be ok.
        table_metadata_manager
            .update_view_info(
                view_id,
                &current_view_info_value,
                new_logical_plan.clone(),
                new_table_names.clone(),
                new_columns.clone(),
                new_plan_columns.clone(),
                new_definition.to_string(),
            )
            .await
            .unwrap();
        // if table info was updated, it should be ok.
        table_metadata_manager
            .update_view_info(
                view_id,
                &current_view_info_value,
                new_logical_plan.clone(),
                new_table_names.clone(),
                new_columns.clone(),
                new_plan_columns.clone(),
                new_definition.to_string(),
            )
            .await
            .unwrap();

        // updated view_info should equal the `new_logical_plan`
        let updated_view_info = table_metadata_manager
            .view_info_manager()
            .get(view_id)
            .await
            .unwrap()
            .unwrap()
            .into_inner();
        assert_eq!(updated_view_info.view_info, new_logical_plan);
        assert_eq!(updated_view_info.table_names, new_table_names);
        assert_eq!(updated_view_info.definition, new_definition);
        assert_eq!(updated_view_info.columns, new_columns);
        assert_eq!(updated_view_info.plan_columns, new_plan_columns);

        let wrong_view_info = logical_plan.clone();
        let wrong_definition = "wrong_definition";
        let wrong_view_info_value =
            DeserializedValueWithBytes::from_inner(current_view_info_value.update(
                wrong_view_info.into(),
                new_table_names.clone(),
                new_columns.clone(),
                new_plan_columns.clone(),
                wrong_definition.to_string(),
            ));
        // if the current_view_info_value is wrong, it should return an error.
        // The ABA problem.
        assert!(
            table_metadata_manager
                .update_view_info(
                    view_id,
                    &wrong_view_info_value,
                    new_logical_plan.clone(),
                    new_table_names.clone(),
                    vec!["c".to_string()],
                    vec!["number3".to_string()],
                    wrong_definition.to_string(),
                )
                .await
                .is_err()
        );

        // The view_info is not changed.
        let current_view_info = table_metadata_manager
            .view_info_manager()
            .get(view_id)
            .await
            .unwrap()
            .unwrap()
            .into_inner();
        assert_eq!(current_view_info.view_info, new_logical_plan);
        assert_eq!(current_view_info.table_names, new_table_names);
        assert_eq!(current_view_info.definition, new_definition);
        assert_eq!(current_view_info.columns, new_columns);
        assert_eq!(current_view_info.plan_columns, new_plan_columns);
    }

    #[test]
    fn test_region_role_set_deserialize() {
        let s = r#"{"leader_regions": [1, 2, 3], "follower_regions": [4, 5, 6]}"#;
        let region_role_set: RegionRoleSet = serde_json::from_str(s).unwrap();
        assert_eq!(region_role_set.leader_regions, vec![1, 2, 3]);
        assert_eq!(region_role_set.follower_regions, vec![4, 5, 6]);

        let s = r#"[1, 2, 3]"#;
        let region_role_set: RegionRoleSet = serde_json::from_str(s).unwrap();
        assert_eq!(region_role_set.leader_regions, vec![1, 2, 3]);
        assert!(region_role_set.follower_regions.is_empty());
    }

    #[test]
    fn test_region_distribution_deserialize() {
        let s = r#"{"1": [1,2,3], "2": {"leader_regions": [7, 8, 9], "follower_regions": [10, 11, 12]}}"#;
        let region_distribution: RegionDistribution = serde_json::from_str(s).unwrap();
        assert_eq!(region_distribution.len(), 2);
        assert_eq!(region_distribution[&1].leader_regions, vec![1, 2, 3]);
        assert!(region_distribution[&1].follower_regions.is_empty());
        assert_eq!(region_distribution[&2].leader_regions, vec![7, 8, 9]);
        assert_eq!(region_distribution[&2].follower_regions, vec![10, 11, 12]);
    }
}
