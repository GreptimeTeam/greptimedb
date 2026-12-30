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

use common_catalog::consts::{METRIC_ENGINE, MITO_ENGINE};
use common_time::util::current_time_millis;
use futures::TryStreamExt;
use serde::{Deserialize, Serialize};
use table::metadata::TableId;
use table::table_name::TableName;

use crate::error::Result;
use crate::key::datanode_table::RegionInfo;
use crate::key::table_name::{TableNameKey, TableNameValue};
use crate::key::table_route::{PhysicalTableRouteValue, TableRouteValue};
use crate::key::{
    DROPPED_TABLE_KEY_PREFIX, MetadataKey, MetadataValue, TableMetadataManager, dropped_at_key,
};
use crate::kv_backend::KvBackendRef;
use crate::kv_backend::txn::{Compare, CompareOp, Txn, TxnOp};
use crate::range_stream::{DEFAULT_PAGE_SIZE, PaginationStream};
use crate::rpc::router::RegionRoute;
use crate::rpc::store::{BatchDeleteRequest, PutRequest, RangeRequest};

/// Everything that [`DroppedTableGc`](crate::dropped_table_gc::DroppedTableGc) needs to delete what
/// a dropped physical table may leave. It doesn't depend on any other metadata, which the drop
/// deletes in several steps.
///
/// It is written before the drop changes anything, so the table may still exist. A table that is
/// dropped with a retention has none. Its metadata is kept in the tombstones.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct DroppedTableValue {
    pub table_id: TableId,
    pub table_name: TableName,
    pub table_route: PhysicalTableRouteValue,
    pub region_info: RegionInfo,
    /// When the drop started, in milliseconds since the Unix epoch.
    pub dropped_at: i64,
}

/// Manages the [`DroppedTableValue`]s.
///
/// The layout: `__dropped_table/{table_id}`.
pub struct DroppedTableManager {
    kv_backend: KvBackendRef,
}

impl DroppedTableManager {
    pub fn new(kv_backend: KvBackendRef) -> Self {
        Self { kv_backend }
    }

    fn key(table_id: TableId) -> Vec<u8> {
        format!("{DROPPED_TABLE_KEY_PREFIX}/{table_id}").into_bytes()
    }

    pub async fn put(&self, value: &DroppedTableValue) -> Result<()> {
        let request = PutRequest::new()
            .with_key(Self::key(value.table_id))
            .with_value(value.try_as_raw_value()?);
        self.kv_backend.put(request).await?;
        Ok(())
    }

    pub async fn get(&self, table_id: TableId) -> Result<Option<DroppedTableValue>> {
        self.kv_backend
            .get(&Self::key(table_id))
            .await?
            .map(|kv| DroppedTableValue::try_from_raw_value(&kv.value))
            .transpose()
    }

    pub async fn delete(&self, table_id: TableId) -> Result<()> {
        self.kv_backend.delete(&Self::key(table_id), false).await?;
        Ok(())
    }

    /// Returns the ids of all recorded tables.
    pub async fn table_ids(&self) -> Result<Vec<TableId>> {
        let request = RangeRequest::new().with_prefix(format!("{DROPPED_TABLE_KEY_PREFIX}/"));
        PaginationStream::new(self.kv_backend.clone(), request, DEFAULT_PAGE_SIZE, |kv| {
            DroppedTableValue::try_from_raw_value(&kv.value).map(|table| table.table_id)
        })
        .into_stream()
        .try_collect()
        .await
    }
}

impl TableMetadataManager {
    /// Records a physical table that is about to be dropped for good. Does nothing if its engine
    /// can't delete the files of a region that isn't open.
    ///
    /// The caller MUST hold the table lock, and call this before it changes the metadata.
    pub async fn record_dropped_table(
        &self,
        table_id: TableId,
        table_name: TableName,
        region_routes: Vec<RegionRoute>,
    ) -> Result<()> {
        let table_route = PhysicalTableRouteValue::new(region_routes);
        let datanode_tables = self
            .datanode_table_manager
            .regions(table_id, &table_route)
            .await?;
        // Every entry has the WAL options of all regions.
        let Some(datanode_table) = datanode_tables.into_iter().next() else {
            return Ok(());
        };
        let region_info = datanode_table.region_info;
        if !matches!(region_info.engine.as_str(), MITO_ENGINE | METRIC_ENGINE) {
            return Ok(());
        }
        self.dropped_table_manager
            .put(&DroppedTableValue {
                table_id,
                table_name,
                table_route,
                region_info,
                dropped_at: current_time_millis(),
            })
            .await
    }

    /// Returns whether a recorded table still exists, because its drop failed, or can be restored,
    /// because a version that doesn't know the record dropped it again.
    pub(crate) async fn is_dropped_table_kept(&self, table_id: TableId) -> Result<bool> {
        if self.table_info_manager.exists(table_id).await? {
            return Ok(true);
        }
        let restorable = self
            .tombstone_manager
            .get(&dropped_at_key(table_id))
            .await?;
        Ok(restorable.is_some())
    }

    /// Deletes the metadata and the tombstones that a failed drop left. A later table may have the same
    /// name, and may have been dropped too.
    pub(crate) async fn delete_dropped_table_metadata(
        &self,
        table: &DroppedTableValue,
    ) -> Result<()> {
        let mut keys = self.table_metadata_keys(
            table.table_id,
            &table.table_name,
            &TableRouteValue::Physical(table.table_route.clone()),
            &table.region_info.region_wal_options,
        )?;
        let table_name_key = TableNameKey::from(&table.table_name).to_bytes();
        keys.retain(|key| *key != table_name_key);
        let tombstones = keys
            .iter()
            .map(|key| self.tombstone_manager.to_tombstone(key))
            .collect::<Vec<_>>();
        keys.extend(tombstones);
        self.kv_backend
            .batch_delete(BatchDeleteRequest::new().with_keys(keys))
            .await?;

        let name_tombstone = self.tombstone_manager.to_tombstone(&table_name_key);
        let is_own = Compare::with_value(
            name_tombstone.clone(),
            CompareOp::Equal,
            TableNameValue::new(table.table_id).try_as_raw_value()?,
        );
        let txn = Txn::new()
            .when(vec![is_own])
            .and_then(vec![TxnOp::Delete(name_tombstone)]);
        self.kv_backend.txn(txn).await?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use common_wal::options::{KafkaWalOptions, WalOptions};
    use store_api::storage::RegionId;

    use super::*;
    use crate::peer::Peer;
    use crate::rpc::router::Region;

    #[test]
    fn test_frozen_dropped_table_record() {
        let value =
            include_bytes!("../../../../../tests/compatibility/meta/dropped_table/value.json");

        assert_eq!(DroppedTableManager::key(1024), b"__dropped_table/1024");
        assert_eq!(
            DroppedTableValue::try_from_raw_value(value).unwrap(),
            DroppedTableValue {
                table_id: 1024,
                table_name: TableName::new("greptime", "public", "foo"),
                table_route: PhysicalTableRouteValue::new(vec![RegionRoute {
                    region: Region::new_test(RegionId::new(1024, 1)),
                    leader_peer: Some(Peer::new(7, "127.0.0.1:4001")),
                    ..Default::default()
                }]),
                region_info: RegionInfo {
                    engine: MITO_ENGINE.to_string(),
                    region_storage_path: "greptime/public".to_string(),
                    region_options: HashMap::from([("ttl".to_string(), "7days".to_string())]),
                    region_wal_options: HashMap::from([(
                        1,
                        WalOptions::Kafka(KafkaWalOptions::new("topic".to_string())),
                    )]),
                },
                dropped_at: 1767139200000,
            }
        );
    }
}
