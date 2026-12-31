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

use std::fmt::Display;

use common_catalog::consts::{METRIC_ENGINE, MITO_ENGINE};
use common_telemetry::warn;
use common_time::util::current_time_millis;
use futures::{TryStreamExt, future};
use serde::{Deserialize, Serialize};
use snafu::{OptionExt, ensure};
use table::metadata::{TableId, TableInfo};
use table::table_name::TableName;

use crate::error::{self, Result};
use crate::key::datanode_table::RegionInfo;
use crate::key::table_info::TableInfoKey;
use crate::key::table_name::{TableNameKey, TableNameValue};
use crate::key::table_route::{PhysicalTableRouteValue, TableRouteValue};
use crate::key::{
    DROPPED_TABLE_KEY_PREFIX, MetadataKey, MetadataValue, TableMetadataManager, dropped_at_key,
    tombstone_marker_keys,
};
use crate::kv_backend::KvBackendRef;
use crate::kv_backend::txn::{Compare, CompareOp, Txn, TxnOp};
use crate::range_stream::{DEFAULT_PAGE_SIZE, PaginationStream};
use crate::rpc::router::RegionRoute;
use crate::rpc::store::{BatchDeleteRequest, PutRequest, RangeRequest};
use crate::wal_provider::RegionWalOptions;

/// The key of a [`DroppedTableValue`].
///
/// The layout: `__dropped_table/{table_id}`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DroppedTableKey {
    table_id: TableId,
}

impl DroppedTableKey {
    pub fn new(table_id: TableId) -> Self {
        Self { table_id }
    }
}

impl Display for DroppedTableKey {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}/{}", DROPPED_TABLE_KEY_PREFIX, self.table_id)
    }
}

impl MetadataKey<'_, DroppedTableKey> for DroppedTableKey {
    fn to_bytes(&self) -> Vec<u8> {
        self.to_string().into_bytes()
    }

    fn from_bytes(bytes: &[u8]) -> Result<DroppedTableKey> {
        let key = String::from_utf8_lossy(bytes);
        key.strip_prefix(DROPPED_TABLE_KEY_PREFIX)
            .and_then(|key| key.strip_prefix('/')?.parse().ok())
            .map(DroppedTableKey::new)
            // Other spellings of an id, such as `01024`, parse too.
            .filter(|parsed| parsed.to_bytes() == bytes)
            .with_context(|| error::InvalidMetadataSnafu {
                err_msg: format!("Invalid DroppedTableKey '{key}'"),
            })
    }
}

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
pub struct DroppedTableManager {
    kv_backend: KvBackendRef,
}

impl DroppedTableManager {
    pub fn new(kv_backend: KvBackendRef) -> Self {
        Self { kv_backend }
    }

    pub async fn put(&self, value: &DroppedTableValue) -> Result<()> {
        let request = PutRequest::new()
            .with_key(DroppedTableKey::new(value.table_id).to_bytes())
            .with_value(value.try_as_raw_value()?);
        self.kv_backend.put(request).await?;
        Ok(())
    }

    /// Fails if the record is broken, or doesn't tell where to find every region of the table.
    pub async fn get(&self, table_id: TableId) -> Result<Option<DroppedTableValue>> {
        let key = DroppedTableKey::new(table_id).to_bytes();
        let Some(kv) = self.kv_backend.get(&key).await? else {
            return Ok(None);
        };
        let value = DroppedTableValue::try_from_raw_value(&kv.value)?;
        let is_valid =
            value.table_id == table_id
                && value.table_route.region_routes.iter().all(|route| {
                    route.region.id.table_id() == table_id && route.leader_peer.is_some()
                });
        ensure!(
            is_valid,
            error::InvalidMetadataSnafu {
                err_msg: format!("bad record of dropped table {table_id}: {value:?}"),
            }
        );
        Ok(Some(value))
    }

    pub async fn delete(&self, table_id: TableId) -> Result<()> {
        let key = DroppedTableKey::new(table_id).to_bytes();
        self.kv_backend.delete(&key, false).await?;
        Ok(())
    }

    /// Returns the ids of all recorded tables. Doesn't read the records, so that a broken one fails
    /// only the cleanup of its own table. Skips keys that no table has.
    pub async fn table_ids(&self) -> Result<Vec<TableId>> {
        let request = RangeRequest::new()
            .with_prefix(format!("{DROPPED_TABLE_KEY_PREFIX}/"))
            .with_keys_only();
        PaginationStream::new(self.kv_backend.clone(), request, DEFAULT_PAGE_SIZE, |kv| {
            let table_id = DroppedTableKey::from_bytes(&kv.key)
                .inspect_err(|err| warn!(err; "Skipped a key that no dropped table has"))
                .ok()
                .map(|key| key.table_id);
            Ok(table_id)
        })
        .into_stream()
        .try_filter_map(future::ok)
        .try_collect()
        .await
    }

    /// Records a physical table that is about to be dropped for good. Does nothing if its engine
    /// can't delete the files of a region that isn't open. Fails if a region has no leader, because
    /// nothing could delete its files then.
    ///
    /// The caller MUST hold the write lock of the table or of its schema, and call this before it
    /// changes the metadata.
    pub async fn record(
        &self,
        table_info: &TableInfo,
        region_routes: &[RegionRoute],
        region_wal_options: &RegionWalOptions,
    ) -> Result<()> {
        if !matches!(table_info.meta.engine.as_str(), MITO_ENGINE | METRIC_ENGINE) {
            return Ok(());
        }
        let table_id = table_info.ident.table_id;
        ensure!(
            region_routes
                .iter()
                .all(|route| route.leader_peer.is_some()),
            error::NoLeaderSnafu { table_id }
        );
        self.put(&DroppedTableValue {
            table_id,
            table_name: table_info.table_ref().into(),
            table_route: PhysicalTableRouteValue::new(region_routes.to_vec()),
            region_info: RegionInfo::new(table_info, region_wal_options.clone()),
            dropped_at: current_time_millis(),
        })
        .await
    }
}

impl TableMetadataManager {
    /// Returns whether a recorded table still exists, because its drop failed, or can be restored,
    /// because a version that doesn't know the record dropped it again.
    pub(crate) async fn is_dropped_table_kept(&self, table_id: TableId) -> Result<bool> {
        // A drop or its rollback that failed halfway may have moved only some of these.
        let table_info = self.table_info_manager.get(table_id).await?;
        let table_route = self
            .table_route_manager
            .table_route_storage()
            .get(table_id)
            .await?;
        if let (Some(table_info), Some(_)) = (table_info, table_route) {
            let table_name = table_info.table_name();
            let owner = self
                .table_name_manager
                .get(TableNameKey::from(&table_name))
                .await?;
            if owner.is_some_and(|owner| owner.table_id() == table_id) {
                return Ok(true);
            }
        }
        // A restore that failed halfway may have left the marker without the table info.
        let restorable_keys = [
            dropped_at_key(table_id),
            TableInfoKey::new(table_id).to_bytes(),
        ];
        let tombstones = self.tombstone_manager.batch_get(&restorable_keys).await?;
        Ok(tombstones.len() == restorable_keys.len())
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
            .chain(&tombstone_marker_keys(table.table_id))
            .map(|key| self.tombstone_manager.to_tombstone(key))
            .collect::<Vec<_>>();
        keys.extend(tombstones);
        self.kv_backend
            .batch_delete(BatchDeleteRequest::new().with_keys(keys))
            .await?;

        let own_name = TableNameValue::new(table.table_id).try_as_raw_value()?;
        let name_tombstone = self.tombstone_manager.to_tombstone(&table_name_key);
        for key in [table_name_key, name_tombstone] {
            let is_own = Compare::with_value(key.clone(), CompareOp::Equal, own_name.clone());
            let txn = Txn::new()
                .when(vec![is_own])
                .and_then(vec![TxnOp::Delete(key)]);
            self.kv_backend.txn(txn).await?;
        }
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

        assert_eq!(
            DroppedTableKey::new(1024).to_bytes(),
            b"__dropped_table/1024"
        );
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
