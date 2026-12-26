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

pub mod flow_info;
pub(crate) mod flow_name;
pub mod flow_route;
pub mod flow_state;
mod flownode_addr_helper;
pub(crate) mod flownode_flow;
pub(crate) mod table_flow;
use std::collections::{BTreeMap, HashSet};
use std::ops::Deref;
use std::sync::Arc;

use common_telemetry::info;
use flow_route::{FlowRouteKey, FlowRouteManager, FlowRouteValue};
use snafu::{OptionExt, ensure};
use table_flow::TableFlowValue;

use self::flow_info::{FlowInfoKey, FlowInfoValue};
use self::flow_name::FlowNameKey;
use self::flownode_flow::FlownodeFlowKey;
use self::table_flow::TableFlowKey;
use crate::ensure_values;
use crate::error::{self, Result};
use crate::key::flow::flow_info::FlowInfoManager;
use crate::key::flow::flow_name::FlowNameManager;
use crate::key::flow::flow_state::FlowStateManager;
use crate::key::flow::flownode_flow::FlownodeFlowManager;
pub use crate::key::flow::table_flow::{TableFlowManager, TableFlowManagerRef};
use crate::key::txn_helper::TxnOpGetResponseSet;
use crate::key::{DeserializedValueWithBytes, FlowId, FlowPartitionId, MetadataKey};
use crate::kv_backend::KvBackendRef;
use crate::kv_backend::txn::{Txn, TxnOp};
use crate::rpc::store::BatchDeleteRequest;

pub const FLOW_KEY_PREFIX: &str = "__flow";

/// Returns a flow metadata key under the `__flow` scope.
pub fn scoped_flow_key(inner_key: &str) -> String {
    format!("{FLOW_KEY_PREFIX}/{inner_key}")
}

/// Returns a flow metadata key prefix under the `__flow` scope.
pub fn scoped_flow_key_prefix(inner_prefix: &str) -> String {
    scoped_flow_key(inner_prefix)
}

/// Returns the full prefix of flow info keys.
pub fn flow_info_key_prefix() -> String {
    scoped_flow_key_prefix(flow_info::FLOW_INFO_KEY_PREFIX)
}

/// Returns the full prefix of flow name keys.
pub fn flow_name_key_prefix() -> String {
    scoped_flow_key_prefix(flow_name::FLOW_NAME_KEY_PREFIX)
}

/// Returns the full prefix of flow route keys.
pub fn flow_route_key_prefix() -> String {
    scoped_flow_key_prefix(flow_route::FLOW_ROUTE_KEY_PREFIX)
}

/// Returns the full prefix of table flow keys.
pub fn table_flow_key_prefix() -> String {
    scoped_flow_key_prefix(table_flow::TABLE_FLOW_KEY_PREFIX)
}

/// Returns the full prefix of flownode flow keys.
pub fn flownode_flow_key_prefix() -> String {
    scoped_flow_key_prefix(flownode_flow::FLOWNODE_FLOW_KEY_PREFIX)
}

/// Returns the full key of flow state.
pub fn flow_state_full_key() -> String {
    scoped_flow_key(flow_state::FLOW_STATE_KEY)
}

/// The key of `__flow/` scope.
#[derive(Debug, Clone, PartialEq)]
pub struct FlowScoped<T> {
    inner: T,
}

impl<T> Deref for FlowScoped<T> {
    type Target = T;

    fn deref(&self) -> &Self::Target {
        &self.inner
    }
}

impl<T> FlowScoped<T> {
    const PREFIX: &'static str = "__flow/";

    /// Returns a new [FlowScoped] key.
    pub fn new(inner: T) -> FlowScoped<T> {
        Self { inner }
    }
}

impl<'a, T: MetadataKey<'a, T>> MetadataKey<'a, FlowScoped<T>> for FlowScoped<T> {
    fn to_bytes(&self) -> Vec<u8> {
        let prefix = FlowScoped::<T>::PREFIX.as_bytes();
        let inner = self.inner.to_bytes();
        let mut bytes = Vec::with_capacity(prefix.len() + inner.len());
        bytes.extend(prefix);
        bytes.extend(inner);
        bytes
    }

    fn from_bytes(bytes: &'a [u8]) -> Result<FlowScoped<T>> {
        let prefix = FlowScoped::<T>::PREFIX.as_bytes();
        ensure!(
            bytes.starts_with(prefix),
            error::MismatchPrefixSnafu {
                prefix: String::from_utf8_lossy(prefix),
                key: String::from_utf8_lossy(bytes),
            }
        );
        let inner = T::from_bytes(&bytes[prefix.len()..])?;
        Ok(FlowScoped { inner })
    }
}

/// Builds txn ops that replace the `old_keys` with the `new_kvs`.
///
/// Only deletes the old keys absent from `new_kvs`: etcd rejects a txn that
/// writes the same key more than once ("duplicate key given in txn request").
fn build_replace_ops(
    old_keys: impl IntoIterator<Item = Vec<u8>>,
    new_kvs: Vec<(Vec<u8>, Vec<u8>)>,
) -> Vec<TxnOp> {
    let new_keys = new_kvs
        .iter()
        .map(|(key, _)| key.as_slice())
        .collect::<HashSet<_>>();
    let mut ops = old_keys
        .into_iter()
        .filter(|key| !new_keys.contains(key.as_slice()))
        .map(TxnOp::Delete)
        .collect::<Vec<_>>();
    ops.extend(
        new_kvs
            .into_iter()
            .map(|(key, value)| TxnOp::Put(key, value)),
    );
    ops
}

pub type FlowMetadataManagerRef = Arc<FlowMetadataManager>;

/// The manager of metadata, provides ability to:
/// - Create metadata of the flow.
/// - Retrieve metadata of the flow.
/// - Delete metadata of the flow.
pub struct FlowMetadataManager {
    flow_info_manager: FlowInfoManager,
    flow_route_manager: FlowRouteManager,
    flownode_flow_manager: FlownodeFlowManager,
    table_flow_manager: TableFlowManager,
    flow_name_manager: FlowNameManager,
    /// only metasrv have access to itself's memory backend, so for other case it should be None
    flow_state_manager: Option<FlowStateManager>,
    kv_backend: KvBackendRef,
}

impl FlowMetadataManager {
    /// Returns a new [`FlowMetadataManager`].
    pub fn new(kv_backend: KvBackendRef) -> Self {
        Self {
            flow_info_manager: FlowInfoManager::new(kv_backend.clone()),
            flow_route_manager: FlowRouteManager::new(kv_backend.clone()),
            flow_name_manager: FlowNameManager::new(kv_backend.clone()),
            flownode_flow_manager: FlownodeFlowManager::new(kv_backend.clone()),
            table_flow_manager: TableFlowManager::new(kv_backend.clone()),
            flow_state_manager: None,
            kv_backend,
        }
    }

    /// Returns the [`FlowNameManager`].
    pub fn flow_name_manager(&self) -> &FlowNameManager {
        &self.flow_name_manager
    }

    pub fn flow_state_manager(&self) -> Option<&FlowStateManager> {
        self.flow_state_manager.as_ref()
    }

    /// Returns the [`FlowInfoManager`].
    pub fn flow_info_manager(&self) -> &FlowInfoManager {
        &self.flow_info_manager
    }

    /// Returns the [`FlowRouteManager`].
    pub fn flow_route_manager(&self) -> &FlowRouteManager {
        &self.flow_route_manager
    }

    /// Returns the [`FlownodeFlowManager`].
    pub fn flownode_flow_manager(&self) -> &FlownodeFlowManager {
        &self.flownode_flow_manager
    }

    /// Returns the [`TableFlowManager`].
    pub fn table_flow_manager(&self) -> &TableFlowManager {
        &self.table_flow_manager
    }

    /// Returns a best-effort mapping from flow partition to flownode address.
    pub async fn flownode_addrs(
        &self,
        flow_id: FlowId,
    ) -> Result<BTreeMap<FlowPartitionId, String>> {
        let routes = self.flow_route_manager.routes(flow_id).await?;

        Ok(routes
            .into_iter()
            .filter_map(|(key, route)| {
                let addr = route.peer.addr;
                (!addr.is_empty()).then_some((key.partition_id(), addr))
            })
            .collect())
    }

    /// Creates metadata for flow and returns an error if different metadata exists.
    pub async fn create_flow_metadata(
        &self,
        flow_id: FlowId,
        flow_info: FlowInfoValue,
        flow_routes: Vec<(FlowPartitionId, FlowRouteValue)>,
    ) -> Result<()> {
        let (create_flow_flow_name_txn, on_create_flow_flow_name_failure) = self
            .flow_name_manager
            .build_create_txn(&flow_info.catalog_name, &flow_info.flow_name, flow_id)?;

        let (create_flow_txn, on_create_flow_failure) = self
            .flow_info_manager
            .build_create_txn(flow_id, &flow_info)?;

        let create_flow_routes_txn = self
            .flow_route_manager
            .build_create_txn(flow_id, flow_routes.clone())?;

        let create_flownode_flow_txn = self
            .flownode_flow_manager
            .build_create_txn(flow_id, flow_info.flownode_ids().clone());

        let create_table_flow_txn = self.table_flow_manager.build_create_txn(
            flow_id,
            flow_routes
                .into_iter()
                .map(|(partition_id, route)| (partition_id, TableFlowValue { peer: route.peer }))
                .collect(),
            flow_info.source_table_ids(),
        )?;

        let txn = Txn::merge_all(vec![
            create_flow_flow_name_txn,
            create_flow_txn,
            create_flow_routes_txn,
            create_flownode_flow_txn,
            create_table_flow_txn,
        ]);
        info!(
            "Creating flow {}.{}({}), with {} txn operations",
            flow_info.catalog_name,
            flow_info.flow_name,
            flow_id,
            txn.max_operations()
        );

        let mut resp = self.kv_backend.txn(txn).await?;
        if !resp.succeeded {
            let mut set = TxnOpGetResponseSet::from(&mut resp.responses);
            let remote_flow_flow_name =
                on_create_flow_flow_name_failure(&mut set)?.with_context(|| {
                    error::UnexpectedSnafu {
                        err_msg: format!(
                    "Reads the empty flow name in comparing operation of the creating flow, flow_id: {flow_id}"
                ),
                    }
                })?;

            if remote_flow_flow_name.flow_id() != flow_id {
                info!(
                    "Trying to create flow {}.{}({}), but flow({}) already exists",
                    flow_info.catalog_name,
                    flow_info.flow_name,
                    flow_id,
                    remote_flow_flow_name.flow_id()
                );

                return error::FlowAlreadyExistsSnafu {
                    flow_name: format!("{}.{}", flow_info.catalog_name, flow_info.flow_name),
                }
                .fail();
            }

            let remote_flow =
                on_create_flow_failure(&mut set)?.with_context(|| error::UnexpectedSnafu {
                    err_msg: format!(
                        "Reads the empty flow in comparing operation of creating flow, flow_id: {flow_id}"
                    ),
                })?;
            let op_name = "creating flow";
            let expected = with_timestamps_of(flow_info, &remote_flow);
            ensure_values!(*remote_flow, expected, op_name);
        }

        Ok(())
    }

    /// Update metadata for flow and returns an error if old metadata IS NOT exists.
    pub async fn update_flow_metadata(
        &self,
        flow_id: FlowId,
        current_flow_info: &DeserializedValueWithBytes<FlowInfoValue>,
        new_flow_info: &FlowInfoValue,
        flow_routes: Vec<(FlowPartitionId, FlowRouteValue)>,
    ) -> Result<()> {
        let (update_flow_flow_name_txn, on_create_flow_flow_name_failure) =
            self.flow_name_manager.build_update_txn(
                &new_flow_info.catalog_name,
                &new_flow_info.flow_name,
                flow_id,
            )?;

        let (update_flow_txn, on_create_flow_failure) =
            self.flow_info_manager
                .build_update_txn(flow_id, current_flow_info, new_flow_info)?;

        let update_flow_routes_txn = self.flow_route_manager.build_update_txn(
            flow_id,
            current_flow_info,
            flow_routes.clone(),
        )?;

        let update_flownode_flow_txn = self.flownode_flow_manager.build_update_txn(
            flow_id,
            current_flow_info,
            new_flow_info.flownode_ids().clone(),
        );

        let update_table_flow_txn = self.table_flow_manager.build_update_txn(
            flow_id,
            current_flow_info,
            flow_routes
                .into_iter()
                .map(|(partition_id, route)| (partition_id, TableFlowValue { peer: route.peer }))
                .collect(),
            new_flow_info.source_table_ids(),
        )?;

        let txn = Txn::merge_all(vec![
            update_flow_flow_name_txn,
            update_flow_txn,
            update_flow_routes_txn,
            update_flownode_flow_txn,
            update_table_flow_txn,
        ]);
        info!(
            "Creating flow {}.{}({}), with {} txn operations",
            new_flow_info.catalog_name,
            new_flow_info.flow_name,
            flow_id,
            txn.max_operations()
        );

        let mut resp = self.kv_backend.txn(txn).await?;
        if !resp.succeeded {
            let mut set = TxnOpGetResponseSet::from(&mut resp.responses);
            let remote_flow_flow_name =
                on_create_flow_flow_name_failure(&mut set)?.with_context(|| {
                    error::UnexpectedSnafu {
                        err_msg: format!(
                        "Reads the empty flow name in comparing operation of the updating flow, flow_id: {flow_id}"
                    ),
                    }
                })?;

            if remote_flow_flow_name.flow_id() != flow_id {
                info!(
                    "Trying to updating flow {}.{}({}), but flow({}) already exists with a different flow id",
                    new_flow_info.catalog_name,
                    new_flow_info.flow_name,
                    flow_id,
                    remote_flow_flow_name.flow_id()
                );

                return error::UnexpectedSnafu {
                    err_msg: format!(
                        "Reads different flow id when updating flow({2}.{3}), prev flow id = {0}, updating with flow id = {1}",
                        remote_flow_flow_name.flow_id(),
                        flow_id,
                        new_flow_info.catalog_name,
                        new_flow_info.flow_name,
                    ),
                }.fail();
            }

            let remote_flow =
                on_create_flow_failure(&mut set)?.with_context(|| error::UnexpectedSnafu {
                    err_msg: format!(
                        "Reads the empty flow in comparing operation of the updating flow, flow_id: {flow_id}"
                    ),
                })?;
            let op_name = "updating flow";
            // `CREATE OR REPLACE FLOW` keeps the previous `created_time`.
            let mut expected = new_flow_info.clone();
            expected.updated_time = remote_flow.updated_time;
            ensure_values!(*remote_flow, expected, op_name);
        }

        Ok(())
    }

    fn flow_metadata_keys(&self, flow_id: FlowId, flow_value: &FlowInfoValue) -> Vec<Vec<u8>> {
        let source_table_ids = flow_value.source_table_ids();
        let mut keys =
            Vec::with_capacity(2 + flow_value.flownode_ids.len() * (source_table_ids.len() + 2));
        // Builds flow name key
        let flow_name = FlowNameKey::new(&flow_value.catalog_name, &flow_value.flow_name);
        keys.push(flow_name.to_bytes());

        // Builds flow value key
        let flow_info_key = FlowInfoKey::new(flow_id);
        keys.push(flow_info_key.to_bytes());

        // Builds flownode flow keys & table flow keys
        flow_value
            .flownode_ids
            .iter()
            .for_each(|(&partition_id, &flownode_id)| {
                keys.push(FlownodeFlowKey::new(flownode_id, flow_id, partition_id).to_bytes());
                keys.push(FlowRouteKey::new(flow_id, partition_id).to_bytes());
                source_table_ids.iter().for_each(|&table_id| {
                    keys.push(
                        TableFlowKey::new(table_id, flownode_id, flow_id, partition_id).to_bytes(),
                    );
                })
            });
        keys
    }

    /// Deletes metadata for table **permanently**.
    pub async fn destroy_flow_metadata(
        &self,
        flow_id: FlowId,
        flow_value: &FlowInfoValue,
    ) -> Result<()> {
        let keys = self.flow_metadata_keys(flow_id, flow_value);
        let _ = self
            .kv_backend
            .batch_delete(BatchDeleteRequest::new().with_keys(keys))
            .await?;
        Ok(())
    }
}

impl std::fmt::Debug for FlowMetadataManager {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("FlowMetadataManager").finish()
    }
}

/// The procedure stamps a flow info when it builds it, so replaying a committed
/// metadata step produces new timestamps; they do not tell two writes apart.
fn with_timestamps_of(mut expected: FlowInfoValue, remote: &FlowInfoValue) -> FlowInfoValue {
    expected.created_time = remote.created_time;
    expected.updated_time = remote.updated_time;
    expected
}

#[cfg(test)]
mod tests {
    use std::assert_matches;
    use std::collections::BTreeMap;
    use std::sync::Arc;

    use futures::TryStreamExt;
    use table::metadata::TableId;
    use table::table_name::TableName;
    use uuid::Uuid;

    use super::*;
    use crate::FlownodeId;
    use crate::key::flow::flow_info::FlowStatus;
    use crate::key::flow::table_flow::TableFlowKey;
    use crate::key::node_address::{NodeAddressKey, NodeAddressValue};
    use crate::key::{FlowPartitionId, MetadataValue};
    use crate::kv_backend::chroot::ChrootKvBackend;
    use crate::kv_backend::etcd::EtcdStore;
    use crate::kv_backend::memory::MemoryKvBackend;
    use crate::kv_backend::{KvBackend, KvBackendRef};
    use crate::peer::Peer;
    use crate::rpc::store::PutRequest;

    #[derive(Debug)]
    struct MockKey {
        inner: Vec<u8>,
    }

    impl<'a> MetadataKey<'a, MockKey> for MockKey {
        fn to_bytes(&self) -> Vec<u8> {
            self.inner.clone()
        }

        fn from_bytes(bytes: &'a [u8]) -> Result<MockKey> {
            Ok(MockKey {
                inner: bytes.to_vec(),
            })
        }
    }

    #[test]
    fn test_flow_scoped_to_bytes() {
        let key = FlowScoped::new(MockKey {
            inner: b"hi".to_vec(),
        });
        assert_eq!(b"__flow/hi".to_vec(), key.to_bytes());
    }

    #[test]
    fn test_flow_scoped_from_bytes() {
        let bytes = b"__flow/hi";
        let key = FlowScoped::<MockKey>::from_bytes(bytes).unwrap();
        assert_eq!(key.inner.inner, b"hi".to_vec());
    }

    #[test]
    fn test_flow_scoped_from_bytes_mismatch() {
        let bytes = b"__table/hi";
        let err = FlowScoped::<MockKey>::from_bytes(bytes).unwrap_err();
        assert_matches!(err, error::Error::MismatchPrefix { .. });
    }

    fn test_flow_info_value(
        flow_name: &str,
        flownode_ids: BTreeMap<FlowPartitionId, FlownodeId>,
        source_table_ids: Vec<TableId>,
    ) -> FlowInfoValue {
        let catalog_name = "greptime";
        let sink_table_name = TableName {
            catalog_name: catalog_name.to_string(),
            schema_name: "my_schema".to_string(),
            table_name: "sink_table".to_string(),
        };
        FlowInfoValue {
            catalog_name: catalog_name.to_string(),
            query_context: None,
            flow_name: flow_name.to_string(),
            source_table_ids,
            all_source_table_names: vec![],
            unresolved_source_table_names: vec![],
            sink_table_name,
            flownode_ids,
            raw_sql: "raw".to_string(),
            expire_after: Some(300),
            eval_interval_secs: None,
            comment: "hi".to_string(),
            options: Default::default(),
            status: FlowStatus::Active,
            created_time: chrono::Utc::now(),
            updated_time: chrono::Utc::now(),
            eval_schedule: None,
            allow_sink_create: true,
        }
    }

    #[tokio::test]
    async fn test_flow_info_cache_batches_backend_reads() {
        use crate::cache::new_flow_info_cache;
        use crate::cache::test_util::assert_batch_cache_reads;

        assert_batch_cache_reads(new_flow_info_cache, |id| {
            let info = test_flow_info_value(&format!("flow_{id}"), Default::default(), vec![]);
            (
                FlowInfoKey::new(id).to_bytes(),
                info.try_as_raw_value().unwrap(),
            )
        })
        .await;
    }

    #[tokio::test]
    async fn test_flow_info_manager_batch_get() {
        let manager = FlowMetadataManager::new(Arc::new(MemoryKvBackend::default()));
        let first = test_flow_info_value("first", Default::default(), vec![]);
        let second = test_flow_info_value("second", Default::default(), vec![]);
        for (id, info) in [(10, &first), (11, &second)] {
            manager
                .create_flow_metadata(id, info.clone(), vec![])
                .await
                .unwrap();
        }
        let infos = manager
            .flow_info_manager()
            .batch_get(&[11, 12, 10, 11])
            .await
            .unwrap();
        assert_eq!(infos, [(10, first), (11, second)].into());
    }

    #[tokio::test]
    async fn test_batch_flow_info_invalidation() {
        use crate::cache::new_flow_info_cache;
        use crate::instruction::CacheIdent;
        let backend = Arc::new(MemoryKvBackend::default());
        let manager = FlowMetadataManager::new(backend.clone());
        let cache = new_flow_info_cache("flows".into(), moka::future::Cache::new(8), backend);
        let info = test_flow_info_value("flow", Default::default(), vec![]);
        assert!(cache.get(10).await.unwrap().is_none());
        manager
            .create_flow_metadata(10, info.clone(), vec![])
            .await
            .unwrap();
        let values = cache.get_many(&[10, 11, 10]).await.unwrap();
        assert_eq!(
            values,
            vec![
                Some(Arc::new(info.clone())),
                None,
                Some(Arc::new(info.clone()))
            ]
        );
        let previous = manager
            .flow_info_manager()
            .get_raw(10)
            .await
            .unwrap()
            .unwrap();
        let mut updated = info;
        updated.comment = "updated".into();
        manager
            .update_flow_metadata(10, &previous, &updated, vec![])
            .await
            .unwrap();
        cache.invalidate(&[CacheIdent::FlowId(10)]).await.unwrap();
        assert_eq!(
            cache.get_many(&[10]).await.unwrap()[0].as_deref(),
            Some(&updated)
        );
        manager.destroy_flow_metadata(10, &updated).await.unwrap();
        cache.invalidate(&[CacheIdent::FlowId(10)]).await.unwrap();
        assert_eq!(cache.get_many(&[10]).await.unwrap(), vec![None]);
    }

    #[tokio::test]
    async fn test_create_flow_metadata() {
        let mem_kv = Arc::new(MemoryKvBackend::default());
        let flow_metadata_manager = FlowMetadataManager::new(mem_kv.clone());
        let flow_id = 10;
        let flow_value = test_flow_info_value(
            "flow",
            [(0, 1u64), (1, 2u64)].into(),
            vec![1024, 1025, 1026],
        );
        let flow_routes = vec![
            (
                1u32,
                FlowRouteValue {
                    peer: Peer::empty(1),
                },
            ),
            (
                2,
                FlowRouteValue {
                    peer: Peer::empty(2),
                },
            ),
        ];
        flow_metadata_manager
            .create_flow_metadata(flow_id, flow_value.clone(), flow_routes.clone())
            .await
            .unwrap();
        // Creates again.
        flow_metadata_manager
            .create_flow_metadata(flow_id, flow_value.clone(), flow_routes.clone())
            .await
            .unwrap();
        let got = flow_metadata_manager
            .flow_info_manager()
            .get(flow_id)
            .await
            .unwrap()
            .unwrap();
        let routes = flow_metadata_manager
            .flow_route_manager()
            .routes(flow_id)
            .await
            .unwrap();
        assert_eq!(
            routes,
            vec![
                (
                    FlowRouteKey::new(flow_id, 1),
                    FlowRouteValue {
                        peer: Peer::empty(1),
                    },
                ),
                (
                    FlowRouteKey::new(flow_id, 2),
                    FlowRouteValue {
                        peer: Peer::empty(2),
                    },
                ),
            ]
        );
        assert_eq!(got, flow_value);
        let flows = flow_metadata_manager
            .flownode_flow_manager()
            .flows(1)
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        assert_eq!(flows, vec![(flow_id, 0)]);
        for table_id in [1024, 1025, 1026] {
            let nodes = flow_metadata_manager
                .table_flow_manager()
                .flows(table_id)
                .await
                .unwrap();
            assert_eq!(
                nodes,
                vec![
                    (
                        TableFlowKey::new(table_id, 1, flow_id, 1),
                        TableFlowValue {
                            peer: Peer::empty(1)
                        }
                    ),
                    (
                        TableFlowKey::new(table_id, 2, flow_id, 2),
                        TableFlowValue {
                            peer: Peer::empty(2)
                        }
                    )
                ]
            );
        }
    }

    #[tokio::test]
    async fn test_flownode_addrs_remaps_to_latest_address() {
        let mem_kv = Arc::new(MemoryKvBackend::default());
        let flow_metadata_manager = FlowMetadataManager::new(mem_kv.clone());
        let flow_id = 10;
        let flow_value = test_flow_info_value("flow", [(0, 1u64)].into(), vec![1024]);
        let flow_routes = vec![(
            0u32,
            FlowRouteValue {
                peer: Peer::new(1, "old-addr"),
            },
        )];

        flow_metadata_manager
            .create_flow_metadata(flow_id, flow_value, flow_routes)
            .await
            .unwrap();

        mem_kv
            .put(PutRequest {
                key: NodeAddressKey::with_flownode(1).to_bytes(),
                value: NodeAddressValue::new(Peer::new(1, "new-addr"))
                    .try_as_raw_value()
                    .unwrap(),
                ..Default::default()
            })
            .await
            .unwrap();

        let addrs = flow_metadata_manager.flownode_addrs(flow_id).await.unwrap();
        assert_eq!(addrs, BTreeMap::from([(0, "new-addr".to_string())]));
    }

    #[tokio::test]
    async fn test_flownode_addrs_falls_back_to_route_address() {
        let mem_kv = Arc::new(MemoryKvBackend::default());
        let flow_metadata_manager = FlowMetadataManager::new(mem_kv);
        let flow_id = 10;
        let flow_value = test_flow_info_value("flow", [(0, 1u64)].into(), vec![1024]);
        let flow_routes = vec![(
            0u32,
            FlowRouteValue {
                peer: Peer::new(1, "route-addr"),
            },
        )];

        flow_metadata_manager
            .create_flow_metadata(flow_id, flow_value, flow_routes)
            .await
            .unwrap();

        let addrs = flow_metadata_manager.flownode_addrs(flow_id).await.unwrap();
        assert_eq!(addrs, BTreeMap::from([(0, "route-addr".to_string())]));
    }

    #[tokio::test]
    async fn test_flownode_addrs_skips_empty_addresses() {
        let mem_kv = Arc::new(MemoryKvBackend::default());
        let flow_metadata_manager = FlowMetadataManager::new(mem_kv);
        let flow_id = 10;
        let flow_value = test_flow_info_value("flow", [(0, 1u64)].into(), vec![1024]);
        let flow_routes = vec![(
            0u32,
            FlowRouteValue {
                peer: Peer::empty(1),
            },
        )];

        flow_metadata_manager
            .create_flow_metadata(flow_id, flow_value, flow_routes)
            .await
            .unwrap();

        let addrs = flow_metadata_manager.flownode_addrs(flow_id).await.unwrap();
        assert!(addrs.is_empty());
    }

    #[tokio::test]
    async fn test_create_flow_metadata_flow_exists_err() {
        let mem_kv = Arc::new(MemoryKvBackend::default());
        let flow_metadata_manager = FlowMetadataManager::new(mem_kv);
        let flow_id = 10;
        let flow_value = test_flow_info_value("flow", [(0, 1u64)].into(), vec![1024, 1025, 1026]);
        let flow_routes = vec![
            (
                1u32,
                FlowRouteValue {
                    peer: Peer::empty(1),
                },
            ),
            (
                2,
                FlowRouteValue {
                    peer: Peer::empty(2),
                },
            ),
        ];
        flow_metadata_manager
            .create_flow_metadata(flow_id, flow_value.clone(), flow_routes.clone())
            .await
            .unwrap();
        // Creates again
        let err = flow_metadata_manager
            .create_flow_metadata(flow_id + 1, flow_value, flow_routes.clone())
            .await
            .unwrap_err();
        assert_matches!(err, error::Error::FlowAlreadyExists { .. });
    }

    #[tokio::test]
    async fn test_create_flow_metadata_unexpected_err() {
        let mem_kv = Arc::new(MemoryKvBackend::default());
        let flow_metadata_manager = FlowMetadataManager::new(mem_kv);
        let flow_id = 10;
        let catalog_name = "greptime";
        let flow_value = test_flow_info_value("flow", [(0, 1u64)].into(), vec![1024, 1025, 1026]);
        let flow_routes = vec![
            (
                1u32,
                FlowRouteValue {
                    peer: Peer::empty(1),
                },
            ),
            (
                2,
                FlowRouteValue {
                    peer: Peer::empty(2),
                },
            ),
        ];
        flow_metadata_manager
            .create_flow_metadata(flow_id, flow_value.clone(), flow_routes.clone())
            .await
            .unwrap();
        // Creates again.
        let another_sink_table_name = TableName {
            catalog_name: catalog_name.to_string(),
            schema_name: "my_schema".to_string(),
            table_name: "another_sink_table".to_string(),
        };
        let flow_value = FlowInfoValue {
            catalog_name: "greptime".to_string(),
            query_context: None,
            flow_name: "flow".to_string(),
            source_table_ids: vec![1024, 1025, 1026],
            all_source_table_names: vec![],
            unresolved_source_table_names: vec![],
            sink_table_name: another_sink_table_name,
            flownode_ids: [(0, 1u64)].into(),
            raw_sql: "raw".to_string(),
            expire_after: Some(300),
            eval_interval_secs: None,
            comment: "hi".to_string(),
            options: Default::default(),
            status: FlowStatus::Active,
            created_time: chrono::Utc::now(),
            updated_time: chrono::Utc::now(),
            eval_schedule: None,
            allow_sink_create: true,
        };
        let err = flow_metadata_manager
            .create_flow_metadata(flow_id, flow_value, flow_routes.clone())
            .await
            .unwrap_err();
        assert!(err.to_string().contains("Reads the different value"));
    }

    #[tokio::test]
    async fn test_destroy_flow_metadata() {
        let mem_kv = Arc::new(MemoryKvBackend::default());
        let flow_metadata_manager = FlowMetadataManager::new(mem_kv.clone());
        let flow_id = 10;
        let flow_value = test_flow_info_value("flow", [(0, 1u64)].into(), vec![1024, 1025, 1026]);
        let flow_routes = vec![(
            0u32,
            FlowRouteValue {
                peer: Peer::empty(1),
            },
        )];
        flow_metadata_manager
            .create_flow_metadata(flow_id, flow_value.clone(), flow_routes.clone())
            .await
            .unwrap();

        flow_metadata_manager
            .destroy_flow_metadata(flow_id, &flow_value)
            .await
            .unwrap();
        // Destroys again
        flow_metadata_manager
            .destroy_flow_metadata(flow_id, &flow_value)
            .await
            .unwrap();
        // Ensures all keys are deleted
        assert!(mem_kv.is_empty())
    }

    #[tokio::test]
    async fn test_flow_metadata_replay_with_new_timestamps() {
        let mem_kv = Arc::new(MemoryKvBackend::default());
        let flow_metadata_manager = FlowMetadataManager::new(mem_kv);
        let flow_id = 10;
        let flow_value = test_flow_info_value("flow", [(0, 1u64)].into(), vec![1024]);
        let flow_routes = vec![(
            0u32,
            FlowRouteValue {
                peer: Peer::empty(1),
            },
        )];
        let replayed = |value: &FlowInfoValue| {
            let mut value = value.clone();
            value.created_time += chrono::Duration::seconds(1);
            value.updated_time += chrono::Duration::seconds(1);
            value
        };
        let replayed_update = |value: &FlowInfoValue| {
            let mut value = value.clone();
            value.updated_time += chrono::Duration::seconds(1);
            value
        };

        flow_metadata_manager
            .create_flow_metadata(flow_id, flow_value.clone(), flow_routes.clone())
            .await
            .unwrap();
        flow_metadata_manager
            .create_flow_metadata(flow_id, replayed(&flow_value), flow_routes.clone())
            .await
            .unwrap();

        let current = DeserializedValueWithBytes::from_inner(flow_value.clone());
        let mut new_flow_value = flow_value.clone();
        new_flow_value.raw_sql = "new".to_string();
        flow_metadata_manager
            .update_flow_metadata(flow_id, &current, &new_flow_value, flow_routes.clone())
            .await
            .unwrap();
        flow_metadata_manager
            .update_flow_metadata(
                flow_id,
                &current,
                &replayed_update(&new_flow_value),
                flow_routes.clone(),
            )
            .await
            .unwrap();

        // A replay must not accept a value that differs in anything else.
        let mut other_sql = replayed_update(&new_flow_value);
        other_sql.raw_sql = "other".to_string();
        let other_created_time = replayed(&new_flow_value);
        for other in [other_sql, other_created_time] {
            let err = flow_metadata_manager
                .update_flow_metadata(flow_id, &current, &other, flow_routes.clone())
                .await
                .unwrap_err();
            assert_matches!(err, error::Error::Unexpected { .. });
        }

        let got = flow_metadata_manager
            .flow_info_manager()
            .get(flow_id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(got, new_flow_value);
    }

    #[tokio::test]
    async fn test_update_flow_metadata() {
        let mem_kv = Arc::new(MemoryKvBackend::default());
        let flow_metadata_manager = FlowMetadataManager::new(mem_kv.clone());
        let flow_id = 10;
        let flow_value = test_flow_info_value(
            "flow",
            [(0, 1u64), (1, 2u64)].into(),
            vec![1024, 1025, 1026],
        );
        let flow_routes = vec![
            (
                1u32,
                FlowRouteValue {
                    peer: Peer::empty(1),
                },
            ),
            (
                2,
                FlowRouteValue {
                    peer: Peer::empty(2),
                },
            ),
        ];
        flow_metadata_manager
            .create_flow_metadata(flow_id, flow_value.clone(), flow_routes.clone())
            .await
            .unwrap();

        let new_flow_value = {
            let mut tmp = flow_value.clone();
            tmp.raw_sql = "new".to_string();
            tmp
        };

        // Update flow instead
        flow_metadata_manager
            .update_flow_metadata(
                flow_id,
                &DeserializedValueWithBytes::from_inner(flow_value.clone()),
                &new_flow_value,
                flow_routes.clone(),
            )
            .await
            .unwrap();

        let got = flow_metadata_manager
            .flow_info_manager()
            .get(flow_id)
            .await
            .unwrap()
            .unwrap();
        let routes = flow_metadata_manager
            .flow_route_manager()
            .routes(flow_id)
            .await
            .unwrap();
        assert_eq!(
            routes,
            vec![
                (
                    FlowRouteKey::new(flow_id, 1),
                    FlowRouteValue {
                        peer: Peer::empty(1),
                    },
                ),
                (
                    FlowRouteKey::new(flow_id, 2),
                    FlowRouteValue {
                        peer: Peer::empty(2),
                    },
                ),
            ]
        );
        assert_eq!(got, new_flow_value);
        let flows = flow_metadata_manager
            .flownode_flow_manager()
            .flows(1)
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        assert_eq!(flows, vec![(flow_id, 0)]);
        for table_id in [1024, 1025, 1026] {
            let nodes = flow_metadata_manager
                .table_flow_manager()
                .flows(table_id)
                .await
                .unwrap();
            assert_eq!(
                nodes,
                vec![
                    (
                        TableFlowKey::new(table_id, 1, flow_id, 1),
                        TableFlowValue {
                            peer: Peer::empty(1)
                        }
                    ),
                    (
                        TableFlowKey::new(table_id, 2, flow_id, 2),
                        TableFlowValue {
                            peer: Peer::empty(2)
                        }
                    )
                ]
            );
        }
    }

    #[tokio::test]
    async fn test_update_flow_metadata_diff_flownode() {
        let mem_kv = Arc::new(MemoryKvBackend::default());
        let flow_metadata_manager = FlowMetadataManager::new(mem_kv.clone());
        let flow_id = 10;
        let flow_value = test_flow_info_value(
            "flow",
            [(0u32, 1u64), (1u32, 2u64)].into(),
            vec![1024, 1025, 1026],
        );
        let flow_routes = vec![
            (
                0u32,
                FlowRouteValue {
                    peer: Peer::empty(1),
                },
            ),
            (
                1,
                FlowRouteValue {
                    peer: Peer::empty(2),
                },
            ),
        ];
        flow_metadata_manager
            .create_flow_metadata(flow_id, flow_value.clone(), flow_routes.clone())
            .await
            .unwrap();

        let new_flow_value = {
            let mut tmp = flow_value.clone();
            tmp.raw_sql = "new".to_string();
            // move to different flownodes
            tmp.flownode_ids = [(0, 3u64), (1, 4u64)].into();
            tmp
        };
        let new_flow_routes = vec![
            (
                0u32,
                FlowRouteValue {
                    peer: Peer::empty(3),
                },
            ),
            (
                1,
                FlowRouteValue {
                    peer: Peer::empty(4),
                },
            ),
        ];

        // Update flow instead
        flow_metadata_manager
            .update_flow_metadata(
                flow_id,
                &DeserializedValueWithBytes::from_inner(flow_value.clone()),
                &new_flow_value,
                new_flow_routes.clone(),
            )
            .await
            .unwrap();

        let got = flow_metadata_manager
            .flow_info_manager()
            .get(flow_id)
            .await
            .unwrap()
            .unwrap();
        let routes = flow_metadata_manager
            .flow_route_manager()
            .routes(flow_id)
            .await
            .unwrap();
        assert_eq!(
            routes,
            vec![
                (
                    FlowRouteKey::new(flow_id, 0),
                    FlowRouteValue {
                        peer: Peer::empty(3),
                    },
                ),
                (
                    FlowRouteKey::new(flow_id, 1),
                    FlowRouteValue {
                        peer: Peer::empty(4),
                    },
                ),
            ]
        );
        assert_eq!(got, new_flow_value);

        let flows = flow_metadata_manager
            .flownode_flow_manager()
            .flows(1)
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        // should moved to different flownode
        assert_eq!(flows, vec![]);

        let flows = flow_metadata_manager
            .flownode_flow_manager()
            .flows(3)
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        assert_eq!(flows, vec![(flow_id, 0)]);

        for table_id in [1024, 1025, 1026] {
            let nodes = flow_metadata_manager
                .table_flow_manager()
                .flows(table_id)
                .await
                .unwrap();
            assert_eq!(
                nodes,
                vec![
                    (
                        TableFlowKey::new(table_id, 3, flow_id, 0),
                        TableFlowValue {
                            peer: Peer::empty(3)
                        }
                    ),
                    (
                        TableFlowKey::new(table_id, 4, flow_id, 1),
                        TableFlowValue {
                            peer: Peer::empty(4)
                        }
                    )
                ]
            );
        }
    }

    #[tokio::test]
    async fn test_update_flow_metadata_flow_replace_diff_id_err() {
        let mem_kv = Arc::new(MemoryKvBackend::default());
        let flow_metadata_manager = FlowMetadataManager::new(mem_kv);
        let flow_id = 10;
        let flow_value = test_flow_info_value("flow", [(0, 1u64)].into(), vec![1024, 1025, 1026]);
        let flow_routes = vec![
            (
                1u32,
                FlowRouteValue {
                    peer: Peer::empty(1),
                },
            ),
            (
                2,
                FlowRouteValue {
                    peer: Peer::empty(2),
                },
            ),
        ];
        flow_metadata_manager
            .create_flow_metadata(flow_id, flow_value.clone(), flow_routes.clone())
            .await
            .unwrap();
        // update again with same flow id
        flow_metadata_manager
            .update_flow_metadata(
                flow_id,
                &DeserializedValueWithBytes::from_inner(flow_value.clone()),
                &flow_value,
                flow_routes.clone(),
            )
            .await
            .unwrap();
        // update again with wrong flow id, expected error
        let err = flow_metadata_manager
            .update_flow_metadata(
                flow_id + 1,
                &DeserializedValueWithBytes::from_inner(flow_value.clone()),
                &flow_value,
                flow_routes,
            )
            .await
            .unwrap_err();
        assert_matches!(err, error::Error::Unexpected { .. });
        assert!(
            err.to_string()
                .contains("Reads different flow id when updating flow")
        );
    }

    #[tokio::test]
    async fn test_update_flow_metadata_unexpected_err_prev_value_diff() {
        let mem_kv = Arc::new(MemoryKvBackend::default());
        let flow_metadata_manager = FlowMetadataManager::new(mem_kv);
        let flow_id = 10;
        let catalog_name = "greptime";
        let flow_value = test_flow_info_value("flow", [(0, 1u64)].into(), vec![1024, 1025, 1026]);
        let flow_routes = vec![
            (
                1u32,
                FlowRouteValue {
                    peer: Peer::empty(1),
                },
            ),
            (
                2,
                FlowRouteValue {
                    peer: Peer::empty(2),
                },
            ),
        ];
        flow_metadata_manager
            .create_flow_metadata(flow_id, flow_value.clone(), flow_routes.clone())
            .await
            .unwrap();
        // Creates again.
        let another_sink_table_name = TableName {
            catalog_name: catalog_name.to_string(),
            schema_name: "my_schema".to_string(),
            table_name: "another_sink_table".to_string(),
        };
        let flow_value = FlowInfoValue {
            catalog_name: "greptime".to_string(),
            query_context: None,
            flow_name: "flow".to_string(),
            source_table_ids: vec![1024, 1025, 1026],
            all_source_table_names: vec![],
            unresolved_source_table_names: vec![],
            sink_table_name: another_sink_table_name,
            flownode_ids: [(0, 1u64)].into(),
            raw_sql: "raw".to_string(),
            expire_after: Some(300),
            eval_interval_secs: None,
            comment: "hi".to_string(),
            options: Default::default(),
            status: FlowStatus::Active,
            created_time: chrono::Utc::now(),
            updated_time: chrono::Utc::now(),
            eval_schedule: None,
            allow_sink_create: true,
        };
        let err = flow_metadata_manager
            .update_flow_metadata(
                flow_id,
                &DeserializedValueWithBytes::from_inner(flow_value.clone()),
                &flow_value,
                flow_routes.clone(),
            )
            .await
            .unwrap_err();
        assert!(
            err.to_string().contains("Reads the different value"),
            "error: {:?}",
            err
        );
    }

    #[test]
    fn test_build_replace_ops() {
        let ops = build_replace_ops(
            vec![b"a".to_vec(), b"b".to_vec()],
            vec![
                (b"b".to_vec(), b"1".to_vec()),
                (b"c".to_vec(), b"2".to_vec()),
            ],
        );
        assert_eq!(
            ops,
            vec![
                TxnOp::Delete(b"a".to_vec()),
                TxnOp::Put(b"b".to_vec(), b"1".to_vec()),
                TxnOp::Put(b"c".to_vec(), b"2".to_vec()),
            ]
        );
    }

    /// Returns an etcd backend isolated by a chroot if `GT_ETCD_ENDPOINTS` is set,
    /// because only etcd rejects txns that write the same key more than once.
    async fn build_kv_backend() -> KvBackendRef {
        let endpoints = std::env::var("GT_ETCD_ENDPOINTS").unwrap_or_default();
        if endpoints.is_empty() {
            return Arc::new(MemoryKvBackend::default());
        }
        let endpoints = endpoints.split(',').collect::<Vec<_>>();
        let backend = EtcdStore::with_endpoints(endpoints, 128).await.unwrap();
        let chroot = format!("test_update_flow_metadata/{}/", Uuid::new_v4());
        Arc::new(ChrootKvBackend::new(chroot.into(), backend))
    }

    async fn assert_flow_metadata(
        manager: &FlowMetadataManager,
        flow_id: FlowId,
        flow_info: &FlowInfoValue,
    ) {
        let got = manager.flow_info_manager().get(flow_id).await.unwrap();
        assert_eq!(got.as_ref(), Some(flow_info));

        let routes = manager.flow_route_manager().routes(flow_id).await.unwrap();
        let expected_routes = flow_info
            .flownode_ids()
            .iter()
            .map(|(partition_id, flownode_id)| {
                (
                    FlowRouteKey::new(flow_id, *partition_id),
                    FlowRouteValue {
                        peer: Peer::empty(*flownode_id),
                    },
                )
            })
            .collect::<Vec<_>>();
        assert_eq!(routes, expected_routes);

        for flownode_id in 1..=4 {
            let flows = manager
                .flownode_flow_manager()
                .flows(flownode_id)
                .try_collect::<Vec<_>>()
                .await
                .unwrap();
            let expected = flow_info
                .flownode_ids()
                .iter()
                .filter(|(_, id)| **id == flownode_id)
                .map(|(partition_id, _)| (flow_id, *partition_id))
                .collect::<Vec<_>>();
            assert_eq!(flows, expected, "flownode {flownode_id}");
        }

        for table_id in 1024..=1027 {
            let flows = manager
                .table_flow_manager()
                .flows(table_id)
                .await
                .unwrap()
                .into_iter()
                .map(|(key, _)| (key.flownode_id(), key.partition_id()))
                .collect::<Vec<_>>();
            let expected = if flow_info.source_table_ids().contains(&table_id) {
                flow_info
                    .flownode_ids()
                    .iter()
                    .map(|(partition_id, flownode_id)| (*flownode_id, *partition_id))
                    .collect()
            } else {
                vec![]
            };
            assert_eq!(flows, expected, "table {table_id}");
        }
    }

    #[tokio::test]
    async fn test_update_flow_metadata_with_overlapping_keys() {
        let flow_metadata_manager = FlowMetadataManager::new(build_kv_backend().await);
        let flow_id = 10;
        let to_routes = |flow_info: &FlowInfoValue| {
            flow_info
                .flownode_ids()
                .iter()
                .map(|(partition_id, flownode_id)| {
                    (
                        *partition_id,
                        FlowRouteValue {
                            peer: Peer::empty(*flownode_id),
                        },
                    )
                })
                .collect::<Vec<_>>()
        };

        let mut current =
            test_flow_info_value("flow", [(0, 1u64), (1, 2u64)].into(), vec![1024, 1025]);
        flow_metadata_manager
            .create_flow_metadata(flow_id, current.clone(), to_routes(&current))
            .await
            .unwrap();
        assert_flow_metadata(&flow_metadata_manager, flow_id, &current).await;

        let updates = [
            // Unchanged partitions, flownodes and source tables.
            ([(0, 1u64), (1, 2u64)].into(), vec![1024, 1025]),
            // Partially overlapping flownodes and source tables.
            ([(0, 1u64), (1, 3u64)].into(), vec![1025, 1026]),
            // Fully changed partitions, flownodes and source tables.
            ([(2, 4u64)].into(), vec![1027]),
        ];
        for (i, (flownode_ids, source_table_ids)) in updates.into_iter().enumerate() {
            let mut new_flow_info = current.clone();
            new_flow_info.raw_sql = format!("update {i}");
            new_flow_info.flownode_ids = flownode_ids;
            new_flow_info.source_table_ids = source_table_ids;
            flow_metadata_manager
                .update_flow_metadata(
                    flow_id,
                    &DeserializedValueWithBytes::from_inner(current.clone()),
                    &new_flow_info,
                    to_routes(&new_flow_info),
                )
                .await
                .unwrap();
            assert_flow_metadata(&flow_metadata_manager, flow_id, &new_flow_info).await;
            current = new_flow_info;
        }
    }
}
