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

use std::sync::Arc;

use crate::error::Result;
use crate::flow_name::FlowName;
use crate::instruction::{CacheIdent, DropFlow};
use crate::key::flow::flow_info::FlowInfoKey;
use crate::key::flow::flow_name::FlowNameKey;
use crate::key::flow::flow_route::FlowRouteKey;
use crate::key::flow::flownode_flow::FlownodeFlowKey;
use crate::key::flow::table_flow::TableFlowKey;
use crate::key::node_address::NodeAddressKey;
use crate::key::schema_name::SchemaNameKey;
use crate::key::table_info::TableInfoKey;
use crate::key::table_name::TableNameKey;
use crate::key::table_route::TableRouteKey;
use crate::key::tombstone::to_tombstone_key;
use crate::key::view_info::ViewInfoKey;
use crate::key::{
    MetadataKey, drop_generation_key, dropped_at_key, purging_key, retention_expires_at_key,
};

/// KvBackend cache invalidator
#[async_trait::async_trait]
pub trait KvCacheInvalidator: Send + Sync {
    async fn invalidate_key(&self, key: &[u8]);
}

pub type KvCacheInvalidatorRef = Arc<dyn KvCacheInvalidator>;

pub struct DummyKvCacheInvalidator;

#[async_trait::async_trait]
impl KvCacheInvalidator for DummyKvCacheInvalidator {
    async fn invalidate_key(&self, _key: &[u8]) {}
}

/// Places context of invalidating cache. e.g., span id, trace id etc.
#[derive(Default)]
pub struct Context {
    pub subject: Option<String>,
}

#[async_trait::async_trait]
pub trait CacheInvalidator: Send + Sync {
    async fn invalidate(&self, ctx: &Context, caches: &[CacheIdent]) -> Result<()>;

    /// Invalidates every cache entry owned by this invalidator.
    ///
    /// This method is required so each implementer explicitly decides how
    /// full-cache invalidation should behave. Implementations that intentionally
    /// do nothing must document why a no-op is safe.
    fn invalidate_all(&self) -> Result<()>;

    fn name(&self) -> &'static str {
        std::any::type_name::<Self>()
    }
}

pub type CacheInvalidatorRef = Arc<dyn CacheInvalidator>;

pub struct DummyCacheInvalidator;

#[async_trait::async_trait]
impl CacheInvalidator for DummyCacheInvalidator {
    async fn invalidate(&self, _ctx: &Context, _caches: &[CacheIdent]) -> Result<()> {
        Ok(())
    }

    fn invalidate_all(&self) -> Result<()> {
        // Dummy invalidator owns no cache state, so there is nothing to clear.
        Ok(())
    }
}

#[async_trait::async_trait]
impl<T> CacheInvalidator for T
where
    T: KvCacheInvalidator,
{
    async fn invalidate(&self, _ctx: &Context, caches: &[CacheIdent]) -> Result<()> {
        for cache in caches {
            match cache {
                CacheIdent::TableId(table_id) => {
                    let key = TableInfoKey::new(*table_id);
                    self.invalidate_key(&key.to_bytes()).await;

                    let key = TableRouteKey::new(*table_id);
                    self.invalidate_key(&key.to_bytes()).await;

                    let key = ViewInfoKey::new(*table_id);
                    self.invalidate_key(&key.to_bytes()).await;

                    for key in [
                        dropped_at_key(*table_id),
                        retention_expires_at_key(*table_id),
                        drop_generation_key(*table_id),
                        purging_key(*table_id),
                    ] {
                        self.invalidate_key(&to_tombstone_key(&key)).await;
                    }
                }
                CacheIdent::TableRoute(table_id) => {
                    self.invalidate_key(&TableRouteKey::new(*table_id).to_bytes())
                        .await;
                }
                CacheIdent::TableName(table_name) => {
                    let key: TableNameKey = table_name.into();
                    self.invalidate_key(&key.to_bytes()).await
                }
                CacheIdent::SchemaName(schema_name) => {
                    let key: SchemaNameKey = schema_name.into();
                    self.invalidate_key(&key.to_bytes()).await;
                }
                CacheIdent::CreateFlow(_) => {
                    // Do nothing
                }
                CacheIdent::DropFlow(DropFlow {
                    flow_id,
                    source_table_ids,
                    flow_part2node_id,
                }) => {
                    // invalidate flow route/flownode flow/table flow
                    let mut keys = Vec::with_capacity(
                        source_table_ids.len() * flow_part2node_id.len()
                            + flow_part2node_id.len() * 2,
                    );
                    for table_id in source_table_ids {
                        for (partition_id, node_id) in flow_part2node_id {
                            let key =
                                TableFlowKey::new(*table_id, *node_id, *flow_id, *partition_id)
                                    .to_bytes();
                            keys.push(key);
                        }
                    }

                    for (partition_id, node_id) in flow_part2node_id {
                        let key =
                            FlownodeFlowKey::new(*node_id, *flow_id, *partition_id).to_bytes();
                        keys.push(key);
                        let key = FlowRouteKey::new(*flow_id, *partition_id).to_bytes();
                        keys.push(key);
                    }

                    for key in keys {
                        self.invalidate_key(&key).await;
                    }
                }
                CacheIdent::FlowName(FlowName {
                    catalog_name,
                    flow_name,
                }) => {
                    let key = FlowNameKey::new(catalog_name, flow_name);
                    self.invalidate_key(&key.to_bytes()).await
                }
                CacheIdent::FlowId(flow_id) => {
                    let key = FlowInfoKey::new(*flow_id);
                    self.invalidate_key(&key.to_bytes()).await;
                }
                CacheIdent::FlowNodeAddressChange(node_id) => {
                    // other caches doesn't need to be invalidated
                    // since this is only for flownode address change not id change
                    common_telemetry::info!("Invalidate flow node cache for node_id: {}", node_id);
                    let key = NodeAddressKey::with_flownode(*node_id);
                    self.invalidate_key(&key.to_bytes()).await;
                }
                #[cfg(feature = "enterprise")]
                CacheIdent::TriggerId(_) => {
                    // Trigger keys are owned by enterprise cache invalidators.
                }
                CacheIdent::User(_) => {
                    // User cache invalidation is handled by external
                    // CacheInvalidator implementations.
                }
            }
        }
        Ok(())
    }

    fn invalidate_all(&self) -> Result<()> {
        // KvCacheInvalidator only knows how to invalidate explicit metadata
        // keys. There is no safe generic way to enumerate or clear the backend
        // keyspace, so full invalidation is intentionally a no-op here.
        Ok(())
    }
}
