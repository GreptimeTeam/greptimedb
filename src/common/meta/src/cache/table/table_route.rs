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

use moka::future::Cache;
use snafu::OptionExt;
use store_api::storage::TableId;

use crate::cache::container::BatchConcurrency;
use crate::cache::{CacheContainer, Initializer};
use crate::error;
use crate::instruction::CacheIdent;
pub use crate::key::table_route::TableRoute;
use crate::key::table_route::{TableRouteManager, TableRouteManagerRef};
use crate::kv_backend::KvBackendRef;

/// [TableRouteCache] caches the [TableId] to [TableRoute] mapping.
pub type TableRouteCache = CacheContainer<TableId, Arc<TableRoute>, CacheIdent>;

pub type TableRouteCacheRef = Arc<TableRouteCache>;

/// Constructs a [TableRouteCache].
pub fn new_table_route_cache(
    name: String,
    cache: Cache<(usize, TableId), Arc<TableRoute>>,
    kv_backend: KvBackendRef,
) -> TableRouteCache {
    new_table_route_cache_with_concurrency(
        name,
        cache,
        kv_backend,
        BatchConcurrency::Progressive(super::DEFAULT_BATCH_CONCURRENCY),
    )
}

pub(super) fn new_table_route_cache_with_concurrency(
    name: String,
    cache: Cache<(usize, TableId), Arc<TableRoute>>,
    kv_backend: KvBackendRef,
    concurrency: BatchConcurrency,
) -> TableRouteCache {
    let table_route_manager = Arc::new(TableRouteManager::new(kv_backend));
    let init = init_factory(table_route_manager.clone());

    CacheContainer::new(name, cache, init, CacheIdent::table_id_key)
        .with_cross_request_batch_initializer(
            Arc::new(move |ids| {
                let manager = table_route_manager.clone();
                Box::pin(async move {
                    Ok(manager
                        .table_route_storage()
                        .batch_get_results(&ids)
                        .await?
                        .map(|result| {
                            result.map(|value| value.map(|value| Arc::new(TableRoute::from(value))))
                        })
                        .collect())
                })
            }),
            concurrency,
        )
}

fn init_factory(
    table_route_manager: TableRouteManagerRef,
) -> Initializer<TableId, Arc<TableRoute>> {
    Arc::new(move |table_id| {
        let table_route_manager = table_route_manager.clone();
        Box::pin(async move {
            let table_route_value = table_route_manager
                .table_route_storage()
                .get(*table_id)
                .await?
                .context(error::ValueNotExistSnafu {})?;

            Ok(Some(Arc::new(TableRoute::from(table_route_value))))
        })
    })
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::sync::Arc;

    use moka::future::CacheBuilder;
    use store_api::storage::RegionId;

    use super::*;
    use crate::ddl::test_util::create_table::test_create_table_task;
    use crate::key::TableMetadataManager;
    use crate::key::table_route::TableRouteValue;
    use crate::kv_backend::memory::MemoryKvBackend;
    use crate::peer::Peer;
    use crate::rpc::router::{Region, RegionRoute};

    #[tokio::test]
    async fn test_cache() {
        let mem_kv = Arc::new(MemoryKvBackend::default());
        let table_metadata_manager = TableMetadataManager::new(mem_kv.clone());
        let cache = CacheBuilder::new(128).build();
        let cache = new_table_route_cache("test".to_string(), cache, mem_kv.clone());

        let result = cache.get(1024).await.unwrap();
        assert!(result.is_none());
        let task = test_create_table_task("my_table", 1024);
        let table_id = 10;
        let region_id = RegionId::new(table_id, 1);
        let peer = Peer::empty(1);
        let region_routes = vec![RegionRoute {
            region: Region::new_test(region_id),
            leader_peer: Some(peer.clone()),
            ..Default::default()
        }];
        table_metadata_manager
            .create_table_metadata(
                task.table_info.clone(),
                TableRouteValue::physical(region_routes.clone()),
                HashMap::new(),
            )
            .await
            .unwrap();
        let table_route = cache.get(1024).await.unwrap().unwrap();
        assert_eq!(
            (*table_route)
                .clone()
                .as_physical_table_route_ref()
                .unwrap()
                .region_routes,
            region_routes
        );

        assert!(cache.contains_key(&1024));
        cache
            .invalidate(&[CacheIdent::TableId(1024)])
            .await
            .unwrap();
        assert!(!cache.contains_key(&1024));
    }
}
