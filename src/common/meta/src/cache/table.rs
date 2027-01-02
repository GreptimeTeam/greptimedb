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

mod schema;
mod table_info;
mod table_name;
mod table_route;
mod table_schema;
mod view_info;

use std::num::NonZeroU16;

pub use schema::{SchemaCache, SchemaCacheRef, new_schema_cache};
pub use table_info::{TableInfoCache, TableInfoCacheRef, new_table_info_cache};
pub use table_name::{
    TableNameCache, TableNameCacheRef, new_table_name_cache, new_table_name_cache_with_concurrency,
};
pub use table_route::{TableRoute, TableRouteCache, TableRouteCacheRef, new_table_route_cache};
pub use table_schema::{TableSchemaCache, TableSchemaCacheRef, new_table_schema_cache};
pub use view_info::{ViewInfoCache, ViewInfoCacheRef, new_view_info_cache};

const DEFAULT_BATCH_CONCURRENCY: NonZeroU16 = NonZeroU16::new(8).unwrap();

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::time::Duration;

    use moka::future::Cache;
    use store_api::storage::TableId;
    use tokio::sync::{mpsc, oneshot};

    use super::*;
    use crate::cache::CacheContainer;
    use crate::cache::container::BatchConcurrency;
    use crate::ddl::test_util::create_table::test_create_table_task;
    use crate::error::Error;
    use crate::instruction::CacheIdent;
    use crate::key::table_info::{TableInfoKey, TableInfoValue};
    use crate::key::table_route::{TableRouteKey, TableRouteValue};
    use crate::key::{MetadataKey, MetadataValue};
    use crate::kv_backend::KvBackendRef;
    use crate::kv_backend::test_util::MockKvBackendBuilder;
    use crate::rpc::KeyValue;
    use crate::rpc::store::{BatchGetResponse, RangeResponse};

    #[tokio::test]
    async fn test_cross_request_batch_table_info_isolates_decode_errors() {
        let [healthy, retried] =
            assert_cross_request_batch(table_info::new_table_info_cache_with_concurrency, |id| {
                let info = test_create_table_task("cpu", id).table_info;
                KeyValue {
                    key: TableInfoKey::new(id).to_bytes(),
                    value: TableInfoValue::new(info).try_as_raw_value().unwrap(),
                }
            })
            .await;
        assert_eq!([healthy.table_id(), retried.table_id()], [1024, 1025]);
    }

    #[tokio::test]
    async fn test_cross_request_batch_table_route_isolates_decode_errors() {
        let routes =
            assert_cross_request_batch(table_route::new_table_route_cache_with_concurrency, |id| {
                KeyValue {
                    key: TableRouteKey::new(id).to_bytes(),
                    value: TableRouteValue::logical(id + 100)
                        .try_as_raw_value()
                        .unwrap(),
                }
            })
            .await;
        let physical_ids = routes.map(|route| match route.as_ref() {
            TableRoute::Logical(logical) => logical.physical_table_id(),
            TableRoute::Physical(_) => panic!("expected a logical route"),
        });
        assert_eq!(physical_ids, [1124, 1125]);
    }

    async fn assert_cross_request_batch<V: Send + Sync + 'static>(
        new_cache: impl FnOnce(
            String,
            Cache<(usize, TableId), Arc<V>>,
            KvBackendRef,
            BatchConcurrency,
        ) -> CacheContainer<TableId, Arc<V>, CacheIdent>,
        fixture: impl Fn(TableId) -> KeyValue,
    ) -> [Arc<V>; 2] {
        let healthy = fixture(1024);
        let repaired = fixture(1025);
        let expected = [healthy.key.clone(), repaired.key.clone()];
        let corrupt = KeyValue {
            key: repaired.key.clone(),
            value: vec![0xff],
        };
        let (started, mut points) = mpsc::unbounded_channel();
        let (observed, mut batches) = mpsc::unbounded_channel();
        let backend = MockKvBackendBuilder::default()
            .range_async_fn(Arc::new(move |req| {
                let (release, gate) = oneshot::channel();
                started.send((req.key, release)).unwrap();
                Box::pin(async move { Ok(gate.await.unwrap()) })
            }))
            .batch_get_fn(Arc::new(move |req| {
                observed.send(req.keys).unwrap();
                Ok(BatchGetResponse {
                    kvs: vec![corrupt.clone(), healthy.clone()],
                })
            }))
            .build()
            .unwrap();
        let cache = new_cache(
            "test".into(),
            Cache::new(8),
            Arc::new(backend),
            BatchConcurrency::Fixed(DEFAULT_BATCH_CONCURRENCY),
        );
        tokio::time::timeout(Duration::from_secs(5), async {
            // With every slot busy, both independent misses share the next batch.
            let mut pending = Vec::new();
            for id in 0..u32::from(DEFAULT_BATCH_CONCURRENCY.get()) {
                let mut read = Box::pin(cache.get(id));
                assert!(futures::poll!(&mut read).is_pending());
                let (_, release) = points.recv().await.unwrap();
                pending.push((read, release));
            }
            let mut good = std::pin::pin!(cache.get_many(&[1024, 1024]));
            let mut bad = std::pin::pin!(cache.get(1025));
            assert!(futures::poll!(&mut good).is_pending());
            assert!(futures::poll!(&mut bad).is_pending());
            for (read, release) in pending {
                release
                    .send(RangeResponse {
                        kvs: vec![],
                        more: false,
                    })
                    .unwrap();
                assert!(read.await.unwrap().is_none());
            }
            assert_eq!(batches.recv().await.unwrap(), expected);
            let values = good.await.unwrap();
            let healthy = values[0].as_ref().unwrap();
            assert!(Arc::ptr_eq(healthy, values[1].as_ref().unwrap()));
            assert!(matches!(
                bad.await,
                Err(Error::GetCache { error }) if matches!(*error, Error::SerdeJson { .. })
            ));
            assert!(cache.contains_key(&1024));
            assert!(!cache.contains_key(&1025));

            let mut retry = std::pin::pin!(cache.get(1025));
            assert!(futures::poll!(&mut retry).is_pending());
            let (key, release) = points.recv().await.unwrap();
            assert_eq!(key, repaired.key);
            release
                .send(RangeResponse {
                    kvs: vec![repaired],
                    more: false,
                })
                .unwrap();
            let retried = retry.await.unwrap().unwrap();
            assert!(cache.contains_key(&1025));
            assert!(batches.try_recv().is_err());
            [healthy.clone(), retried]
        })
        .await
        .unwrap()
    }
}
