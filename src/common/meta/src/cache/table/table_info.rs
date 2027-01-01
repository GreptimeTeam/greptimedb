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
use table::metadata::TableInfo;

use crate::cache::container::BatchConcurrency;
use crate::cache::{CacheContainer, Initializer};
use crate::error;
use crate::instruction::CacheIdent;
use crate::key::table_info::{TableInfoManager, TableInfoManagerRef};
use crate::kv_backend::KvBackendRef;

/// [TableInfoCache] caches the [TableId] to [TableInfo] mapping.
pub type TableInfoCache = CacheContainer<TableId, Arc<TableInfo>, CacheIdent>;

pub type TableInfoCacheRef = Arc<TableInfoCache>;

/// Constructs a [TableInfoCache].
pub fn new_table_info_cache(
    name: String,
    cache: Cache<(usize, TableId), Arc<TableInfo>>,
    kv_backend: KvBackendRef,
) -> TableInfoCache {
    new_table_info_cache_with_concurrency(
        name,
        cache,
        kv_backend,
        BatchConcurrency::Progressive(super::DEFAULT_BATCH_CONCURRENCY),
    )
}

pub(super) fn new_table_info_cache_with_concurrency(
    name: String,
    cache: Cache<(usize, TableId), Arc<TableInfo>>,
    kv_backend: KvBackendRef,
    concurrency: BatchConcurrency,
) -> TableInfoCache {
    let table_info_manager = Arc::new(TableInfoManager::new(kv_backend));
    let init = init_factory(table_info_manager.clone());

    CacheContainer::new(name, cache, init, CacheIdent::table_id_key)
        .with_cross_request_batch_initializer(
            Arc::new(move |ids| {
                let manager = table_info_manager.clone();
                Box::pin(async move {
                    Ok(manager
                        .batch_get_results(&ids)
                        .await?
                        .map(|result| {
                            result.map(|value| value.map(|value| Arc::new(value.table_info)))
                        })
                        .collect())
                })
            }),
            concurrency,
        )
}

fn init_factory(table_info_manager: TableInfoManagerRef) -> Initializer<TableId, Arc<TableInfo>> {
    Arc::new(move |table_id| {
        let table_info_manager = table_info_manager.clone();
        Box::pin(async move {
            let table_info = table_info_manager
                .get(*table_id)
                .await?
                .context(error::ValueNotExistSnafu {})?
                .into_inner()
                .table_info;
            Ok(Some(Arc::new(table_info)))
        })
    })
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::sync::Arc;

    use moka::future::CacheBuilder;
    use table::requests::AlterKind;

    use super::*;
    use crate::ddl::test_util::create_table::test_create_table_task;
    use crate::key::TableMetadataManager;
    use crate::key::table_route::TableRouteValue;
    use crate::kv_backend::memory::MemoryKvBackend;

    #[tokio::test]
    async fn test_table_info_batch_isolates_decode_errors() {
        use crate::key::table_info::{TableInfoKey, TableInfoValue};
        use crate::key::{MetadataKey, MetadataValue};
        use crate::kv_backend::KvBackend;
        use crate::rpc::store::PutRequest;

        let kv = Arc::new(MemoryKvBackend::default());
        let info = test_create_table_task("cpu", 1024).table_info;
        let value = TableInfoValue::new(info.clone())
            .try_as_raw_value()
            .unwrap();
        for (id, value) in [(1024, value), (1025, vec![0xff])] {
            kv.put(PutRequest {
                key: TableInfoKey::new(id).to_bytes(),
                value,
                ..Default::default()
            })
            .await
            .unwrap();
        }

        let manager = TableInfoManager::new(kv.clone());
        let mut results = manager
            .batch_get_results(&[1025, 1026, 1024])
            .await
            .unwrap();
        assert!(results.next().unwrap().is_err());
        assert!(results.next().unwrap().unwrap().is_none());
        assert_eq!(results.next().unwrap().unwrap().unwrap().table_info, info);

        let cache = new_table_info_cache("test".into(), Cache::new(8), kv);
        let values = cache.get_many(&[1026, 1024, 1024]).await.unwrap();
        let info = Arc::new(info);
        assert_eq!(values, vec![None, Some(info.clone()), Some(info)]);
    }

    #[tokio::test]
    async fn test_schema_after_alter() {
        let mem_kv = Arc::new(MemoryKvBackend::default());
        let table_metadata_manager = TableMetadataManager::new(mem_kv.clone());
        let cache = CacheBuilder::new(128).build();
        let cache = new_table_info_cache("test".to_string(), cache, mem_kv.clone());

        let result = cache.get(1024).await.unwrap();
        assert!(result.is_none());
        let task = test_create_table_task("my_table", 1024);
        table_metadata_manager
            .create_table_metadata(
                task.table_info.clone(),
                TableRouteValue::physical(vec![]),
                HashMap::new(),
            )
            .await
            .unwrap();
        let table_info = cache.get(1024).await.unwrap().unwrap();
        assert_eq!(*table_info, task.table_info);

        let current = table_metadata_manager
            .table_info_manager()
            .get(1024)
            .await
            .unwrap()
            .unwrap();
        let mut altered = task.table_info;
        altered.meta = altered
            .meta
            .builder_with_alter_kind(
                &altered.name,
                &AlterKind::DropColumns {
                    names: vec!["cpu".into()],
                },
            )
            .unwrap()
            .build()
            .unwrap();
        altered.ident.version += 1;
        table_metadata_manager
            .update_table_info(&current, None, altered)
            .await
            .unwrap();
        assert!(
            table_info
                .meta
                .schema
                .column_schema_by_name("cpu")
                .is_some()
        );
        cache
            .invalidate(&[CacheIdent::TableId(1024)])
            .await
            .unwrap();
        let result = cache.get_many(&[1024]).await.unwrap();
        let fresh = result[0].as_ref().unwrap();
        assert_eq!(fresh.ident.version, table_info.ident.version + 1);
        assert!(fresh.meta.schema.column_schema_by_name("cpu").is_none());
    }
}
