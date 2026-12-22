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

//! Queries that read through an installed shared cache.

use std::sync::Arc;

use api::v1::Rows;
use common_base::Plugins;
use common_recordbatch::RecordBatches;
use store_api::region_engine::RegionEngine;
use store_api::region_request::RegionRequest;
use store_api::storage::{RegionId, ScanRequest};

use crate::cache::remote_cache::test_util::InMemoryRemoteCache;
use crate::cache::remote_cache::{
    BoxBytesStream, BoxWriteFrameStream, CacheObject, CacheSlice, ObjectKind, RemoteCache,
    RemoteCacheRef, RemoteObjectInfo,
};
use crate::config::MitoConfig;
use crate::test_util::{
    CreateRequestBuilder, TestEnv, build_rows, flush_region, put_rows, rows_schema,
};

/// Shares a cache that lives inside `Plugins`, which owns its value.
struct SharedCache(Arc<InMemoryRemoteCache>);

#[async_trait::async_trait]
impl RemoteCache for SharedCache {
    async fn get(&self, obj: &CacheObject<'_>, slice: &CacheSlice) -> Option<bytes::Bytes> {
        self.0.get(obj, slice).await
    }

    async fn get_batch(
        &self,
        obj: &CacheObject<'_>,
        slices: &[CacheSlice],
        prefetch: &[CacheSlice],
    ) -> Vec<Option<bytes::Bytes>> {
        self.0.get_batch(obj, slices, prefetch).await
    }

    async fn get_stream(
        &self,
        obj: &CacheObject<'_>,
        slice: &CacheSlice,
    ) -> Option<BoxBytesStream> {
        self.0.get_stream(obj, slice).await
    }

    async fn put(&self, obj: &CacheObject<'_>, slice: &CacheSlice, value: bytes::Bytes) {
        self.0.put(obj, slice, value).await
    }

    async fn put_object(&self, obj: &CacheObject<'_>, frames: BoxWriteFrameStream) {
        self.0.put_object(obj, frames).await
    }
}

fn plugins_with(cache: &Arc<InMemoryRemoteCache>) -> Plugins {
    let plugins = Plugins::new();
    let cache: RemoteCacheRef = Arc::new(SharedCache(cache.clone()));
    plugins.insert(cache);
    plugins
}

#[tokio::test]
async fn test_scan_reads_and_falls_back_through_the_shared_cache() {
    common_telemetry::init_default_ut_logging();
    let mut env = TestEnv::new().await;
    let memory = Arc::new(InMemoryRemoteCache::default());
    let engine = env
        .create_engine_with_plugins(
            MitoConfig {
                // The local caches answer first when enabled; this test observes
                // the shared cache behind them.
                enable_write_cache: false,
                page_cache_size: common_base::readable_size::ReadableSize(0),
                ..Default::default()
            },
            plugins_with(&memory),
        )
        .await;

    assert!(
        engine.cache_manager().remote_cache().is_some(),
        "the engine must expose the installed shared cache"
    );

    let region_id = RegionId::new(1024, 1);
    let request = CreateRequestBuilder::new().build();
    let column_schemas = rows_schema(&request);
    engine
        .handle_request(region_id, RegionRequest::Create(request))
        .await
        .unwrap();
    put_rows(
        &engine,
        region_id,
        Rows {
            schema: column_schemas,
            rows: build_rows(1, 5),
        },
    )
    .await;
    flush_region(&engine, region_id, None).await;

    let scan = || async {
        let stream = engine
            .scan_to_stream(region_id, ScanRequest::default())
            .await
            .unwrap();
        RecordBatches::try_collect(stream)
            .await
            .unwrap()
            .pretty_print()
            .unwrap()
    };
    let expected = scan().await;

    // 1. The scan reached the shared cache with the physical identity of the SST.
    let queries = memory.queries();
    let object = queries
        .first()
        .expect("a scan must consult the installed shared cache")
        .clone();
    assert_eq!(object.object_kind, ObjectKind::Parquet);
    assert!(!object.path.is_empty(), "the read carries a physical path");
    assert_eq!(
        object.physical_region_id, region_id,
        "the cache is keyed by the physical owner"
    );
    assert_eq!(
        object.logical_region_id,
        Some(region_id),
        "the observing region is reported separately"
    );
    // The region sets no compaction window, so the route falls back to bucket 0.
    assert_eq!(object.time_window_start, 0);
    assert_eq!(memory.hits(), 0, "an empty cache answers nothing");

    // 2. Publishing the same object under that identity serves the next scan.
    let region = engine.get_region(region_id).unwrap();
    let files: Vec<_> = region
        .version()
        .ssts
        .levels()
        .iter()
        .flat_map(|level| level.files())
        .cloned()
        .collect();
    assert_eq!(files.len(), 1, "the flush writes one SST");
    let path = files[0].file_path(
        region.access_layer.table_dir(),
        region.access_layer.path_type(),
    );
    assert_eq!(path, object.path);
    let stored = env
        .get_object_store_manager()
        .unwrap()
        .default_object_store()
        .read(&path)
        .await
        .unwrap()
        .to_bytes();
    let published = RemoteObjectInfo {
        file_size: files[0].meta_ref().file_size,
        ..object
    };
    memory.insert(&published, stored);
    assert_eq!(scan().await, expected, "cached bytes must match the origin");
    assert!(memory.hits() > 0, "the second scan must hit the cache");

    // 3. A cache that stops answering still yields the same rows.
    memory.stop_answering();
    assert_eq!(scan().await, expected, "a cache outage reads the origin");
}
