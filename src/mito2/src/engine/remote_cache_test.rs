// Copyright 2023-2026 GrepTime Inc.
//
// This file is part of the GreptimeDB Enterprise Edition and is licensed under
// the GreptimeDB Enterprise License. You may not use this file except in
// compliance with that license. A copy of the license is available at the root
// of this repository in the file LICENSE-ENTERPRISE.
//
// Unless required by applicable law or agreed to in writing, this software is
// distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND,
// either express or implied.

//! Parquet flush and query behavior with an installed shared cache.

use std::sync::Arc;

use api::v1::Rows;
use common_base::Plugins;
use common_recordbatch::RecordBatches;
use store_api::region_engine::RegionEngine;
use store_api::region_request::RegionRequest;
use store_api::storage::{RegionId, ScanReadPolicy, ScanRequest};

use crate::cache::remote_cache::{
    BoxBytesStream, BoxWriteFrameStream, CacheObject, CacheSlice, ObjectKind, RemoteCache,
    RemoteCacheRef, RemoteObjectInfo,
};
use crate::cache::test_util::InMemoryRemoteCache;
use crate::config::MitoConfig;
use crate::engine::MitoEngine;
use crate::test_util::{
    CreateRequestBuilder, TestEnv, build_rows, flush_region, put_rows, rows_schema,
};

/// Shares a cache that lives inside `Plugins`, which owns its value.
struct SharedCache(Arc<InMemoryRemoteCache>);

#[async_trait::async_trait]
impl RemoteCache for SharedCache {
    fn read_through(&self) -> Option<&RemoteCacheRef> {
        self.0.read_through()
    }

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

#[rstest::rstest]
#[tokio::test]
async fn test_remote_cache_parquet_flush(
    #[values(false, true)] staged: bool,
    #[values(false, true)] encoded: bool,
    #[values(false, true)] cache_metadata: bool,
) {
    use common_base::readable_size::ReadableSize;

    use crate::cache::file_cache::{FileType, IndexKey};
    use crate::memtable::RangesOptions;
    use crate::test_util::build_rows_for_key;

    let mut env = TestEnv::new().await;
    let memory = Arc::new(InMemoryRemoteCache::default());
    let engine = env
        .create_engine_with_plugins(
            MitoConfig {
                enable_write_cache: Some(staged),
                page_cache_size: ReadableSize(0),
                sst_meta_cache_size: if cache_metadata {
                    ReadableSize::mb(8)
                } else {
                    ReadableSize(0)
                },
                ..Default::default()
            },
            plugins_with(&memory),
        )
        .await;
    let region_id = RegionId::new(1024, 1);
    // The epoch and the test clock are in the same 100-year bucket.
    let mut builder = CreateRequestBuilder::new()
        .insert_option("sst_format", "flat")
        .insert_option("compaction.type", "twcs")
        .insert_option("compaction.twcs.time_window", "36500d");
    if encoded {
        builder = builder
            .insert_option("append_mode", "true")
            .insert_option("memtable.type", "bulk")
            .insert_option("memtable.bulk.merge_threshold", "2")
            .insert_option("memtable.bulk.encode_row_threshold", "1");
    }
    let request = builder.build();
    let schema = rows_schema(&request);
    engine
        .handle_request(region_id, RegionRequest::Create(request))
        .await
        .unwrap();
    for start in [0, 1024] {
        put_rows(
            &engine,
            region_id,
            Rows {
                schema: schema.clone(),
                rows: build_rows_for_key("a", start, start + 1024, 0),
            },
        )
        .await;
    }
    let region = engine.get_region(region_id).unwrap();
    if encoded {
        let mut parts = Vec::new();
        for mem in region.version().memtables.list_memtables() {
            mem.compact(false).unwrap();
            parts.extend(
                mem.ranges(None, RangesOptions::for_flush())
                    .unwrap()
                    .ranges
                    .into_values(),
            );
        }
        assert_eq!(parts.len(), 1);
        assert!(parts[0].encoded().is_some());
    }
    flush_region(&engine, region_id, None).await;
    memory.wait_published(1).await;
    let version = region.version();
    let file = version.ssts.levels()[0].files().next().unwrap();
    let path = file.file_path(region.table_dir(), region.path_type());
    let store = region.access_layer.object_store();
    let bytes = store.read(&path).await.unwrap().to_bytes();
    assert_eq!(memory.published(), vec![(path.clone(), bytes.clone())]);
    let key = IndexKey::new(region_id, file.file_id().file_id(), FileType::Parquet);
    let disk = engine
        .cache_manager()
        .write_cache()
        .map(|cache| cache.file_cache());
    assert_eq!(disk.is_some(), staged);
    if let Some(disk) = &disk {
        let range = 0..bytes.len() as u64;
        assert_eq!(
            disk.read_ranges(key, std::slice::from_ref(&range))
                .await
                .unwrap(),
            vec![bytes]
        );
        disk.remove(key).await;
    }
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
    let reads = memory.reads();
    assert!(
        reads
            .iter()
            .flat_map(|r| &r.slices)
            .any(|slice| matches!(slice, CacheSlice::Data(_)))
    );
    if !cache_metadata {
        assert!(
            reads
                .iter()
                .flat_map(|r| &r.slices)
                .any(|slice| matches!(slice, CacheSlice::Metadata(Some(_))))
        );
    }
    assert!(memory.hits() > 0);
    let Some(disk) = disk else { return };
    // A later FIFO download proves the hit did not enqueue a whole-file refill.
    let sentinel = IndexKey::new(
        region_id,
        store_api::storage::FileId::random(),
        FileType::Parquet,
    );
    disk.queue_download(
        sentinel,
        path,
        store.clone(),
        file.meta_ref().file_size,
        None,
    );
    let wait_cached = async |key| {
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            while disk.get(key).await.is_none() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
    };
    wait_cached(sentinel).await;
    assert!(disk.get(key).await.is_none());
    // The next scan must refill on a full data miss even if the footer is still hot.
    assert_eq!(
        engine
            .cache_manager()
            .get_parquet_meta_data_from_mem_cache(file.file_id())
            .await
            .is_some(),
        cache_metadata
    );
    memory.stop_answering();
    assert_eq!(scan().await, expected);
    wait_cached(key).await;
}

async fn create_flushed_region(
    env: &mut TestEnv,
    memory: &Arc<InMemoryRemoteCache>,
) -> (MitoEngine, RegionId) {
    use common_base::readable_size::ReadableSize;

    let engine = env
        .create_engine_with_plugins(
            MitoConfig {
                // Keep repeated reads observable behind the local caches.
                enable_write_cache: Some(false),
                page_cache_size: ReadableSize(0),
                sst_meta_cache_size: ReadableSize(0),
                ..Default::default()
            },
            plugins_with(memory),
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
    (engine, region_id)
}

#[tokio::test]
async fn test_scan_reads_and_falls_back_through_the_shared_cache() {
    common_telemetry::init_default_ut_logging();
    let mut env = TestEnv::new().await;
    let memory = Arc::new(InMemoryRemoteCache::default());
    let (engine, region_id) = create_flushed_region(&mut env, &memory).await;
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

    // An absent window must never authorize a flush, even for an epoch SST.
    memory.assert_nothing_published().await;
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

#[tokio::test]
async fn test_cache_handle_follows_scan_and_l0_compaction() {
    use api::v1::region::StrictWindow;
    use api::v1::region::compact_request::Options;
    use store_api::region_request::RegionCompactRequest;

    let mut env = TestEnv::new().await;
    let read_through = Arc::new(InMemoryRemoteCache::default());
    let cache_only =
        Arc::new(InMemoryRemoteCache::default().with_read_through(read_through.clone()));
    let (engine, region_id) = create_flushed_region(&mut env, &cache_only).await;

    let scan = async |read_policy| {
        let stream = engine
            .scan_to_stream(
                region_id,
                ScanRequest {
                    read_policy,
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        RecordBatches::try_collect(stream)
            .await
            .unwrap()
            .pretty_print()
            .unwrap()
    };

    let default_rows = scan(ScanReadPolicy::Default).await;
    let read_through_queries = read_through.queries().len();
    assert!(read_through_queries > 0, "ordinary query uses read-through");
    assert!(
        cache_only.queries().is_empty(),
        "ordinary query skips cache-only"
    );

    assert_eq!(scan(ScanReadPolicy::BulkOnce).await, default_rows);
    assert_eq!(
        read_through.queries().len(),
        read_through_queries,
        "BulkOnce skips read-through"
    );
    let cache_only_reads = cache_only.reads().len();
    assert!(cache_only_reads > 0, "BulkOnce uses cache-only");

    let region = engine.get_region(region_id).unwrap();
    assert_eq!(region.version().ssts.levels()[0].files.len(), 1);
    engine
        .handle_request(
            region_id,
            RegionRequest::Compact(RegionCompactRequest {
                options: Options::StrictWindow(StrictWindow {
                    window_seconds: 3600,
                }),
                ..Default::default()
            }),
        )
        .await
        .unwrap();
    assert!(
        region.version().ssts.levels()[0].files.is_empty(),
        "compaction consumes its L0 input"
    );
    assert_eq!(
        read_through.queries().len(),
        read_through_queries,
        "L0 compaction skips read-through"
    );
    let reads = cache_only.reads();
    let new_slices: Vec<_> = reads[cache_only_reads..]
        .iter()
        .flat_map(|read| &read.slices)
        .collect();
    assert!(
        new_slices
            .iter()
            .any(|slice| matches!(slice, CacheSlice::Metadata(_))),
        "L0 compaction metadata: {new_slices:?}"
    );
    assert!(
        new_slices
            .iter()
            .any(|slice| matches!(slice, CacheSlice::Data(_))),
        "L0 compaction data: {new_slices:?}"
    );
}
