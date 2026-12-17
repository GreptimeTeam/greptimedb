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

//! Flush tests for mito engine.

use std::assert_matches;
use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicUsize, Ordering};
use std::time::Duration;

use api::v1::Rows;
use async_trait::async_trait;
use common_base::Plugins;
use common_base::readable_size::ReadableSize;
use common_error::ext::{ErrorExt, RetryHint, WhateverResult};
use common_recordbatch::RecordBatches;
use common_time::util::current_time_millis;
use common_wal::options::{KafkaWalOptions, WAL_OPTIONS_KEY, WalOptions};
use datafusion_expr::{col, lit};
use datatypes::arrow::array::AsArray;
use datatypes::arrow::datatypes::UInt64Type;
use futures::{FutureExt, TryStreamExt};
use parquet::basic::{Encoding, Type as PhysicalType};
use rstest::rstest;
use rstest_reuse::{self, apply};
use store_api::ManifestVersion;
use store_api::metadata::RegionMetadataRef;
use store_api::mito_engine_options::WRITE_BUFFER_SIZE_KEY;
use store_api::region_engine::{RegionEngine, RegionRole};
use store_api::region_request::{
    AlterKind, PathType, RegionAlterRequest, RegionCloseRequest, RegionCompactRequest,
    RegionFlushRequest, RegionOpenRequest, RegionPutRequest, RegionRequest, ReplayCheckpoint,
    SetRegionOption, UnsetRegionOption,
};
use store_api::storage::{RegionId, ScanRequest, consts};
use tokio::sync::{Notify, RwLock};

use crate::access_layer::AccessLayerRef;
use crate::config::MitoConfig;
use crate::engine::MitoEngine;
use crate::engine::compaction_test::ManifestWriteFailure;
use crate::engine::listener::{EventListener, FlushListener, StallListener};
use crate::engine::region_hook::{RegionGcInfo, RegionHook, RegionHookRef, SstFileInfo};
use crate::error::Error;
use crate::manifest::action::RegionMetaActionList;
use crate::memtable::RangesOptions;
use crate::series_index::format::{SamplesFormatReader, SamplesReadRequest};
use crate::series_index::samples::reader::SamplesReader;
use crate::test_util::sst_util::new_sparse_primary_key;
use crate::test_util::{
    CreateRequestBuilder, LogStoreFactory, MockWriteBufferManager, TestEnv,
    build_delete_rows_for_key, build_rows, build_rows_for_key, build_rows_with_fields, delete_rows,
    delete_rows_schema, flush_region, kafka_log_store_factory, multiple_log_store_factories,
    prepare_test_for_kafka_log_store, put_rows, raft_engine_log_store_factory, reopen_region,
    reopen_region_with, rows_schema, single_kafka_log_store_factory, sparse_metric_create_request,
    sparse_metric_put,
};
use crate::time_provider::TimeProvider;
use crate::time_provider::mock::MockTimeProvider;
use crate::worker::MAX_INITIAL_CHECK_DELAY_SECS;

#[rstest]
#[case::ipc_override(&[], &[2, 2], false)]
#[case::columnar_override(&[], &[9; 9], false)]
#[case::preserve_sequence(
    &[("append_mode", "true"), ("preserve_row_sequence", "true")], &[1, 2], true,
)]
#[case::last_non_null(&[("merge_mode", "last_non_null")], &[1, 2], false)]
#[tokio::test]
async fn narthex_flush_sequence_override(
    #[case] options: &[(&str, &str)],
    #[case] expected_sequences: &[u64],
    #[case] expected_trust: bool,
) -> WhateverResult<()> {
    let mut env = TestEnv::new().await;
    let engine = env.create_engine(MitoConfig::default()).await;
    let id = RegionId::new(1024, 0);
    let mut request = sparse_metric_create_request("narthex");
    // Keep these rows below the thresholds for direct upload.
    for (key, value) in [
        ("memtable.bulk.encode_row_threshold", "1000"),
        ("memtable.bulk.encode_bytes_threshold", "1000000"),
    ]
    .into_iter()
    .chain(options.iter().copied())
    {
        request.options.insert(key.into(), value.into());
    }
    engine
        .handle_request(id, RegionRequest::Create(request))
        .await?;
    let region = engine.get_region(id).unwrap();
    let key = new_sparse_primary_key(&["api"], &region.metadata(), 42, 7);
    // A single series with more than eight points selects the columnar layout.
    let rows = expected_sequences.len();
    for time in 1..=rows as i64 {
        engine
            .handle_request(id, sparse_metric_put(key.clone(), time, Some(1.0)))
            .await?;
    }
    flush_region(&engine, id, None).await;
    let version = region.version();
    let files = &version.ssts.levels()[0].files;
    assert_eq!(files.len(), 1);
    let file = files.values().next().unwrap();
    assert_eq!(file.meta_ref().sequence.unwrap().get(), rows as u64);
    assert_eq!(file.meta_ref().preserve_row_sequence, expected_trust);

    let reader = SamplesReader::open(
        region.access_layer.object_store().clone(),
        file.clone(),
        &region.access_layer.build_region_dir(id),
    )
    .await?;
    let mut stream = reader.read(SamplesReadRequest {
        projection: vec![consts::SEQUENCE_COLUMN_NAME.into()],
        ..Default::default()
    })?;
    let mut sequences = Vec::new();
    while let Some(batch) = stream.try_next().await? {
        sequences.extend_from_slice(batch.column(0).as_primitive::<UInt64Type>().values());
    }
    assert_eq!(sequences, expected_sequences);
    engine.stop().await?;
    Ok(())
}

#[rstest]
#[case::rejected(ManifestWriteFailure::BeforeWrite, false)]
#[case::lost_reply(ManifestWriteFailure::AfterWrite, false)]
#[case::series_upload(ManifestWriteFailure::BeforeWrite, true)]
#[tokio::test]
async fn direct_narthex_flush_manifest_failure(
    #[case] failure: ManifestWriteFailure,
    #[case] fail_index: bool,
) {
    let armed = Arc::new(AtomicBool::new(false));
    let inject = armed.clone();
    let series_paths = Arc::new(std::sync::Mutex::new(Vec::new()));
    let uploaded_series = series_paths.clone();
    let layer = object_store::layers::mock::MockLayerBuilder::default()
        .writer_factory(Arc::new(move |path, _, inner| {
            if path.ends_with(".series") {
                uploaded_series.lock().unwrap().push(path.to_owned());
            }
            let matching_object = if fail_index {
                path.ends_with(".series")
            } else {
                path.contains("/manifest/") && path.contains(".json")
            };
            if matching_object && inject.swap(false, Ordering::SeqCst) {
                if fail_index {
                    ManifestWriteFailure::BeforeWrite.writer(inner)
                } else {
                    failure.writer(inner)
                }
            } else {
                inner
            }
        }))
        .build()
        .unwrap();
    let mut env = TestEnv::new().await.with_mock_layer(layer);
    let cache_dir = env.data_home().join("write-cache");
    let engine = env
        .create_engine(
            MitoConfig {
                enable_refill_cache_on_read: false,
                ..Default::default()
            }
            .enable_write_cache(
                cache_dir.to_string_lossy().into_owned(),
                ReadableSize::mb(64),
                None,
            ),
        )
        .await;
    let id = RegionId::new(1024, 0);
    let request = sparse_metric_create_request("narthex");
    let dir = request.table_dir.clone();
    engine
        .handle_request(id, RegionRequest::Create(request))
        .await
        .unwrap();
    let region = engine.get_region(id).unwrap();
    let key = new_sparse_primary_key(&["api"], &region.metadata(), 42, 7);
    for time in [1000, 2000] {
        engine
            .handle_request(id, sparse_metric_put(key.clone(), time, Some(1.0)))
            .await
            .unwrap();
    }
    let mem = region
        .version()
        .memtables
        .list_memtables()
        .into_iter()
        .next()
        .unwrap();
    mem.compact(false).unwrap();
    let ranges = mem.ranges(None, RangesOptions::default()).unwrap();
    let encoded = ranges.ranges.values().next().unwrap().encoded().unwrap();
    let file_id = encoded.sst_info.file_id;
    let prefix = crate::sst::location::narthex_samples_dir(
        &region.access_layer.build_region_dir(id),
        file_id,
    );
    let before = region.manifest_ctx.manifest().await;
    armed.store(true, Ordering::SeqCst);
    let result = engine
        .handle_request(id, RegionRequest::Flush(RegionFlushRequest::default()))
        .await;
    assert!(!armed.load(Ordering::SeqCst));
    let landed = matches!(failure, ManifestWriteFailure::AfterWrite);
    assert!(result.is_err());
    let after = region.manifest_ctx.manifest().await;
    assert_eq!(after.manifest_version, before.manifest_version);
    assert!(after.series_indexes.is_empty());
    assert_eq!(before.flushed_entry_id, after.flushed_entry_id);
    assert!(!region.version().memtables.is_empty());
    let store = region.access_layer.object_store();
    assert_eq!(
        landed,
        store
            .exists(&format!("{prefix}part-0.samples"))
            .await
            .unwrap()
    );
    let disk = engine.cache_manager().write_cache().unwrap().file_cache();
    let key = crate::cache::file_cache::IndexKey::new(
        id,
        file_id,
        crate::cache::file_cache::FileType::Samples(0),
    );
    assert_eq!(disk.get(key).await.is_some(), landed);
    assert_eq!(
        disk.local_store()
            .exists(&disk.cache_file_path(key))
            .await
            .unwrap(),
        landed
    );
    let series_paths = std::mem::take(&mut *series_paths.lock().unwrap());
    assert!(!series_paths.is_empty());
    for path in series_paths {
        let id_of_index = crate::sst::location::parse_narthex_file_id(&path).unwrap();
        let index_dir = crate::sst::location::narthex_series_index_dir(
            &region.access_layer.build_region_dir(id),
            id_of_index,
        );
        assert!(path.trim_start_matches('/').starts_with(&index_dir));
        assert_eq!(store.exists(&path).await.unwrap(), landed);
        assert_eq!(store.exists(&index_dir).await.unwrap(), landed);
        let key = crate::cache::file_cache::IndexKey::new(
            id,
            id_of_index,
            crate::cache::file_cache::FileType::Series(0),
        );
        assert_eq!(disk.get(key).await.is_some(), landed);
        assert_eq!(
            disk.local_store()
                .exists(&disk.cache_file_path(key))
                .await
                .unwrap(),
            landed
        );
    }
    if !landed {
        flush_region(&engine, id, None).await;
    }
    reopen_region(&engine, id, dir, true, HashMap::new()).await;
    let region = engine.get_region(id).unwrap();
    let snapshot = region.version();
    let samples = snapshot.ssts.levels()[0].files[&file_id].meta_ref();
    assert!(!samples.preserve_row_sequence);
    assert_eq!(snapshot.ssts.series_indexes().len(), 1);
    let stream = engine
        .scan_to_stream(id, ScanRequest::default())
        .await
        .unwrap();
    let batches = RecordBatches::try_collect(stream).await.unwrap();
    assert_eq!(2, batches.iter().map(|b| b.num_rows()).sum::<usize>());
    engine.stop().await.unwrap();
}

#[rstest]
#[case::parquet("flat", ".parquet")]
#[case::write_cache("flat", ".puffin")]
#[case::narthex("narthex", ".samples")]
#[tokio::test]
async fn encoded_flush_retry_preserves_committed_sst(
    #[case] format: &str,
    #[case] failure_suffix: &'static str,
) {
    use object_store::config::FileConfig;
    use object_store::factory::new_fs_object_store;
    use object_store::layers::mock::MockLayerBuilder;
    use object_store::manager::ObjectStoreManager;

    use crate::sst::file::{RegionFileId, RegionIndexId};
    use crate::sst::location;

    let fail_manifest = Arc::new(AtomicBool::new(false));
    let fail_retry = Arc::new(AtomicBool::new(false));
    let (manifest, retry) = (fail_manifest.clone(), fail_retry.clone());
    let layer = MockLayerBuilder::default()
        .writer_factory(Arc::new(move |path, _, inner| {
            if path.contains("/manifest/")
                && path.contains(".json")
                && manifest.swap(false, Ordering::SeqCst)
            {
                ManifestWriteFailure::AfterWrite.writer(inner)
            } else if path.ends_with(failure_suffix) && retry.swap(false, Ordering::SeqCst) {
                ManifestWriteFailure::BeforeWrite.writer(inner)
            } else {
                inner
            }
        }))
        .build()
        .unwrap();

    let mut env = TestEnv::new().await;
    // Use production filesystem semantics so a failed upload leaves the existing
    // destination intact unless the flush or uploader deletes it.
    let data_home = env.data_home().join("data");
    let store = new_fs_object_store(data_home.to_str().unwrap(), &FileConfig::default())
        .unwrap()
        .layer(layer);
    env.object_store_manager = Some(Arc::new(ObjectStoreManager::new("default", store)));
    env.log_store = Some(env.create_log_store().await);
    let mut config = MitoConfig {
        enable_refill_cache_on_read: false,
        ..Default::default()
    };
    let write_cache = failure_suffix == ".puffin";
    if write_cache {
        config = config.enable_write_cache(
            env.data_home().join("write-cache").display().to_string(),
            ReadableSize::mb(64),
            None,
        );
    }
    let engine = env.new_mito_engine(config).await;
    let region_id = RegionId::new(1024, 0);
    let narthex = format == "narthex";
    let request = if narthex {
        sparse_metric_create_request(format)
    } else {
        CreateRequestBuilder::new()
            .insert_option("sst_format", format)
            .insert_option("memtable.type", "bulk")
            .insert_option("memtable.bulk.merge_threshold", "2")
            .insert_option("memtable.bulk.encode_row_threshold", "1")
            .build_with_index()
    };
    engine
        .handle_request(region_id, RegionRequest::Create(request.clone()))
        .await
        .unwrap();
    let region = engine.get_region(region_id).unwrap();
    if narthex {
        let key = new_sparse_primary_key(&["api"], &region.metadata(), 42, 7);
        for ts in [1000, 2000] {
            engine
                .handle_request(region_id, sparse_metric_put(key.clone(), ts, Some(1.0)))
                .await
                .unwrap();
        }
    } else {
        for start in [0, 1024] {
            put_rows(
                &engine,
                region_id,
                Rows {
                    schema: rows_schema(&request),
                    rows: build_rows_for_key("api", start, start + 1024, 0),
                },
            )
            .await;
        }
    }
    compact_bulk_memtables(&engine, region_id);
    let version = region.version();
    let memtables = version.memtables.list_memtables();
    let ranges = memtables[0]
        .ranges(None, RangesOptions::for_flush())
        .unwrap();
    assert_eq!(1, ranges.ranges.len());
    let encoded = ranges.ranges.values().next().unwrap().encoded().unwrap();
    let file_id = encoded.sst_info.file_id;
    let region_file_id = RegionFileId::new(region_id, file_id);
    let mut paths = if narthex {
        let prefix = location::narthex_samples_dir(
            &region.access_layer.build_region_dir(region_id),
            file_id,
        );
        vec![location::narthex_part_path(&prefix, 0, "samples")]
    } else {
        vec![location::sst_file_path(
            region.table_dir(),
            region_file_id,
            region.path_type(),
        )]
    };
    if write_cache {
        paths.push(location::index_file_path(
            region.table_dir(),
            RegionIndexId::new(region_file_id, 0),
            region.path_type(),
        ));
    }

    let flush = || {
        engine.handle_request(
            region_id,
            RegionRequest::Flush(RegionFlushRequest::default()),
        )
    };
    fail_manifest.store(true, Ordering::SeqCst);
    flush().await.unwrap_err();
    assert!(!fail_manifest.load(Ordering::SeqCst));

    let store = region.access_layer.object_store();
    let mut original_objects = Vec::new();
    for path in &paths {
        original_objects.push(store.read(path).await.unwrap().to_bytes());
    }
    fail_retry.store(true, Ordering::SeqCst);
    flush().await.unwrap_err();
    assert!(!fail_retry.load(Ordering::SeqCst));
    for (path, original) in paths.iter().zip(original_objects) {
        assert_eq!(
            original,
            store.read(path).await.unwrap().to_bytes(),
            "{path}"
        );
    }

    reopen_region_with(
        &engine,
        region_id,
        request.table_dir,
        request.path_type,
        false,
        request.options,
        true,
    )
    .await;
    let reopened = engine.get_region(region_id).unwrap().version();
    assert!(reopened.memtables.is_empty());
    assert!(reopened.ssts.levels()[0].files.contains_key(&file_id));
    let stream = engine
        .scan_to_stream(region_id, ScanRequest::default())
        .await
        .unwrap();
    let batches = RecordBatches::try_collect(stream).await.unwrap();
    let expected_rows = if narthex { 2 } else { 2048 };
    assert_eq!(
        expected_rows,
        batches.iter().map(|b| b.num_rows()).sum::<usize>()
    );
    engine.stop().await.unwrap();
}

#[tokio::test]
async fn test_narthex_flush_and_reopen_with_large_label() {
    let mut env = TestEnv::new().await;
    let engine = env.create_engine(MitoConfig::default()).await;
    let id = RegionId::new(1024, 0);
    let request = sparse_metric_create_request("narthex");
    let dir = request.table_dir.clone();
    engine
        .handle_request(id, RegionRequest::Create(request))
        .await
        .unwrap();
    let label = "x".repeat(5 * 1024 * 1024);
    let region = engine.get_region(id).unwrap();
    let key = new_sparse_primary_key(&[&label], &region.metadata(), 42, 7);
    engine
        .handle_request(id, sparse_metric_put(key.clone(), 1000, Some(1.0)))
        .await
        .unwrap();
    flush_region(&engine, id, None).await;
    reopen_region(&engine, id, dir, true, HashMap::new()).await;

    let region = engine.get_region(id).unwrap();
    let version = region.version();
    let index = version.ssts.series_indexes().values().next().unwrap();
    let reader =
        crate::sst::narthex::open_series(&region.access_layer, None, index, &version.metadata)
            .await
            .unwrap();
    let keys = reader
        .read_full_keys(index.time_range())
        .try_collect::<Vec<_>>()
        .await
        .unwrap();
    assert_eq!(keys.len(), 1);
    assert!(
        keys[0].0.bytes() == key.as_slice(),
        "large key changed on reopen"
    );
    assert_eq!(keys[0].1, 1);
    engine.stop().await.unwrap();
}

#[tokio::test]
async fn test_narthex_flush_and_rebuild_record_series_time_bounds() {
    let mut env = TestEnv::new().await;
    let engine = env.create_engine(MitoConfig::default()).await;
    let id = RegionId::new(1024, 0);
    engine
        .handle_request(
            id,
            RegionRequest::Create(sparse_metric_create_request("narthex")),
        )
        .await
        .unwrap();
    let region = engine.get_region(id).unwrap();
    let key = new_sparse_primary_key(&["a"], &region.metadata(), 42, 7);
    for ts in [61_000, 200_000] {
        engine
            .handle_request(id, sparse_metric_put(key.clone(), ts, Some(1.0)))
            .await
            .unwrap();
    }
    flush_region(&engine, id, None).await;

    let version = region.version();
    let flushed = version
        .ssts
        .series_indexes()
        .values()
        .next()
        .unwrap()
        .clone();
    let sample = version
        .ssts
        .levels()
        .iter()
        .flat_map(|level| level.files.values())
        .next()
        .unwrap();
    let rebuilt = crate::sst::narthex::write_series(
        &region.access_layer,
        None,
        version.metadata.clone(),
        std::slice::from_ref(sample),
    )
    .await
    .unwrap();
    let rebuilt =
        crate::sst::file::FileHandle::new(rebuilt, crate::test_util::new_noop_file_purger());
    let ms = common_time::Timestamp::new_millisecond;
    // Both writers bound the two rows, rounded outward to whole minutes.
    for index in [flushed, rebuilt] {
        let keys =
            crate::sst::narthex::open_series(&region.access_layer, None, &index, &version.metadata)
                .await
                .unwrap()
                .read_full_keys(index.time_range())
                .try_collect::<Vec<_>>()
                .await
                .unwrap();
        assert_eq!(keys.len(), 1);
        assert_eq!(
            (keys[0].1, keys[0].2, keys[0].3),
            (2, ms(60_000), ms(240_000))
        );
    }
    engine.stop().await.unwrap();
}

pub(crate) async fn set_write_buffer_size_to_current_usage(
    engine: &MitoEngine,
    region_id: RegionId,
) {
    let version = engine.get_region(region_id).unwrap().version();
    let memory_usage = version.memtables.mutable_usage() + version.memtables.immutables_usage();
    assert!(memory_usage > 0);
    engine
        .handle_request(
            region_id,
            RegionRequest::Alter(RegionAlterRequest {
                kind: AlterKind::SetRegionOptions {
                    options: vec![SetRegionOption::WriteBufferSize(Some(ReadableSize(
                        memory_usage as u64,
                    )))],
                },
            }),
        )
        .await
        .unwrap();
}

struct RegionFlushGate {
    blocked_region_id: RegionId,
    observed_region_id: RegionId,
    blocked_flush_started: Notify,
    // Dropping the test's write guard lets the flush proceed, even on panic or timeout.
    flush_gate: RwLock<()>,
    observed_flush_finished: Notify,
}

impl RegionFlushGate {
    fn new(blocked_region_id: RegionId, observed_region_id: RegionId) -> Self {
        Self {
            blocked_region_id,
            observed_region_id,
            blocked_flush_started: Notify::new(),
            flush_gate: RwLock::new(()),
            observed_flush_finished: Notify::new(),
        }
    }

    async fn wait_blocked_flush_started(&self) {
        self.blocked_flush_started.notified().await;
    }

    async fn wait_observed_flush_finished(&self) {
        self.observed_flush_finished.notified().await;
    }
}

async fn stop_after_flush(engine: &MitoEngine) {
    tokio::time::timeout(Duration::from_secs(10), engine.stop())
        .await
        .expect("the engine should stop after the blocked flush resumes")
        .unwrap();
}

#[async_trait]
impl EventListener for RegionFlushGate {
    fn on_flush_success(&self, region_id: RegionId) {
        if region_id == self.observed_region_id {
            self.observed_flush_finished.notify_one();
        }
    }

    async fn on_flush_begin(&self, region_id: RegionId) {
        if region_id == self.blocked_region_id {
            self.blocked_flush_started.notify_one();
            let _open = self.flush_gate.read().await;
        }
    }
}

#[tokio::test]
async fn test_manual_flush() {
    test_manual_flush_with_format(false).await;
    test_manual_flush_with_format(true).await;
}

fn set_max_row_group_row_count(row_count: usize) -> RegionRequest {
    RegionRequest::Alter(RegionAlterRequest {
        kind: AlterKind::SetRegionOptions {
            options: vec![SetRegionOption::MaxRowGroupRowCount(Some(row_count))],
        },
    })
}

#[tokio::test]
async fn test_flush_and_alter_max_row_group_row_count() {
    let mut env = TestEnv::new().await;
    let engine = env.create_engine(MitoConfig::default()).await;

    let region_id = RegionId::new(1, 1);
    env.get_schema_metadata_manager()
        .register_region_table_info(
            region_id.table_id(),
            "test_table",
            "test_catalog",
            "test_schema",
            None,
            env.get_kv_backend(),
        )
        .await;

    let request = CreateRequestBuilder::new()
        .insert_option("max_row_group_row_count", "10")
        .build();
    let column_schemas = rows_schema(&request);
    engine
        .handle_request(region_id, RegionRequest::Create(request))
        .await
        .unwrap();

    put_rows(
        &engine,
        region_id,
        Rows {
            schema: column_schemas.clone(),
            rows: build_rows(0, 15),
        },
    )
    .await;

    // Setting the same value is a no-op and must not flush pending data.
    engine
        .handle_request(region_id, set_max_row_group_row_count(10))
        .await
        .unwrap();
    let version = engine.get_region(region_id).unwrap().version();
    assert!(!version.memtables.is_empty());
    assert!(version.ssts.levels()[0].files.is_empty());

    // Altering a builder-affecting option flushes pending rows with the old size.
    engine
        .handle_request(region_id, set_max_row_group_row_count(5))
        .await
        .unwrap();
    assert_eq!(
        Some(5),
        engine
            .get_region(region_id)
            .unwrap()
            .version()
            .options
            .max_row_group_row_count
    );

    put_rows(
        &engine,
        region_id,
        Rows {
            schema: column_schemas.clone(),
            rows: build_rows(15, 30),
        },
    )
    .await;
    flush_region(&engine, region_id, None).await;

    let mut row_group_counts = engine
        .get_region(region_id)
        .unwrap()
        .version()
        .ssts
        .levels()[0]
        .files
        .values()
        .map(|file| file.meta_ref().num_row_groups)
        .collect::<Vec<_>>();
    row_group_counts.sort_unstable();
    assert_eq!(vec![2, 3], row_group_counts);

    engine
        .handle_request(
            region_id,
            RegionRequest::Alter(RegionAlterRequest {
                kind: AlterKind::UnsetRegionOptions {
                    keys: vec![UnsetRegionOption::MaxRowGroupRowCount],
                },
            }),
        )
        .await
        .unwrap();
    assert_eq!(
        None,
        engine
            .get_region(region_id)
            .unwrap()
            .version()
            .options
            .max_row_group_row_count
    );

    engine
        .handle_request(region_id, set_max_row_group_row_count(0))
        .await
        .unwrap_err();
    assert_eq!(
        None,
        engine
            .get_region(region_id)
            .unwrap()
            .version()
            .options
            .max_row_group_row_count
    );
}

async fn test_manual_flush_with_format(flat_format: bool) {
    let mut env = TestEnv::new().await;
    let engine = env
        .create_engine(MitoConfig {
            default_flat_format: flat_format,
            ..Default::default()
        })
        .await;

    let region_id = RegionId::new(1, 1);
    env.get_schema_metadata_manager()
        .register_region_table_info(
            region_id.table_id(),
            "test_table",
            "test_catalog",
            "test_schema",
            None,
            env.get_kv_backend(),
        )
        .await;

    let request = CreateRequestBuilder::new()
        .insert_option("experimental_sst_float_field_encoding", "byte_stream_split")
        .build();

    let column_schemas = rows_schema(&request);
    engine
        .handle_request(region_id, RegionRequest::Create(request))
        .await
        .unwrap();

    let rows = Rows {
        schema: column_schemas,
        rows: build_rows(0, 3),
    };
    put_rows(&engine, region_id, rows).await;

    flush_region(&engine, region_id, None).await;

    let region = engine.get_region(region_id).unwrap();
    let file = region
        .version()
        .ssts
        .levels()
        .iter()
        .flat_map(|level| level.files.values())
        .next()
        .expect("flushed SST")
        .clone();
    let reader = region
        .access_layer
        .read_sst(file)
        .build()
        .await
        .unwrap()
        .expect("flushed SST reader");
    assert!(
        reader
            .parquet_metadata()
            .row_groups()
            .iter()
            .flat_map(|row_group| row_group.columns())
            .any(|column| {
                column.column_path().string() == "field_0"
                    && column.column_type() == PhysicalType::DOUBLE
                    && column
                        .encodings()
                        .any(|encoding| encoding == Encoding::BYTE_STREAM_SPLIT)
            })
    );

    let request = ScanRequest::default();
    let scanner = engine.scanner(region_id, request).await.unwrap();
    assert_eq!(0, scanner.num_memtables());
    assert_eq!(1, scanner.num_files());
    let stream = scanner.scan().await.unwrap();
    let batches = RecordBatches::try_collect(stream).await.unwrap();
    let expected = "\
+-------+---------+---------------------+
| tag_0 | field_0 | ts                  |
+-------+---------+---------------------+
| 0     | 0.0     | 1970-01-01T00:00:00 |
| 1     | 1.0     | 1970-01-01T00:00:01 |
| 2     | 2.0     | 1970-01-01T00:00:02 |
+-------+---------+---------------------+";
    assert_eq!(expected, batches.pretty_print().unwrap());
}

#[tokio::test]
async fn test_ingested_parquet_bytes() {
    for flat_format in [false, true] {
        let mut env = TestEnv::with_prefix("flushed-parquet-bytes").await;
        let engine = env
            .create_engine(MitoConfig {
                default_flat_format: flat_format,
                schedule_compaction_after_edit: false,
                ..Default::default()
            })
            .await;
        let region_id = RegionId::new(1, 1);
        let request = CreateRequestBuilder::new()
            .insert_option("compaction.type", "twcs")
            .insert_option("compaction.twcs.trigger_file_num", "100")
            .build();
        let table_dir = request.table_dir.clone();
        let schema = rows_schema(&request);
        engine
            .handle_request(region_id, RegionRequest::Create(request))
            .await
            .unwrap();
        let statistic = || engine.get_region_statistic(region_id).unwrap();
        assert_eq!(statistic().ingested_parquet_bytes, 0);

        let mut previous_bytes = 0;
        for start in [0, 10] {
            put_rows(
                &engine,
                region_id,
                Rows {
                    schema: schema.clone(),
                    rows: build_rows(start, start + 3),
                },
            )
            .await;
            assert_eq!(statistic().ingested_parquet_bytes, previous_bytes);
            flush_region(&engine, region_id, None).await;
            let manifest = engine
                .get_region(region_id)
                .unwrap()
                .manifest_ctx
                .manifest()
                .await;
            let parquet_bytes: u64 = manifest.files.values().map(|file| file.file_size).sum();
            assert!(parquet_bytes > previous_bytes);
            assert_eq!(statistic().ingested_parquet_bytes, parquet_bytes);
            previous_bytes = parquet_bytes;
        }
        flush_region(&engine, region_id, None).await;
        assert_eq!(statistic().ingested_parquet_bytes, previous_bytes);

        // A generic edit can add the same file metadata without producing a flush.
        let file = engine
            .get_region(region_id)
            .unwrap()
            .manifest_ctx
            .manifest()
            .await
            .files
            .values()
            .next()
            .unwrap()
            .clone();
        engine
            .edit_region(
                region_id,
                crate::manifest::action::RegionEdit {
                    files_to_add: vec![file.as_ref().clone()],
                    files_to_remove: vec![],
                    timestamp_ms: None,
                    compaction_time_window: None,
                    flushed_entry_id: None,
                    flushed_sequence: None,
                    committed_sequence: None,
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        assert_eq!(statistic().ingested_parquet_bytes, previous_bytes);

        engine
            .handle_request(
                region_id,
                RegionRequest::Compact(RegionCompactRequest {
                    options: api::v1::region::compact_request::Options::StrictWindow(
                        api::v1::region::StrictWindow {
                            window_seconds: 3600,
                        },
                    ),
                    ..Default::default()
                }),
            )
            .await
            .unwrap();
        assert_eq!(statistic().ingested_parquet_bytes, previous_bytes);
        assert_eq!(statistic().sst_num, 1);
        reopen_region(&engine, region_id, table_dir, true, HashMap::new()).await;
        assert!(statistic().sst_size > 0);
        assert_eq!(statistic().ingested_parquet_bytes, 0);
    }
}

#[tokio::test]
async fn test_flush_engine() {
    test_flush_engine_with_format(false).await;
    test_flush_engine_with_format(true).await;
}

async fn test_flush_engine_with_format(flat_format: bool) {
    let mut env = TestEnv::new().await;
    let write_buffer_manager = Arc::new(MockWriteBufferManager::default());
    let listener = Arc::new(FlushListener::default());
    let engine = env
        .create_engine_with(
            MitoConfig {
                default_flat_format: flat_format,
                ..Default::default()
            },
            Some(write_buffer_manager.clone()),
            Some(listener.clone()),
            None,
        )
        .await;

    let region_id = RegionId::new(1, 1);
    env.get_schema_metadata_manager()
        .register_region_table_info(
            region_id.table_id(),
            "test_table",
            "test_catalog",
            "test_schema",
            None,
            env.get_kv_backend(),
        )
        .await;

    let request = CreateRequestBuilder::new().build();

    let column_schemas = rows_schema(&request);
    engine
        .handle_request(region_id, RegionRequest::Create(request))
        .await
        .unwrap();

    // Prepares rows for flush.
    let rows = Rows {
        schema: column_schemas.clone(),
        rows: build_rows_for_key("a", 0, 2, 0),
    };
    put_rows(&engine, region_id, rows).await;

    write_buffer_manager.set_should_flush(true);

    // Writes to the mutable memtable and triggers flush.
    let rows = Rows {
        schema: column_schemas.clone(),
        rows: build_rows_for_key("b", 0, 2, 0),
    };
    put_rows(&engine, region_id, rows).await;

    // Wait until flush is finished.
    listener.wait().await;

    let request = ScanRequest::default();
    let scanner = engine.scanner(region_id, request).await.unwrap();
    assert_eq!(1, scanner.num_memtables());
    assert_eq!(1, scanner.num_files());
    let stream = scanner.scan().await.unwrap();
    let batches = RecordBatches::try_collect(stream).await.unwrap();
    let expected = "\
+-------+---------+---------------------+
| tag_0 | field_0 | ts                  |
+-------+---------+---------------------+
| a     | 0.0     | 1970-01-01T00:00:00 |
| a     | 1.0     | 1970-01-01T00:00:01 |
| b     | 0.0     | 1970-01-01T00:00:00 |
| b     | 1.0     | 1970-01-01T00:00:01 |
+-------+---------+---------------------+";
    assert_eq!(expected, batches.pretty_print().unwrap());
}

#[tokio::test]
async fn test_write_stall() {
    test_write_stall_with_format(false).await;
    test_write_stall_with_format(true).await;
}

async fn test_write_stall_with_format(flat_format: bool) {
    let mut env = TestEnv::new().await;
    let write_buffer_manager = Arc::new(MockWriteBufferManager::default());
    let listener = Arc::new(StallListener::default());
    let engine = env
        .create_engine_with(
            MitoConfig {
                default_flat_format: flat_format,
                ..Default::default()
            },
            Some(write_buffer_manager.clone()),
            Some(listener.clone()),
            None,
        )
        .await;

    let region_id = RegionId::new(1, 1);
    env.get_schema_metadata_manager()
        .register_region_table_info(
            region_id.table_id(),
            "test_table",
            "test_catalog",
            "test_schema",
            None,
            env.get_kv_backend(),
        )
        .await;
    let request = CreateRequestBuilder::new().build();

    let column_schemas = rows_schema(&request);
    engine
        .handle_request(region_id, RegionRequest::Create(request))
        .await
        .unwrap();

    // Prepares rows for flush.
    let rows = Rows {
        schema: column_schemas.clone(),
        rows: build_rows_for_key("a", 0, 2, 0),
    };
    put_rows(&engine, region_id, rows).await;

    // Stalls the engine.
    write_buffer_manager.set_should_stall(true);

    let engine_cloned = engine.clone();
    let pressure = write_buffer_manager.clone();
    // Spawns a task to flush the engine on stall.
    tokio::spawn(async move {
        listener.wait().await;

        // The queued write resumes once its pressure is gone: a finished flush retries the
        // stalled queue against the pressure it reads, so releasing it first is what lets the
        // write through.
        pressure.set_should_stall(false);
        flush_region(&engine_cloned, region_id, None).await;
    });

    // Triggers write stall.
    let rows = Rows {
        schema: column_schemas.clone(),
        rows: build_rows_for_key("b", 0, 2, 0),
    };
    put_rows(&engine, region_id, rows).await;

    let request = ScanRequest::default();
    let scanner = engine.scanner(region_id, request).await.unwrap();
    assert_eq!(1, scanner.num_memtables());
    assert_eq!(1, scanner.num_files());
    let stream = scanner.scan().await.unwrap();
    let batches = RecordBatches::try_collect(stream).await.unwrap();
    let expected = "\
+-------+---------+---------------------+
| tag_0 | field_0 | ts                  |
+-------+---------+---------------------+
| a     | 0.0     | 1970-01-01T00:00:00 |
| a     | 1.0     | 1970-01-01T00:00:01 |
| b     | 0.0     | 1970-01-01T00:00:00 |
| b     | 1.0     | 1970-01-01T00:00:01 |
+-------+---------+---------------------+";
    assert_eq!(expected, batches.pretty_print().unwrap());
}

/// Signals the first write stall and every finished flush.
///
/// A worker reports a finished flush only after it retried the stalled requests that flush
/// released, so a test can wait for that retry instead of racing it with a sleep.
#[derive(Default)]
struct StallAndFlushListener {
    stalled: Notify,
    flushed: Notify,
}

impl StallAndFlushListener {
    async fn wait_stall(&self) {
        self.stalled.notified().await;
    }

    async fn wait_flush(&self) {
        self.flushed.notified().await;
    }
}

#[async_trait]
impl EventListener for StallAndFlushListener {
    fn on_write_stall(&self) {
        self.stalled.notify_one();
    }

    fn on_flush_success(&self, _region_id: RegionId) {
        self.flushed.notify_one();
    }
}

#[tokio::test]
async fn test_write_stall_waits_while_pressure_persists() {
    let mut env = TestEnv::new().await;
    let write_buffer_manager = Arc::new(MockWriteBufferManager::default());
    let listener = Arc::new(StallAndFlushListener::default());
    let engine = env
        .create_engine_with(
            MitoConfig::default(),
            Some(write_buffer_manager.clone()),
            Some(listener.clone()),
            None,
        )
        .await;

    let region_id = RegionId::new(1, 1);
    let peer_region_id = RegionId::new(2, 1);
    env.get_schema_metadata_manager()
        .register_region_table_info(
            region_id.table_id(),
            "test_table",
            "test_catalog",
            "test_schema",
            None,
            env.get_kv_backend(),
        )
        .await;
    env.get_schema_metadata_manager()
        .register_region_table_info(
            peer_region_id.table_id(),
            "peer_table",
            "test_catalog",
            "test_schema",
            None,
            env.get_kv_backend(),
        )
        .await;

    let request = CreateRequestBuilder::new().build();
    let schema = rows_schema(&request);
    engine
        .handle_request(region_id, RegionRequest::Create(request))
        .await
        .unwrap();
    let peer_request = CreateRequestBuilder::new().table_dir("peer").build();
    let peer_schema = rows_schema(&peer_request);
    engine
        .handle_request(peer_region_id, RegionRequest::Create(peer_request))
        .await
        .unwrap();

    // Seeds both regions so a later flush of either one finishes and retries the stalled queue.
    put_rows(
        &engine,
        region_id,
        Rows {
            schema: schema.clone(),
            rows: build_rows_for_key("a", 0, 2, 0),
        },
    )
    .await;
    put_rows(
        &engine,
        peer_region_id,
        Rows {
            schema: peer_schema,
            rows: build_rows_for_key("p", 0, 2, 0),
        },
    )
    .await;

    write_buffer_manager.set_should_stall(true);
    let stalled_engine = engine.clone();
    let mut stalled_write = tokio::spawn(async move {
        put_rows(
            &stalled_engine,
            region_id,
            Rows {
                schema,
                rows: build_rows_for_key("b", 0, 2, 0),
            },
        )
        .await;
    });
    tokio::time::timeout(Duration::from_secs(5), listener.wait_stall())
        .await
        .expect("the write should stall while the engine is over its write buffer limit");
    assert_eq!(1, engine.stalling_count(region_id));

    // A finished flush retries the stalled queue, but the write must keep waiting while the
    // engine is still over its write buffer limit. The flush reports its success after that retry,
    // so the assertions below observe a retry that already ran.
    flush_region(&engine, region_id, None).await;
    tokio::time::timeout(Duration::from_secs(5), listener.wait_flush())
        .await
        .expect("the flushed region should report its success");
    assert_eq!(
        1,
        engine.stalling_count(region_id),
        "the stalled write should stay queued while the engine is over its write buffer limit"
    );
    assert!(
        tokio::time::timeout(Duration::from_secs(1), &mut stalled_write)
            .await
            .is_err(),
        "a write resumed while the engine was still over its write buffer limit"
    );

    // Once the pressure is released, the next finished flush resumes the write.
    write_buffer_manager.set_should_stall(false);
    flush_region(&engine, peer_region_id, None).await;
    tokio::time::timeout(Duration::from_secs(10), stalled_write)
        .await
        .expect("the stalled write should resume after the pressure is gone")
        .unwrap();

    let scanner = engine
        .scanner(region_id, ScanRequest::default())
        .await
        .unwrap();
    let batches = RecordBatches::try_collect(scanner.scan().await.unwrap())
        .await
        .unwrap();
    let expected = "\
+-------+---------+---------------------+
| tag_0 | field_0 | ts                  |
+-------+---------+---------------------+
| a     | 0.0     | 1970-01-01T00:00:00 |
| a     | 1.0     | 1970-01-01T00:00:01 |
| b     | 0.0     | 1970-01-01T00:00:00 |
| b     | 1.0     | 1970-01-01T00:00:01 |
+-------+---------+---------------------+";
    assert_eq!(expected, batches.pretty_print().unwrap());
}

#[tokio::test]
async fn test_engine_full_flush_reaches_idle_worker() {
    let mut env = TestEnv::new().await;
    // These region IDs are routed to different workers when num_workers is 2.
    let idle_region_id = RegionId::new(1, 1);
    let busy_region_id = RegionId::new(2, 1);
    // The busy region holds its flush at `on_flush_begin`, so the memory it occupies stays in the
    // write buffer while the idle worker decides. Otherwise a busy flush that finished first could
    // free that memory, and skipping the idle flush would then be correct.
    let listener = Arc::new(RegionFlushGate::new(busy_region_id, idle_region_id));
    let engine = env
        .create_engine_with(
            MitoConfig {
                num_workers: 2,
                // A few rows fit, a thousand rows cross the limit.
                global_write_buffer_size: ReadableSize(8 * 1024),
                // The held busy flush and the idle flush run at the same time.
                max_background_flushes: 2,
                ..Default::default()
            },
            None,
            Some(listener.clone()),
            None,
        )
        .await;
    env.get_schema_metadata_manager()
        .register_region_table_info(
            idle_region_id.table_id(),
            "idle_table",
            "test_catalog",
            "test_schema",
            None,
            env.get_kv_backend(),
        )
        .await;
    env.get_schema_metadata_manager()
        .register_region_table_info(
            busy_region_id.table_id(),
            "busy_table",
            "test_catalog",
            "test_schema",
            None,
            env.get_kv_backend(),
        )
        .await;

    let idle_request = CreateRequestBuilder::new().build();
    let idle_schema = rows_schema(&idle_request);
    engine
        .handle_request(idle_region_id, RegionRequest::Create(idle_request))
        .await
        .unwrap();
    let busy_request = CreateRequestBuilder::new().table_dir("busy").build();
    let busy_schema = rows_schema(&busy_request);
    engine
        .handle_request(busy_region_id, RegionRequest::Create(busy_request))
        .await
        .unwrap();

    // The idle worker keeps this memtable and receives no further write.
    put_rows(
        &engine,
        idle_region_id,
        Rows {
            schema: idle_schema,
            rows: build_rows(0, 3),
        },
    )
    .await;
    let scanner = engine
        .scanner(idle_region_id, ScanRequest::default())
        .await
        .unwrap();
    assert_eq!(0, scanner.num_files());
    drop(scanner);

    // The write on the other worker crosses the global write buffer limit.
    let flush_guard = listener.flush_gate.write().await;
    tokio::time::timeout(Duration::from_secs(10), async {
        put_rows(
            &engine,
            busy_region_id,
            Rows {
                schema: busy_schema,
                rows: build_rows(0, 1000),
            },
        )
        .await;
        listener.wait_blocked_flush_started().await;
    })
    .await
    .expect("the busy region should flush once the write buffer fills up");

    // The idle worker flushes the memtable it still holds: without monitoring the limit it would
    // keep that memory until the auto flush interval expires, which stalls the writes elsewhere.
    tokio::time::timeout(
        Duration::from_secs(10),
        listener.wait_observed_flush_finished(),
    )
    .await
    .expect("the idle worker should flush its memtable once the write buffer fills up");

    drop(flush_guard);

    let scanner = engine
        .scanner(idle_region_id, ScanRequest::default())
        .await
        .unwrap();
    assert_eq!(0, scanner.num_memtables());
    assert_eq!(1, scanner.num_files());
    let batches = RecordBatches::try_collect(scanner.scan().await.unwrap())
        .await
        .unwrap();
    assert_eq!(
        3,
        batches.iter().map(|batch| batch.num_rows()).sum::<usize>()
    );
    stop_after_flush(&engine).await;
}

#[tokio::test]
async fn test_region_write_buffer_limit_flushes_hot_region() {
    let mut env = TestEnv::new().await;
    let listener = Arc::new(FlushListener::default());
    let engine = env
        .create_engine_with(MitoConfig::default(), None, Some(listener.clone()), None)
        .await;

    let hot_region_id = RegionId::new(1, 1);
    let normal_region_id = RegionId::new(2, 1);
    let idle_region_id = RegionId::new(3, 1);
    env.get_schema_metadata_manager()
        .register_region_table_info(
            hot_region_id.table_id(),
            "hot_table",
            "test_catalog",
            "test_schema",
            None,
            env.get_kv_backend(),
        )
        .await;
    env.get_schema_metadata_manager()
        .register_region_table_info(
            idle_region_id.table_id(),
            "idle_table",
            "test_catalog",
            "test_schema",
            None,
            env.get_kv_backend(),
        )
        .await;
    env.get_schema_metadata_manager()
        .register_region_table_info(
            normal_region_id.table_id(),
            "normal_table",
            "test_catalog",
            "test_schema",
            None,
            env.get_kv_backend(),
        )
        .await;

    // The hot region sets its limit to its memory usage after the initial write.
    let hot_request = CreateRequestBuilder::new().build();
    let hot_schema = rows_schema(&hot_request);
    engine
        .handle_request(hot_region_id, RegionRequest::Create(hot_request))
        .await
        .unwrap();

    // An explicit table option takes precedence over the engine-level default.
    let normal_request = CreateRequestBuilder::new()
        .table_dir("normal")
        .insert_option(WRITE_BUFFER_SIZE_KEY, "1GiB")
        .build();
    let normal_schema = rows_schema(&normal_request);
    engine
        .handle_request(normal_region_id, RegionRequest::Create(normal_request))
        .await
        .unwrap();

    let idle_request = CreateRequestBuilder::new()
        .table_dir("idle")
        .insert_option(WRITE_BUFFER_SIZE_KEY, "1B")
        .build();
    let idle_schema = rows_schema(&idle_request);
    engine
        .handle_request(idle_region_id, RegionRequest::Create(idle_request))
        .await
        .unwrap();

    put_rows(
        &engine,
        hot_region_id,
        Rows {
            schema: hot_schema.clone(),
            rows: build_rows_for_key("hot", 0, 2, 0),
        },
    )
    .await;
    set_write_buffer_size_to_current_usage(&engine, hot_region_id).await;
    put_rows(
        &engine,
        normal_region_id,
        Rows {
            schema: normal_schema,
            rows: build_rows_for_key("normal", 0, 2, 0),
        },
    )
    .await;
    put_rows(
        &engine,
        idle_region_id,
        Rows {
            schema: idle_schema,
            rows: build_rows_for_key("idle", 0, 2, 0),
        },
    )
    .await;

    // The next write triggers a flush after the first write crosses the threshold.
    put_rows(
        &engine,
        hot_region_id,
        Rows {
            schema: hot_schema,
            rows: build_rows_for_key("hot", 2, 2, 0),
        },
    )
    .await;
    listener.wait().await;

    let scanner = engine
        .scanner(hot_region_id, ScanRequest::default())
        .await
        .unwrap();
    assert_eq!(1, scanner.num_files());

    let scanner = engine
        .scanner(normal_region_id, ScanRequest::default())
        .await
        .unwrap();
    assert_eq!(0, scanner.num_files());
    assert_eq!(1, scanner.num_memtables());

    let scanner = engine
        .scanner(idle_region_id, ScanRequest::default())
        .await
        .unwrap();
    assert_eq!(0, scanner.num_files());
    assert_eq!(1, scanner.num_memtables());
}

#[tokio::test]
async fn test_region_write_buffer_stall_does_not_block_other_region() {
    let mut env = TestEnv::new().await;
    let listener = Arc::new(StallListener::default());
    let engine = env
        .create_engine_with(MitoConfig::default(), None, Some(listener.clone()), None)
        .await;

    let stalled_region_id = RegionId::new(1, 1);
    let normal_region_id = RegionId::new(2, 1);
    env.get_schema_metadata_manager()
        .register_region_table_info(
            stalled_region_id.table_id(),
            "stalled_table",
            "test_catalog",
            "test_schema",
            None,
            env.get_kv_backend(),
        )
        .await;
    env.get_schema_metadata_manager()
        .register_region_table_info(
            normal_region_id.table_id(),
            "normal_table",
            "test_catalog",
            "test_schema",
            None,
            env.get_kv_backend(),
        )
        .await;

    let stalled_request = CreateRequestBuilder::new().build();
    let stalled_schema = rows_schema(&stalled_request);
    engine
        .handle_request(stalled_region_id, RegionRequest::Create(stalled_request))
        .await
        .unwrap();

    let normal_request = CreateRequestBuilder::new()
        .table_dir("normal")
        .insert_option(WRITE_BUFFER_SIZE_KEY, "1GiB")
        .build();
    let normal_schema = rows_schema(&normal_request);
    engine
        .handle_request(normal_region_id, RegionRequest::Create(normal_request))
        .await
        .unwrap();

    put_rows(
        &engine,
        stalled_region_id,
        Rows {
            schema: stalled_schema.clone(),
            rows: build_rows_for_key("stalled", 0, 2, 0),
        },
    )
    .await;
    set_write_buffer_size_to_current_usage(&engine, stalled_region_id).await;

    let engine_cloned = engine.clone();
    let stalled_write = tokio::spawn(async move {
        put_rows(
            &engine_cloned,
            stalled_region_id,
            Rows {
                schema: stalled_schema,
                rows: build_rows_for_key("stalled", 2, 2, 0),
            },
        )
        .await;
    });

    listener.wait().await;

    put_rows(
        &engine,
        normal_region_id,
        Rows {
            schema: normal_schema,
            rows: build_rows_for_key("normal", 0, 2, 0),
        },
    )
    .await;

    flush_region(&engine, stalled_region_id, None).await;
    stalled_write.await.unwrap();

    let scanner = engine
        .scanner(normal_region_id, ScanRequest::default())
        .await
        .unwrap();
    assert_eq!(0, scanner.num_files());
    assert_eq!(1, scanner.num_memtables());
}

#[tokio::test]
async fn test_region_write_buffer_does_not_stall_follower_write() {
    let mut env = TestEnv::new().await;
    let engine = env
        .create_engine(MitoConfig {
            default_region_write_buffer_size: ReadableSize(1),
            ..Default::default()
        })
        .await;

    let region_id = RegionId::new(1, 1);
    let request = CreateRequestBuilder::new().build();
    let schema = rows_schema(&request);
    engine
        .handle_request(region_id, RegionRequest::Create(request))
        .await
        .unwrap();

    put_rows(
        &engine,
        region_id,
        Rows {
            schema: schema.clone(),
            rows: build_rows_for_key("follower", 0, 2, 0),
        },
    )
    .await;

    engine
        .set_region_role(region_id, RegionRole::Follower)
        .unwrap();

    let err = tokio::time::timeout(
        Duration::from_secs(1),
        engine.handle_request(
            region_id,
            RegionRequest::Put(RegionPutRequest {
                skip_wal: false,
                rows: Rows {
                    schema,
                    rows: build_rows_for_key("follower", 2, 4, 0),
                },
                hint: None,
                partition_expr_version: None,
            }),
        ),
    )
    .await
    .expect("write to follower should not remain stalled")
    .unwrap_err();
    assert_matches!(
        err.into_inner().as_any().downcast_ref::<Error>().unwrap(),
        Error::RegionState { .. }
    );
}

#[tokio::test]
async fn test_unrelated_flush_does_not_resume_region_stalled_write() {
    let mut env = TestEnv::new().await;
    let stalled_region_id = RegionId::new(1, 1);
    let normal_region_id = RegionId::new(2, 1);
    let listener = Arc::new(RegionFlushGate::new(stalled_region_id, normal_region_id));
    let engine = env
        .create_engine_with(
            MitoConfig {
                max_background_flushes: 2,
                ..Default::default()
            },
            None,
            Some(listener.clone()),
            None,
        )
        .await;

    env.get_schema_metadata_manager()
        .register_region_table_info(
            stalled_region_id.table_id(),
            "stalled_table",
            "test_catalog",
            "test_schema",
            None,
            env.get_kv_backend(),
        )
        .await;
    env.get_schema_metadata_manager()
        .register_region_table_info(
            normal_region_id.table_id(),
            "normal_table",
            "test_catalog",
            "test_schema",
            None,
            env.get_kv_backend(),
        )
        .await;

    let stalled_request = CreateRequestBuilder::new().build();
    let stalled_schema = rows_schema(&stalled_request);
    engine
        .handle_request(stalled_region_id, RegionRequest::Create(stalled_request))
        .await
        .unwrap();

    let normal_request = CreateRequestBuilder::new()
        .table_dir("normal")
        .insert_option(WRITE_BUFFER_SIZE_KEY, "1GiB")
        .build();
    let normal_schema = rows_schema(&normal_request);
    engine
        .handle_request(normal_region_id, RegionRequest::Create(normal_request))
        .await
        .unwrap();

    put_rows(
        &engine,
        stalled_region_id,
        Rows {
            schema: stalled_schema.clone(),
            rows: build_rows_for_key("stalled", 0, 2, 0),
        },
    )
    .await;
    let flush_guard = listener.flush_gate.write().await;
    set_write_buffer_size_to_current_usage(&engine, stalled_region_id).await;
    put_rows(
        &engine,
        normal_region_id,
        Rows {
            schema: normal_schema,
            rows: build_rows_for_key("normal", 0, 2, 0),
        },
    )
    .await;

    let engine_cloned = engine.clone();
    let mut stalled_write = tokio::spawn(async move {
        put_rows(
            &engine_cloned,
            stalled_region_id,
            Rows {
                schema: stalled_schema,
                rows: build_rows_for_key("stalled", 2, 2, 0),
            },
        )
        .await;
    });

    listener.wait_blocked_flush_started().await;
    flush_region(&engine, normal_region_id, None).await;
    listener.wait_observed_flush_finished().await;

    assert!(
        tokio::time::timeout(Duration::from_secs(1), &mut stalled_write)
            .await
            .is_err(),
        "an unrelated region flush resumed the region-stalled write"
    );

    drop(flush_guard);
    tokio::time::timeout(Duration::from_secs(10), &mut stalled_write)
        .await
        .expect("the stalled write should resume after its region flushes")
        .unwrap();
    stop_after_flush(&engine).await;
}

#[rstest]
#[case::put(false)]
#[case::bulk(true)]
#[tokio::test]
async fn test_edit_rejects_pressure_stalled_write_requeued_by_peer_flush(#[case] bulk: bool) {
    use store_api::storage::FileId;

    use crate::engine::basic_test::build_bulk_insert_request;
    use crate::engine::edit_region_test::{test_region_edit, wait_until_region_is_in_editing};

    let mut env = TestEnv::new().await;
    let region_id = RegionId::new(1, 1);
    let peer_id = RegionId::new(1, 2);
    let gate = Arc::new(RegionFlushGate::new(region_id, peer_id));
    let engine = env
        .create_engine_with(
            MitoConfig {
                num_workers: 1,
                max_background_flushes: 2,
                schedule_compaction_after_edit: false,
                ..Default::default()
            },
            None,
            Some(gate.clone()),
            None,
        )
        .await;
    let create = CreateRequestBuilder::new().build();
    let schema = rows_schema(&create);
    for id in [region_id, peer_id] {
        engine
            .handle_request(id, RegionRequest::Create(create.clone()))
            .await
            .unwrap();
        put_rows(
            &engine,
            id,
            Rows {
                schema: schema.clone(),
                rows: build_rows(0, 128),
            },
        )
        .await;
    }
    let flush_guard = gate.flush_gate.write().await;
    set_write_buffer_size_to_current_usage(&engine, region_id).await;
    let rejected_before = crate::metrics::WRITE_REJECT_TOTAL.get();
    let region = engine.get_region(region_id).unwrap();
    let last_entry_id = region.version_control.current().last_entry_id;
    let request = if bulk {
        RegionRequest::BulkInserts(build_bulk_insert_request(region_id, 1))
    } else {
        RegionRequest::Put(RegionPutRequest {
            rows: Rows {
                schema,
                rows: build_rows(128, 129),
            },
            hint: None,
            skip_wal: false,
            partition_expr_version: None,
        })
    };

    // Hold the region's flush so its write buffer stays full throughout the edit.
    let err = tokio::time::timeout(Duration::from_secs(10), async {
        let mut write = engine.handle_request(region_id, request);
        tokio::select! {
            result = &mut write => panic!("write completed before its flush started: {result:?}"),
            () = gate.wait_blocked_flush_started() => {}
        }
        let guard = region.manifest_ctx.manifest_manager.write().await;
        let editor = engine.clone();
        let edit = tokio::spawn(async move {
            editor
                .edit_region(region_id, test_region_edit(region_id, FileId::random()))
                .await
        });
        wait_until_region_is_in_editing(&region).await;
        assert_eq!(1, engine.stalling_count(region_id));

        // The shared worker reports flush success after retrying the stalled queue.
        flush_region(&engine, peer_id, None).await;
        gate.wait_observed_flush_finished().await;
        assert!(
            write.as_mut().now_or_never().is_none(),
            "the peer flush settled the write while the edit was still blocked"
        );
        // The worker can also be processing its own notification and requeuing the write.
        crate::engine::object_store_wal_test::wait_until(|| engine.stalling_count(region_id) == 1)
            .await;

        drop(guard);
        edit.await.unwrap().unwrap();
        write.await.unwrap_err()
    })
    .await
    .expect("edit completion should settle the write before its region flushes");
    assert_eq!(err.retry_hint(), RetryHint::Retryable);
    assert_matches!(
        err.into_inner().as_any().downcast_ref::<Error>().unwrap(),
        Error::RejectWrite { .. }
    );
    assert_eq!(
        last_entry_id,
        region.version_control.current().last_entry_id
    );
    assert_eq!(0, engine.stalling_count(region_id));
    assert!(crate::metrics::WRITE_REJECT_TOTAL.get() > rejected_before);
    drop(flush_guard);
    stop_after_flush(&engine).await;
}

#[tokio::test]
async fn test_region_write_buffer_rejects_only_full_region_queue() {
    let mut env = TestEnv::new().await;
    let hot_region_id = RegionId::new(1, 1);
    let normal_region_id = RegionId::new(2, 1);
    let listener = Arc::new(RegionFlushGate::new(hot_region_id, hot_region_id));
    let engine = env
        .create_engine_with(
            MitoConfig {
                max_background_flushes: 2,
                ..Default::default()
            },
            None,
            Some(listener.clone()),
            None,
        )
        .await;

    env.get_schema_metadata_manager()
        .register_region_table_info(
            hot_region_id.table_id(),
            "hot_table",
            "test_catalog",
            "test_schema",
            None,
            env.get_kv_backend(),
        )
        .await;
    env.get_schema_metadata_manager()
        .register_region_table_info(
            normal_region_id.table_id(),
            "normal_table",
            "test_catalog",
            "test_schema",
            None,
            env.get_kv_backend(),
        )
        .await;

    let hot_request = CreateRequestBuilder::new().build();
    let hot_schema = rows_schema(&hot_request);
    engine
        .handle_request(hot_region_id, RegionRequest::Create(hot_request))
        .await
        .unwrap();
    let normal_request = CreateRequestBuilder::new().table_dir("normal").build();
    let normal_schema = rows_schema(&normal_request);
    engine
        .handle_request(normal_region_id, RegionRequest::Create(normal_request))
        .await
        .unwrap();

    put_rows(
        &engine,
        hot_region_id,
        Rows {
            schema: hot_schema.clone(),
            rows: build_rows_for_key("hot", 0, 2, 0),
        },
    )
    .await;
    let flush_guard = listener.flush_gate.write().await;
    set_write_buffer_size_to_current_usage(&engine, hot_region_id).await;

    let engine_cloned = engine.clone();
    let stalled_schema = hot_schema.clone();
    let stalled_write = tokio::spawn(async move {
        engine_cloned
            .handle_request(
                hot_region_id,
                RegionRequest::Put(RegionPutRequest {
                    skip_wal: false,
                    rows: Rows {
                        schema: stalled_schema,
                        rows: build_rows_for_key("hot", 2, 1026, 2),
                    },
                    hint: None,
                    partition_expr_version: None,
                }),
            )
            .await
    });

    listener.wait_blocked_flush_started().await;

    put_rows(
        &engine,
        normal_region_id,
        Rows {
            schema: normal_schema,
            rows: build_rows_for_key("normal", 0, 2, 0),
        },
    )
    .await;

    drop(flush_guard);
    listener.wait_observed_flush_finished().await;

    let err = tokio::time::timeout(Duration::from_secs(1), stalled_write)
        .await
        .expect("the stalled queue should be rejected at the region hard limit")
        .unwrap()
        .unwrap_err();
    assert_eq!(err.retry_hint(), RetryHint::Retryable);
    assert_matches!(
        err.into_inner().as_any().downcast_ref::<Error>().unwrap(),
        Error::RejectWrite { .. }
    );
    stop_after_flush(&engine).await;
}

#[tokio::test]
async fn test_region_write_buffer_rejects_queued_write_while_engine_stalls() {
    let mut env = TestEnv::new().await;
    let manager = Arc::new(MockWriteBufferManager::default());
    let listener = Arc::new(StallAndFlushListener::default());
    let engine = env
        .create_engine_with(
            MitoConfig {
                num_workers: 1,
                default_region_write_buffer_size: ReadableSize(64 * 1024),
                ..Default::default()
            },
            Some(manager.clone()),
            Some(listener.clone()),
            None,
        )
        .await;

    let a = RegionId::new(1, 0);
    let b = RegionId::new(1, 1);
    let wakeup = RegionId::new(1, 2);
    env.get_schema_metadata_manager()
        .register_region_table_info(
            a.table_id(),
            "test_table",
            "test_catalog",
            "test_schema",
            None,
            env.get_kv_backend(),
        )
        .await;
    let request = CreateRequestBuilder::new().build();
    let schema = rows_schema(&request);
    let put = |count: usize| RegionPutRequest {
        rows: Rows {
            schema: schema.clone(),
            rows: build_rows_for_key("queued", 1, count + 1, 1),
        },
        hint: None,
        skip_wal: false,
        partition_expr_version: None,
    };
    // Each manual flush needs a nonempty memtable to trigger a retry.
    for id in [a, b, wakeup] {
        engine
            .handle_request(id, RegionRequest::Create(request.clone()))
            .await
            .unwrap();
        put_rows(&engine, id, put(1).rows).await;
    }

    manager.set_should_stall(true);
    let mut pending = None;
    // Swap the full and waiting regions so the test doesn't assume which key is visited first.
    // The large write alone exceeds the region's 128 KiB hard limit even after its flush.
    for (full, waiting) in [(a, b), (b, a)] {
        let mut responses = Arc::new(engine.clone())
            .handle_batch_put_requests(vec![(full, put(8192)), (waiting, put(1))]);
        let (_, mut small) = responses.pop().unwrap();
        let (_, large) = responses.pop().unwrap();
        tokio::time::timeout(Duration::from_secs(5), listener.wait_stall())
            .await
            .expect("both regions should stall in the same batch");
        flush_region(&engine, full, None).await;
        tokio::time::timeout(Duration::from_secs(5), listener.wait_flush())
            .await
            .expect("the worker should finish retrying the stalled queue");

        // The second round must reject the first round's small write as well.
        for response in std::iter::once(large).chain(pending) {
            let err = response
                .now_or_never()
                .expect("the region hard limit should reject all its queued writes")
                .unwrap_err();
            assert_eq!(err.retry_hint(), RetryHint::Retryable);
            assert_matches!(
                err.into_inner().as_any().downcast_ref::<Error>().unwrap(),
                Error::RejectWrite { .. }
            );
        }
        assert!(small.as_mut().now_or_never().is_none());
        assert_eq!(1, engine.stalling_count(waiting));
        pending = Some(small);
    }

    manager.set_should_stall(false);
    flush_region(&engine, wakeup, None).await;
    let output = tokio::time::timeout(Duration::from_secs(5), pending.unwrap())
        .await
        .expect("the remaining write should resume once global pressure clears")
        .unwrap();
    assert_eq!(1, output.affected_rows);
    assert_eq!(0, engine.stalling_count(a));
}

/// A flush on another worker releases the buffer this worker stalled on, so it must recheck the
/// region limits then even while the engine is still over its global limit. That release is the
/// last event a region over its own hard limit gets before the queue waits for pressure that no
/// other path reports to this worker.
#[tokio::test]
async fn test_peer_flush_rechecks_region_hard_limit_under_global_stall() {
    use crate::engine::object_store_wal_test::wait_until;

    let mut env = TestEnv::new().await;
    let manager = Arc::new(MockWriteBufferManager::default());
    // These region IDs are routed to different workers when num_workers is 2.
    let queued = RegionId::new(1, 1);
    let flushing = RegionId::new(1, 2);
    let engine = env
        .create_engine_with(
            MitoConfig {
                num_workers: 2,
                // The queued write alone exceeds twice this region limit.
                default_region_write_buffer_size: ReadableSize(64 * 1024),
                ..Default::default()
            },
            Some(manager.clone()),
            None,
            None,
        )
        .await;

    let mut schemas = Vec::new();
    for (region_id, table_dir) in [(queued, "queued"), (flushing, "flushing")] {
        let request = CreateRequestBuilder::new().table_dir(table_dir).build();
        let schema = rows_schema(&request);
        engine
            .handle_request(region_id, RegionRequest::Create(request))
            .await
            .unwrap();
        // Both regions need rows: the peer flush reports its release only after flushing one,
        // and the queued region keeps a memtable that must not flush while it holds the queue.
        put_rows(
            &engine,
            region_id,
            Rows {
                schema: schema.clone(),
                rows: build_rows_for_key("seed", 0, 1, 0),
            },
        )
        .await;
        schemas.push((region_id, schema));
    }
    let queued_schema = schemas
        .into_iter()
        .find_map(|(region_id, schema)| (region_id == queued).then_some(schema))
        .unwrap();

    // The engine is over its global limit but below the rejection threshold there, so the write
    // waits in the queue with its own region still the only limit it can exceed.
    manager.set_should_stall(true);
    let writer = engine.clone();
    let mut stalled = tokio::spawn(async move {
        writer
            .handle_request(
                queued,
                RegionRequest::Put(RegionPutRequest {
                    rows: Rows {
                        schema: queued_schema,
                        rows: build_rows_for_key("queued", 1, 8193, 1),
                    },
                    hint: None,
                    skip_wal: false,
                    partition_expr_version: None,
                }),
            )
            .await
    });
    wait_until(|| engine.stalling_count(queued) == 1).await;

    flush_region(&engine, flushing, None).await;

    let err = tokio::time::timeout(Duration::from_secs(5), &mut stalled)
        .await
        .expect("the peer flush should recheck the queued region's hard limit")
        .unwrap()
        .unwrap_err();
    assert_eq!(err.retry_hint(), RetryHint::Retryable);
    assert_matches!(
        err.into_inner().as_any().downcast_ref::<Error>().unwrap(),
        Error::RejectWrite { .. }
    );
    assert_eq!(0, engine.stalling_count(queued));
    engine.stop().await.unwrap();
}

#[tokio::test]
async fn test_flush_empty() {
    test_flush_empty_with_format(false).await;
    test_flush_empty_with_format(true).await;
}

async fn test_flush_empty_with_format(flat_format: bool) {
    let mut env = TestEnv::new().await;
    let write_buffer_manager = Arc::new(MockWriteBufferManager::default());
    let engine = env
        .create_engine_with(
            MitoConfig {
                default_flat_format: flat_format,
                ..Default::default()
            },
            Some(write_buffer_manager.clone()),
            None,
            None,
        )
        .await;

    let region_id = RegionId::new(1, 1);
    env.get_schema_metadata_manager()
        .register_region_table_info(
            region_id.table_id(),
            "test_table",
            "test_catalog",
            "test_schema",
            None,
            env.get_kv_backend(),
        )
        .await;
    let request = CreateRequestBuilder::new().build();

    engine
        .handle_request(region_id, RegionRequest::Create(request))
        .await
        .unwrap();

    flush_region(&engine, region_id, None).await;

    let request = ScanRequest::default();
    let scanner = engine.scanner(region_id, request).await.unwrap();
    assert_eq!(0, scanner.num_memtables());
    assert_eq!(0, scanner.num_files());
    let stream = scanner.scan().await.unwrap();
    let batches = RecordBatches::try_collect(stream).await.unwrap();
    let expected = "\
+-------+---------+----+
| tag_0 | field_0 | ts |
+-------+---------+----+
+-------+---------+----+";
    assert_eq!(expected, batches.pretty_print().unwrap());
}

#[apply(multiple_log_store_factories)]
async fn test_flush_reopen_region(factory: Option<LogStoreFactory>) {
    use std::collections::HashMap;

    common_telemetry::init_default_ut_logging();
    let Some(factory) = factory else {
        return;
    };

    let mut env = TestEnv::new().await.with_log_store_factory(factory.clone());
    let engine = env.create_engine(MitoConfig::default()).await;
    let region_id = RegionId::new(1, 1);
    env.get_schema_metadata_manager()
        .register_region_table_info(
            region_id.table_id(),
            "test_table",
            "test_catalog",
            "test_schema",
            None,
            env.get_kv_backend(),
        )
        .await;

    let topic = prepare_test_for_kafka_log_store(&factory).await;
    let request = CreateRequestBuilder::new()
        .kafka_topic(topic.clone())
        .build();
    let table_dir = request.table_dir.clone();

    let column_schemas = rows_schema(&request);
    engine
        .handle_request(region_id, RegionRequest::Create(request))
        .await
        .unwrap();

    let rows = Rows {
        schema: column_schemas.clone(),
        rows: build_rows_for_key("a", 0, 3, 0),
    };
    put_rows(&engine, region_id, rows).await;

    flush_region(&engine, region_id, None).await;
    let check_region = || {
        let region = engine.get_region(region_id).unwrap();
        let version_data = region.version_control.current();
        assert_eq!(1, version_data.last_entry_id);
        assert_eq!(3, version_data.committed_sequence);
        assert_eq!(1, version_data.version.flushed_entry_id);
        assert_eq!(3, version_data.version.flushed_sequence);
    };
    check_region();

    let mut options = HashMap::new();
    if let Some(topic) = &topic {
        options.insert(
            WAL_OPTIONS_KEY.to_string(),
            serde_json::to_string(&WalOptions::Kafka(KafkaWalOptions::new(topic.clone()))).unwrap(),
        );
    };
    reopen_region(&engine, region_id, table_dir, true, options).await;
    check_region();

    // Puts again.
    let rows = Rows {
        schema: column_schemas.clone(),
        rows: build_rows_for_key("a", 0, 2, 10),
    };
    put_rows(&engine, region_id, rows).await;
    let region = engine.get_region(region_id).unwrap();
    let version_data = region.version_control.current();
    assert_eq!(2, version_data.last_entry_id);
    assert_eq!(5, version_data.committed_sequence);
}

#[apply(single_kafka_log_store_factory)]
async fn test_skip_remote_wal_replay_sets_topic_latest_entry_id(factory: Option<LogStoreFactory>) {
    common_telemetry::init_default_ut_logging();
    let Some(factory) = factory else {
        return;
    };

    let mut env = TestEnv::new().await.with_log_store_factory(factory.clone());
    let engine = env.create_engine(MitoConfig::default()).await;
    let region_id = RegionId::new(1, 1);
    env.get_schema_metadata_manager()
        .register_region_table_info(
            region_id.table_id(),
            "test_table",
            "test_catalog",
            "test_schema",
            None,
            env.get_kv_backend(),
        )
        .await;

    let topic = prepare_test_for_kafka_log_store(&factory).await;
    let request = CreateRequestBuilder::new()
        .kafka_topic(topic.clone())
        .build();
    let table_dir = request.table_dir.clone();
    let column_schemas = rows_schema(&request);
    let options = kafka_wal_options(&topic);

    engine
        .handle_request(region_id, RegionRequest::Create(request))
        .await
        .unwrap();

    let rows = Rows {
        schema: column_schemas,
        rows: build_rows_for_key("a", 0, 2, 0),
    };
    put_rows(&engine, region_id, rows).await;
    flush_region(&engine, region_id, None).await;
    // The empty flush updates `topic_latest_entry_id` from KafkaLogStore's topic stats.
    flush_region(&engine, region_id, None).await;

    let region = engine.get_region(region_id).unwrap();
    assert_eq!(1, region.topic_latest_entry_id.load(Ordering::Relaxed));

    engine
        .handle_request(
            region_id,
            RegionRequest::Close(RegionCloseRequest::default()),
        )
        .await
        .unwrap();

    engine
        .handle_request(
            region_id,
            RegionRequest::Open(RegionOpenRequest {
                engine: String::new(),
                table_dir,
                path_type: PathType::Bare,
                options,
                skip_wal_replay: true,
                checkpoint: Some(ReplayCheckpoint {
                    entry_id: 1,
                    metadata_entry_id: None,
                }),
                requirements: Default::default(),
            }),
        )
        .await
        .unwrap();

    let region = engine.get_region(region_id).unwrap();
    assert_eq!(1, region.topic_latest_entry_id.load(Ordering::Relaxed));
}

#[apply(single_kafka_log_store_factory)]
async fn test_remote_wal_open_with_replayed_memtable_sets_topic_latest_entry_id(
    factory: Option<LogStoreFactory>,
) {
    common_telemetry::init_default_ut_logging();
    let Some(factory) = factory else {
        return;
    };

    let mut env = TestEnv::new().await.with_log_store_factory(factory.clone());
    let engine = env.create_engine(MitoConfig::default()).await;
    let region_id = RegionId::new(1, 1);
    env.get_schema_metadata_manager()
        .register_region_table_info(
            region_id.table_id(),
            "test_table",
            "test_catalog",
            "test_schema",
            None,
            env.get_kv_backend(),
        )
        .await;

    let topic = prepare_test_for_kafka_log_store(&factory).await;
    let request = CreateRequestBuilder::new()
        .kafka_topic(topic.clone())
        .build();
    let table_dir = request.table_dir.clone();
    let column_schemas = rows_schema(&request);
    let options = kafka_wal_options(&topic);

    engine
        .handle_request(region_id, RegionRequest::Create(request))
        .await
        .unwrap();
    let rows = Rows {
        schema: column_schemas.clone(),
        rows: build_rows_for_key("a", 0, 2, 0),
    };
    put_rows(&engine, region_id, rows).await;
    flush_region(&engine, region_id, None).await;

    let rows = Rows {
        schema: column_schemas,
        rows: build_rows_for_key("b", 0, 2, 0),
    };
    put_rows(&engine, region_id, rows).await;

    let engine = env.reopen_engine(engine, MitoConfig::default()).await;
    engine
        .handle_request(
            region_id,
            RegionRequest::Open(RegionOpenRequest {
                engine: String::new(),
                table_dir,
                path_type: PathType::Bare,
                options,
                skip_wal_replay: false,
                checkpoint: None,
                requirements: Default::default(),
            }),
        )
        .await
        .unwrap();

    let region = engine.get_region(region_id).unwrap();
    assert_eq!(1, region.version().flushed_entry_id);
    assert!(!region.version().memtables.is_empty());
    assert_eq!(1, region.topic_latest_entry_id.load(Ordering::Relaxed));
}

#[apply(single_kafka_log_store_factory)]
async fn test_remote_wal_open_without_replayed_memtable_sets_topic_latest_entry_id(
    factory: Option<LogStoreFactory>,
) {
    common_telemetry::init_default_ut_logging();
    let Some(factory) = factory else {
        return;
    };

    let mut env = TestEnv::new().await.with_log_store_factory(factory.clone());
    let engine = env.create_engine(MitoConfig::default()).await;
    let region_id = RegionId::new(1, 1);
    env.get_schema_metadata_manager()
        .register_region_table_info(
            region_id.table_id(),
            "test_table",
            "test_catalog",
            "test_schema",
            None,
            env.get_kv_backend(),
        )
        .await;

    let topic = prepare_test_for_kafka_log_store(&factory).await;
    let request = CreateRequestBuilder::new()
        .kafka_topic(topic.clone())
        .build();
    let table_dir = request.table_dir.clone();
    let column_schemas = rows_schema(&request);
    let options = kafka_wal_options(&topic);

    engine
        .handle_request(region_id, RegionRequest::Create(request))
        .await
        .unwrap();
    let rows = Rows {
        schema: column_schemas,
        rows: build_rows_for_key("a", 0, 2, 0),
    };
    put_rows(&engine, region_id, rows).await;
    flush_region(&engine, region_id, None).await;
    // The empty flush updates `topic_latest_entry_id` from KafkaLogStore's topic stats.
    flush_region(&engine, region_id, None).await;
    engine
        .handle_request(
            region_id,
            RegionRequest::Close(RegionCloseRequest::default()),
        )
        .await
        .unwrap();

    engine
        .handle_request(
            region_id,
            RegionRequest::Open(RegionOpenRequest {
                engine: String::new(),
                table_dir,
                path_type: PathType::Bare,
                options,
                skip_wal_replay: false,
                checkpoint: None,
                requirements: Default::default(),
            }),
        )
        .await
        .unwrap();

    let region = engine.get_region(region_id).unwrap();
    assert!(region.version().memtables.is_empty());
    assert_eq!(1, region.topic_latest_entry_id.load(Ordering::Relaxed));
}

fn kafka_wal_options(topic: &Option<String>) -> HashMap<String, String> {
    topic
        .as_ref()
        .map(|topic| {
            HashMap::from([(
                WAL_OPTIONS_KEY.to_string(),
                serde_json::to_string(&WalOptions::Kafka(KafkaWalOptions::new(topic.clone())))
                    .unwrap(),
            )])
        })
        .unwrap_or_default()
}

#[tokio::test]
async fn test_auto_flush_engine() {
    test_auto_flush_engine_with_format(false).await;
    test_auto_flush_engine_with_format(true).await;
}

async fn test_auto_flush_engine_with_format(flat_format: bool) {
    let mut env = TestEnv::new().await;
    let write_buffer_manager = Arc::new(MockWriteBufferManager::default());
    let listener = Arc::new(FlushListener::default());
    let now = current_time_millis();
    let time_provider = Arc::new(MockTimeProvider::new(now));
    let engine = env
        .create_engine_with_time(
            MitoConfig {
                auto_flush_interval: Duration::from_secs(60 * 5),
                default_flat_format: flat_format,
                ..Default::default()
            },
            Some(write_buffer_manager.clone()),
            Some(listener.clone()),
            time_provider.clone(),
        )
        .await;
    let region_id = RegionId::new(1, 1);
    env.get_schema_metadata_manager()
        .register_region_table_info(
            region_id.table_id(),
            "test_table",
            "test_catalog",
            "test_schema",
            None,
            env.get_kv_backend(),
        )
        .await;

    let request = CreateRequestBuilder::new().build();

    let column_schemas = rows_schema(&request);
    engine
        .handle_request(region_id, RegionRequest::Create(request))
        .await
        .unwrap();

    // Prepares rows for flush.
    let rows = Rows {
        schema: column_schemas.clone(),
        rows: build_rows_for_key("a", 0, 2, 0),
    };
    put_rows(&engine, region_id, rows).await;

    // Sets current time to now + auto_flush_interval * 2.
    time_provider.set_now(now + (60 * 5 * 2) * 1000);
    // Sets elapsed time to MAX_INITIAL_CHECK_DELAY_SECS + 1.
    time_provider.set_elapsed((MAX_INITIAL_CHECK_DELAY_SECS as i64 + 1) * 1000);

    // Wait until flush is finished.
    tokio::time::timeout(Duration::from_secs(3), listener.wait())
        .await
        .unwrap();

    let request = ScanRequest::default();
    let scanner = engine.scanner(region_id, request).await.unwrap();
    assert_eq!(0, scanner.num_memtables());
    assert_eq!(1, scanner.num_files());
    let stream = scanner.scan().await.unwrap();
    let batches = RecordBatches::try_collect(stream).await.unwrap();
    let expected = "\
+-------+---------+---------------------+
| tag_0 | field_0 | ts                  |
+-------+---------+---------------------+
| a     | 0.0     | 1970-01-01T00:00:00 |
| a     | 1.0     | 1970-01-01T00:00:01 |
+-------+---------+---------------------+";
    assert_eq!(expected, batches.pretty_print().unwrap());
}

#[tokio::test]
async fn test_flush_workers() {
    test_flush_workers_with_format(false).await;
    test_flush_workers_with_format(true).await;
}

async fn test_flush_workers_with_format(flat_format: bool) {
    common_telemetry::init_default_ut_logging();
    let mut env = TestEnv::new().await;
    let write_buffer_manager = Arc::new(MockWriteBufferManager::default());
    let listener = Arc::new(FlushListener::default());
    let engine = env
        .create_engine_with(
            MitoConfig {
                num_workers: 2,
                default_flat_format: flat_format,
                ..Default::default()
            },
            Some(write_buffer_manager.clone()),
            Some(listener.clone()),
            None,
        )
        .await;

    let region_id0 = RegionId::new(1, 0);
    let region_id1 = RegionId::new(1, 1);
    env.get_schema_metadata_manager()
        .register_region_table_info(
            region_id0.table_id(),
            "test_table",
            "test_catalog",
            "test_schema",
            None,
            env.get_kv_backend(),
        )
        .await;

    let request = CreateRequestBuilder::new().table_dir("r0").build();
    let column_schemas = rows_schema(&request);
    engine
        .handle_request(region_id0, RegionRequest::Create(request))
        .await
        .unwrap();
    let request = CreateRequestBuilder::new().table_dir("r1").build();
    engine
        .handle_request(region_id1, RegionRequest::Create(request.clone()))
        .await
        .unwrap();

    // Prepares rows for flush.
    let rows = Rows {
        schema: column_schemas.clone(),
        rows: build_rows_for_key("a", 0, 2, 0),
    };
    put_rows(&engine, region_id0, rows.clone()).await;
    put_rows(&engine, region_id1, rows).await;

    write_buffer_manager.set_should_flush(true);

    // Writes to the mutable memtable and triggers flush for region 0.
    let rows = Rows {
        schema: column_schemas.clone(),
        rows: build_rows_for_key("b", 0, 2, 0),
    };
    put_rows(&engine, region_id0, rows).await;

    // Waits until flush is finished.
    while listener.success_count() < 3 {
        listener.wait().await;
    }

    // Scans region 1.
    let request = ScanRequest::default();
    let scanner = engine.scanner(region_id1, request).await.unwrap();
    assert_eq!(0, scanner.num_memtables());
    assert_eq!(1, scanner.num_files());
    let stream = scanner.scan().await.unwrap();
    let batches = RecordBatches::try_collect(stream).await.unwrap();
    let expected = "\
+-------+---------+---------------------+
| tag_0 | field_0 | ts                  |
+-------+---------+---------------------+
| a     | 0.0     | 1970-01-01T00:00:00 |
| a     | 1.0     | 1970-01-01T00:00:01 |
+-------+---------+---------------------+";
    assert_eq!(expected, batches.pretty_print().unwrap());
}

#[apply(single_kafka_log_store_factory)]
async fn test_update_topic_latest_entry_id(factory: Option<LogStoreFactory>) {
    common_telemetry::init_default_ut_logging();
    let Some(factory) = factory else {
        return;
    };
    let write_buffer_manager = Arc::new(MockWriteBufferManager::default());
    let listener = Arc::new(FlushListener::default());

    let mut env = TestEnv::new().await.with_log_store_factory(factory.clone());
    let engine = env
        .create_engine_with(
            MitoConfig::default(),
            Some(write_buffer_manager.clone()),
            Some(listener.clone()),
            None,
        )
        .await;
    let region_id = RegionId::new(1, 1);
    env.get_schema_metadata_manager()
        .register_region_table_info(
            region_id.table_id(),
            "test_table",
            "test_catalog",
            "test_schema",
            None,
            env.get_kv_backend(),
        )
        .await;

    let topic = prepare_test_for_kafka_log_store(&factory).await;
    let request = CreateRequestBuilder::new()
        .kafka_topic(topic.clone())
        .build();
    let column_schemas = rows_schema(&request);
    engine
        .handle_request(region_id, RegionRequest::Create(request.clone()))
        .await
        .unwrap();

    let region = engine.get_region(region_id).unwrap();
    assert_eq!(region.topic_latest_entry_id.load(Ordering::Relaxed), 0);

    let rows = Rows {
        schema: column_schemas.clone(),
        rows: build_rows_for_key("a", 0, 2, 0),
    };
    put_rows(&engine, region_id, rows.clone()).await;

    let request = RegionFlushRequest::default();
    engine
        .handle_request(region_id, RegionRequest::Flush(request.clone()))
        .await
        .unwrap();
    // Wait until flush is finished.
    listener.wait().await;
    assert_eq!(region.topic_latest_entry_id.load(Ordering::Relaxed), 1);

    engine
        .handle_request(region_id, RegionRequest::Flush(request.clone()))
        .await
        .unwrap();
    assert_eq!(region.topic_latest_entry_id.load(Ordering::Relaxed), 1);
}

#[derive(Debug)]
pub(super) struct MockRegionHook {
    pub(super) sst_written_count: AtomicUsize,
    pub(super) manifest_updated_count: AtomicUsize,
    pub(super) opened_count: AtomicUsize,
    pub(super) closed_count: AtomicUsize,
    pub(super) dropped_count: AtomicUsize,
    pub(super) files_removed_count: AtomicUsize,
    pub(super) gc_count: AtomicUsize,
    pub(super) last_gc_is_region_dropped: AtomicBool,
    pub(super) last_gc_full_file_listing: AtomicBool,
    /// When set, `on_region_gc` returns `Err` (after recording the call), to
    /// exercise the callers' retry/propagation behavior.
    pub(super) gc_should_fail: AtomicBool,
    notify: Notify,
    dropped_notify: Notify,
    files_removed_notify: Notify,
}

impl MockRegionHook {
    pub(super) fn new() -> Self {
        Self {
            sst_written_count: AtomicUsize::new(0),
            manifest_updated_count: AtomicUsize::new(0),
            opened_count: AtomicUsize::new(0),
            closed_count: AtomicUsize::new(0),
            dropped_count: AtomicUsize::new(0),
            files_removed_count: AtomicUsize::new(0),
            gc_count: AtomicUsize::new(0),
            last_gc_is_region_dropped: AtomicBool::new(false),
            last_gc_full_file_listing: AtomicBool::new(false),
            gc_should_fail: AtomicBool::new(false),
            notify: Notify::new(),
            dropped_notify: Notify::new(),
            files_removed_notify: Notify::new(),
        }
    }

    async fn wait_for_manifest_update(&self) {
        self.notify.notified().await;
    }

    /// Waits until `on_region_dropped` has fired at least once.
    pub(super) async fn wait_for_dropped(&self) {
        self.dropped_notify.notified().await;
    }

    /// Waits until `on_region_files_removed` has fired at least once.
    pub(super) async fn wait_for_files_removed(&self) {
        self.files_removed_notify.notified().await;
    }
}

#[async_trait]
impl RegionHook for MockRegionHook {
    async fn on_sst_files_written(
        &self,
        region_id: RegionId,
        _region_metadata: &RegionMetadataRef,
        files: &[SstFileInfo<'_>],
    ) {
        self.sst_written_count
            .fetch_add(files.len(), Ordering::Relaxed);
        common_telemetry::info!(
            "MockRegionHook::on_sst_files_written: region={}, files={}",
            region_id,
            files.len(),
        );
        for (i, file) in files.iter().enumerate() {
            common_telemetry::info!(
                "  file[{}]: file_id={}, num_rows={}, num_series={}, file_size={}",
                i,
                file.sst_info_ref.file_id,
                file.sst_info_ref.num_rows,
                file.sst_info_ref.num_series,
                file.sst_info_ref.file_size,
            );
        }
    }

    async fn on_manifest_updated(
        &self,
        region_id: RegionId,
        action_list: &RegionMetaActionList,
        manifest_version: ManifestVersion,
    ) {
        self.manifest_updated_count.fetch_add(1, Ordering::Relaxed);
        // Count files added across all Edit actions.
        let files_added: usize = action_list
            .actions
            .iter()
            .map(|action| match action {
                crate::manifest::action::RegionMetaAction::Edit(edit) => edit.files_to_add.len(),
                _ => 0,
            })
            .sum();
        common_telemetry::info!(
            "MockRegionHook::on_manifest_updated: region={}, manifest_version={}, files_added={}",
            region_id,
            manifest_version,
            files_added,
        );
        self.notify.notify_one();
    }

    async fn on_region_opened(&self, region_id: RegionId, _region_metadata: &RegionMetadataRef) {
        self.opened_count.fetch_add(1, Ordering::Relaxed);
        common_telemetry::info!("MockRegionHook::on_region_opened: region={}", region_id);
    }

    async fn on_region_closed(&self, region_id: RegionId, _region_metadata: &RegionMetadataRef) {
        self.closed_count.fetch_add(1, Ordering::Relaxed);
        common_telemetry::info!("MockRegionHook::on_region_closed: region={}", region_id);
    }

    async fn on_region_dropped(&self, region_id: RegionId, _region_metadata: &RegionMetadataRef) {
        self.dropped_count.fetch_add(1, Ordering::Relaxed);
        common_telemetry::info!("MockRegionHook::on_region_dropped: region={}", region_id);
        self.dropped_notify.notify_one();
    }

    async fn on_region_files_removed(
        &self,
        region_id: RegionId,
        _region_metadata: &RegionMetadataRef,
    ) {
        self.files_removed_count.fetch_add(1, Ordering::Relaxed);
        common_telemetry::info!(
            "MockRegionHook::on_region_files_removed: region={}",
            region_id
        );
        self.files_removed_notify.notify_one();
    }

    async fn on_region_gc(
        &self,
        region_id: RegionId,
        _region_metadata: Option<&RegionMetadataRef>,
        _access_layer: &AccessLayerRef,
        info: &RegionGcInfo<'_>,
    ) -> Result<(), Error> {
        self.gc_count.fetch_add(1, Ordering::Relaxed);
        self.last_gc_is_region_dropped
            .store(info.is_region_dropped, Ordering::Relaxed);
        self.last_gc_full_file_listing
            .store(info.full_file_listing, Ordering::Relaxed);
        common_telemetry::info!(
            "MockRegionHook::on_region_gc: region={}, is_region_dropped={}, full_file_listing={}",
            region_id,
            info.is_region_dropped,
            info.full_file_listing
        );
        if self.gc_should_fail.load(Ordering::Relaxed) {
            return crate::error::UnexpectedSnafu {
                reason: "simulated offline-cleanup hook failure".to_string(),
            }
            .fail();
        }
        Ok(())
    }
}

#[tokio::test]
async fn test_region_hook() {
    common_telemetry::init_default_ut_logging();
    let mut env = TestEnv::new().await;

    let hook = Arc::new(MockRegionHook::new());
    let plugins = Plugins::new();
    plugins.insert(hook.clone() as RegionHookRef);

    let engine = env
        .create_engine_with_plugins(MitoConfig::default(), plugins)
        .await;

    let region_id = RegionId::new(1, 1);
    let request = CreateRequestBuilder::new().build();
    let column_schemas = rows_schema(&request);
    engine
        .handle_request(region_id, RegionRequest::Create(request))
        .await
        .unwrap();

    let rows = Rows {
        schema: column_schemas.clone(),
        rows: build_rows_for_key("a", 0, 10, 0),
    };
    put_rows(&engine, region_id, rows).await;

    let rows2 = Rows {
        schema: column_schemas.clone(),
        rows: build_rows_for_key("b", 0, 10, 0),
    };
    put_rows(&engine, region_id, rows2).await;

    flush_region(&engine, region_id, None).await;

    hook.wait_for_manifest_update().await;

    let sst_count = hook.sst_written_count.load(Ordering::Relaxed);
    let manifest_count = hook.manifest_updated_count.load(Ordering::Relaxed);

    assert!(
        sst_count > 0,
        "Expected at least 1 SST file, got {sst_count}"
    );
    assert_eq!(
        manifest_count, 1,
        "Expected exactly 1 manifest update, got {manifest_count}"
    );

    common_telemetry::info!(
        "test_region_hook passed: sst_count={}, manifest_count={}",
        sst_count,
        manifest_count,
    );
}

/// Explicitly finish a merge instead of sleeping for the background dispatcher.
fn compact_bulk_memtables(engine: &MitoEngine, region_id: RegionId) {
    let version = engine.get_region(region_id).unwrap().version();
    for memtable in version.memtables.list_memtables() {
        memtable.compact(false).unwrap();
    }
}

async fn scan_bulk_test_keys(engine: &MitoEngine, region_id: RegionId) -> String {
    let mut schema = None;
    let mut batches = Vec::new();
    for key in ["deleted", "k"] {
        let request = ScanRequest {
            filters: vec![col("tag_0").eq(lit(key))],
            ..Default::default()
        };
        let stream = engine.scan_to_stream(region_id, request).await.unwrap();
        schema = Some(stream.schema());
        batches.extend(RecordBatches::try_collect(stream).await.unwrap().take());
    }
    RecordBatches::try_new(schema.unwrap(), batches)
        .unwrap()
        .pretty_print()
        .unwrap()
}

#[rstest]
#[tokio::test]
async fn test_bulk_flush_keeps_newer_version(#[values(false, true)] delete_newer: bool) {
    let mut env = TestEnv::new().await;
    let config = MitoConfig {
        default_flat_format: true,
        min_compaction_interval: Duration::from_secs(3600),
        ..Default::default()
    };
    let engine = env.create_engine(config.clone()).await;
    let region_id = RegionId::new(1, 1);
    let request = CreateRequestBuilder::new()
        .insert_option("memtable.type", "bulk")
        .insert_option("memtable.bulk.merge_threshold", "2")
        .insert_option("memtable.bulk.encode_row_threshold", "1")
        .build();
    let schema = rows_schema(&request);
    let delete_schema = delete_rows_schema(&request);
    engine
        .handle_request(region_id, RegionRequest::Create(request.clone()))
        .await
        .unwrap();
    put_rows(
        &engine,
        region_id,
        Rows {
            schema: schema.clone(),
            rows: build_rows_for_key("k", 1, 2, 1),
        },
    )
    .await;
    put_rows(
        &engine,
        region_id,
        Rows {
            schema: schema.clone(),
            rows: build_rows_for_key("a", 0, 1024, 0),
        },
    )
    .await;
    if delete_newer {
        let mut rows = build_delete_rows_for_key("b", 0, 1023);
        rows.extend(build_delete_rows_for_key("k", 1, 2));
        delete_rows(
            &engine,
            region_id,
            Rows {
                schema: delete_schema,
                rows,
            },
        )
        .await;
    } else {
        let mut rows = build_rows_for_key("b", 0, 1023, 0);
        rows.extend(build_rows_for_key("k", 1, 2, 2));
        put_rows(
            &engine,
            region_id,
            Rows {
                schema: schema.clone(),
                rows,
            },
        )
        .await;
    }
    compact_bulk_memtables(&engine, region_id);
    // Previously this advanced the old unordered row above the newer encoded row.
    put_rows(
        &engine,
        region_id,
        Rows {
            schema,
            rows: build_rows_for_key("c", 0, 1, 0),
        },
    )
    .await;
    let expected = if delete_newer {
        "\
+-------+---------+----+
| tag_0 | field_0 | ts |
+-------+---------+----+
+-------+---------+----+"
    } else {
        "\
+-------+---------+---------------------+
| tag_0 | field_0 | ts                  |
+-------+---------+---------------------+
| k     | 2.0     | 1970-01-01T00:00:01 |
+-------+---------+---------------------+"
    };
    assert_eq!(expected, scan_bulk_test_keys(&engine, region_id).await);
    flush_region(&engine, region_id, None).await;
    assert_eq!(expected, scan_bulk_test_keys(&engine, region_id).await);
    let engine = env.reopen_engine(engine, config).await;
    reopen_region(
        &engine,
        region_id,
        request.table_dir,
        false,
        request.options,
    )
    .await;
    assert_eq!(expected, scan_bulk_test_keys(&engine, region_id).await);
}

/// A preserving bulk memtable that flush uploads as one pre-encoded part proves the numbers its
/// rows were assigned: the encoded part holds the memtable's own numbers, and the file the flush
/// publishes states that its bytes carry them, before and after a reopen.
#[tokio::test]
async fn test_bulk_encoded_flush_proves_row_sequences() {
    use crate::sst::file::RowSequenceProvenance;

    let mut env = TestEnv::new().await;
    let config = MitoConfig {
        default_flat_format: true,
        min_compaction_interval: Duration::from_secs(3600),
        ..Default::default()
    };
    let engine = env.create_engine(config.clone()).await;
    let region_id = RegionId::new(1, 1);
    let request = CreateRequestBuilder::new()
        .insert_option("append_mode", "true")
        .insert_option("preserve_row_sequence", "true")
        .insert_option("sst_format", "flat")
        .insert_option("memtable.type", "bulk")
        .insert_option("memtable.bulk.merge_threshold", "2")
        .insert_option("memtable.bulk.encode_row_threshold", "1")
        .insert_option("compaction.type", "twcs")
        .insert_option("compaction.twcs.time_window", "1h")
        .build();
    let schema = rows_schema(&request);
    engine
        .handle_request(region_id, RegionRequest::Create(request.clone()))
        .await
        .unwrap();
    // Each write is larger than the unordered-part threshold, so both parts merge into one
    // pre-encoded part instead of staying in the unsorted tail.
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
    compact_bulk_memtables(&engine, region_id);

    let encoded = {
        let version = engine.get_region(region_id).unwrap().version();
        let mut ranges = Vec::new();
        for memtable in version.memtables.list_memtables() {
            ranges.extend(
                memtable
                    .ranges(None, RangesOptions::for_flush())
                    .unwrap()
                    .ranges
                    .into_values(),
            );
        }
        assert_eq!(1, ranges.len(), "the two parts must merge into one");
        ranges[0]
            .encoded()
            .expect("the merged part must be encoded, so flush uploads it byte-for-byte")
    };

    flush_region(&engine, region_id, None).await;

    let region = engine.get_region(region_id).unwrap();
    let file = {
        let version = region.version();
        let files: Vec<_> = version.ssts.levels()[0].files().collect();
        assert_eq!(1, files.len());
        files[0].meta_ref().clone()
    };
    // The option alone marks the file. Only the proof below says its bytes agree.
    assert!(file.preserve_row_sequence);
    assert!(
        file.has_original_row_sequences(),
        "the uploaded part keeps the allocator's numbers, so the file must state them: {:?}",
        file.row_sequence_provenance
    );
    assert_eq!(
        Some(RowSequenceProvenance::Original),
        file.row_sequence_provenance
    );
    let uploaded = region
        .access_layer
        .object_store()
        .read(&file.file_path(region.table_dir(), region.path_type()))
        .await
        .unwrap()
        .to_bytes();
    // The test writes a parquet table, so the encoded part is parquet bytes. `EncodedData`
    // gained a Narthex variant that is neither `PartialEq` nor `Debug`, so the comparison
    // names the parquet bytes instead of comparing the enum.
    let crate::memtable::EncodedData::Parquet(encoded_bytes) = encoded.data else {
        panic!("a parquet table must flush a parquet part, not a Narthex one");
    };
    assert_eq!(
        encoded_bytes, uploaded,
        "the flush must upload the encoded part byte-for-byte"
    );

    let engine = env.reopen_engine(engine, config).await;
    reopen_region(
        &engine,
        region_id,
        request.table_dir,
        false,
        request.options,
    )
    .await;
    let manifest = engine
        .get_region(region_id)
        .unwrap()
        .manifest_ctx
        .manifest()
        .await;
    assert_eq!(
        Some(RowSequenceProvenance::Original),
        manifest.files[&file.file_id].row_sequence_provenance,
        "the proof is persisted, so a reopen rebuilds it"
    );
}

#[rstest]
#[tokio::test]
async fn test_bulk_last_non_null_merge_and_flush(#[values(false, true)] encoded: bool) {
    let mut env = TestEnv::new().await;
    let config = MitoConfig {
        default_flat_format: true,
        min_compaction_interval: Duration::from_secs(3600),
        ..Default::default()
    };
    let engine = env.create_engine(config.clone()).await;
    let region_id = RegionId::new(1, 1);
    env.get_schema_metadata_manager()
        .register_region_table_info(
            region_id.table_id(),
            "test_table",
            "test_catalog",
            "test_schema",
            None,
            env.get_kv_backend(),
        )
        .await;
    let request = CreateRequestBuilder::new()
        .field_num(2)
        .insert_option("memtable.type", "bulk")
        .insert_option("merge_mode", "last_non_null")
        .insert_option("memtable.bulk.merge_threshold", "4")
        .insert_option(
            "memtable.bulk.encode_row_threshold",
            if encoded { "1" } else { "1000000" },
        )
        .insert_option("compaction.type", "twcs")
        .insert_option("compaction.twcs.trigger_file_num", "2")
        .build();
    let schema = rows_schema(&request);
    engine
        .handle_request(region_id, RegionRequest::Create(request.clone()))
        .await
        .unwrap();
    // An older SST must remain hidden behind a delete retained in the memtable.
    put_rows(
        &engine,
        region_id,
        Rows {
            schema: schema.clone(),
            rows: build_rows_with_fields("deleted", &[1], &[(Some(1), Some(1))]),
        },
    )
    .await;
    flush_region(&engine, region_id, None).await;

    let mut a = build_rows_with_fields(
        "a",
        &(0..1023).collect::<Vec<_>>(),
        &[(Some(0), None); 1023],
    );
    a.extend(build_rows_with_fields("k", &[1], &[(Some(1), None)]));
    put_rows(
        &engine,
        region_id,
        Rows {
            schema: schema.clone(),
            rows: a,
        },
    )
    .await;
    // Intermediate writes must be bulk parts, not an unordered merge barrier.
    let mut b = build_rows_with_fields(
        "b",
        &(0..1023).collect::<Vec<_>>(),
        &[(Some(0), None); 1023],
    );
    b.extend(build_rows_with_fields("k", &[1], &[(Some(2), None)]));
    put_rows(
        &engine,
        region_id,
        Rows {
            schema: schema.clone(),
            rows: b,
        },
    )
    .await;
    let mut deletes = build_delete_rows_for_key("d", 0, 1023);
    deletes.extend(build_delete_rows_for_key("deleted", 1, 2));
    delete_rows(
        &engine,
        region_id,
        Rows {
            schema: delete_rows_schema(&request),
            rows: deletes,
        },
    )
    .await;
    let before = scan_bulk_test_keys(&engine, region_id).await;
    assert!(before.contains("| k     | 2.0"));
    assert!(!before.contains("| deleted"));

    let mut c = build_rows_with_fields(
        "c",
        &(0..1022).collect::<Vec<_>>(),
        &[(Some(0), None); 1022],
    );
    c.extend(build_rows_with_fields("k", &[1], &[(None, Some(3))]));
    c.extend(build_rows_with_fields("deleted", &[1], &[(None, Some(3))]));
    put_rows(
        &engine,
        region_id,
        Rows {
            schema: schema.clone(),
            rows: c,
        },
    )
    .await;
    compact_bulk_memtables(&engine, region_id);
    // All four sources must have merged, with the requested output format.
    let version = engine.get_region(region_id).unwrap().version();
    let mut ranges = Vec::new();
    for memtable in version.memtables.list_memtables() {
        ranges.extend(
            memtable
                .ranges(None, RangesOptions::default())
                .unwrap()
                .ranges
                .into_values(),
        );
    }
    assert_eq!(1, ranges.len());
    assert_eq!(encoded, ranges[0].encoded().is_some());
    drop(ranges);
    drop(version);
    let expected = "\
+---------+---------+---------+---------------------+
| tag_0   | field_0 | field_1 | ts                  |
+---------+---------+---------+---------------------+
| deleted |         | 3.0     | 1970-01-01T00:00:01 |
| k       | 2.0     | 3.0     | 1970-01-01T00:00:01 |
+---------+---------+---------+---------------------+";
    assert_eq!(expected, scan_bulk_test_keys(&engine, region_id).await);
    // Leave a raw source beside merged parts so flush also exercises grouping.
    put_rows(
        &engine,
        region_id,
        Rows {
            schema,
            rows: build_rows_with_fields("z", &[0], &[(Some(0), None)]),
        },
    )
    .await;
    flush_region(&engine, region_id, None).await;
    assert_eq!(expected, scan_bulk_test_keys(&engine, region_id).await);
    engine
        .handle_request(
            region_id,
            RegionRequest::Compact(RegionCompactRequest::default()),
        )
        .await
        .unwrap();
    assert_eq!(expected, scan_bulk_test_keys(&engine, region_id).await);
    let engine = env.reopen_engine(engine, config).await;
    reopen_region(
        &engine,
        region_id,
        request.table_dir,
        false,
        request.options,
    )
    .await;
    assert_eq!(expected, scan_bulk_test_keys(&engine, region_id).await);
}

/// Controls elapsed time while preserving the production worker sleep duration.
/// Shortening that sleep would hide starvation by another worker's notifications.
#[derive(Debug)]
struct PeriodicFlushClock {
    now: AtomicI64,
}

impl TimeProvider for PeriodicFlushClock {
    fn current_time_millis(&self) -> i64 {
        self.now.load(Ordering::Relaxed)
    }

    fn elapsed_since(&self, since: i64) -> i64 {
        self.current_time_millis() - since
    }
}

#[tokio::test]
async fn test_empty_wal_notifications_do_not_defer_auto_flush() {
    let mut env = TestEnv::new().await;
    let now = current_time_millis();
    let clock = Arc::new(PeriodicFlushClock {
        now: AtomicI64::new(now),
    });
    // The default Raft WAL publishes empty pressure snapshots. A and B map to
    // different workers; only B receives requests after both have written.
    let engine = env
        .create_engine_with_time(
            MitoConfig {
                num_workers: 2,
                auto_flush_interval: Duration::from_secs(60),
                ..Default::default()
            },
            None,
            None,
            clock.clone(),
        )
        .await;
    let idle_id = RegionId::new(1, 1);
    let active_id = RegionId::new(1, 2);
    let mut active_schema = Vec::new();
    for region_id in [idle_id, active_id] {
        let request = CreateRequestBuilder::new().build();
        let schema = rows_schema(&request);
        engine
            .handle_request(region_id, RegionRequest::Create(request))
            .await
            .unwrap();
        put_rows(
            &engine,
            region_id,
            Rows {
                schema: schema.clone(),
                rows: build_rows_for_key("a", 0, 2, 0),
            },
        )
        .await;
        if region_id == active_id {
            active_schema = schema;
        }
    }
    let idle = engine.get_region(idle_id).unwrap();
    assert_eq!(0, idle.version().flushed_entry_id);
    // Each request lets the active worker refresh and publish an empty snapshot.
    // Wall time stays well below the idle worker's real 60-second timeout.
    for tick in 0..3 {
        clock
            .now
            .store(now + 600_000 + tick * 60_000, Ordering::Relaxed);
        put_rows(
            &engine,
            active_id,
            Rows {
                schema: active_schema.clone(),
                rows: build_rows_for_key("b", 0, 1, 0),
            },
        )
        .await;
    }
    tokio::time::timeout(Duration::from_secs(3), async {
        while idle.version().flushed_entry_id == 0 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("empty WAL notifications must also check ordinary periodic flushing");
    let scanner = engine
        .scanner(idle_id, ScanRequest::default())
        .await
        .unwrap();
    assert_eq!(0, scanner.num_memtables());
    assert_eq!(1, scanner.num_files());
    engine.stop().await.unwrap();
}

/// Counts the periodical checks of each worker.
#[derive(Default)]
struct PeriodicalCheckListener {
    checks: std::sync::Mutex<HashMap<u32, usize>>,
}

impl PeriodicalCheckListener {
    fn count(&self, worker_id: u32) -> usize {
        *self.checks.lock().unwrap().get(&worker_id).unwrap_or(&0)
    }
}

#[async_trait]
impl EventListener for PeriodicalCheckListener {
    fn on_periodical_tasks(&self, worker_id: u32) {
        *self.checks.lock().unwrap().entry(worker_id).or_default() += 1;
    }
}

/// A worker that only receives the group's flush notifications must still check its periodical
/// tasks: every notification resets the loop's sleep, so skipping the check there would postpone
/// its own auto flush until the next request arrives.
#[tokio::test]
async fn test_flush_notification_checks_periodical_tasks() {
    let mut env = TestEnv::new().await;
    let now = current_time_millis();
    let clock = Arc::new(PeriodicFlushClock {
        now: AtomicI64::new(now),
    });
    let listener = Arc::new(PeriodicalCheckListener::default());
    // Region A maps to worker 0 and region B to worker 1. Only B receives requests after both
    // have written, so worker 0 learns about the group's flushes through notifications alone.
    let engine = env
        .create_engine_with_time(
            MitoConfig {
                num_workers: 2,
                auto_flush_interval: Duration::from_secs(60),
                ..Default::default()
            },
            None,
            Some(listener.clone()),
            clock.clone(),
        )
        .await;
    let idle_id = RegionId::new(1, 1);
    let active_id = RegionId::new(1, 2);
    let idle_worker = 0;
    let mut schema = Vec::new();
    for region_id in [idle_id, active_id] {
        let request = CreateRequestBuilder::new().build();
        schema = rows_schema(&request);
        engine
            .handle_request(region_id, RegionRequest::Create(request))
            .await
            .unwrap();
        put_rows(
            &engine,
            region_id,
            Rows {
                schema: schema.clone(),
                rows: build_rows_for_key("a", 0, 2, 0),
            },
        )
        .await;
    }

    // Make every worker due. This flush reaches the idle worker through the shared WAL candidate
    // snapshot as well, which runs its periodical tasks once.
    clock.now.store(now + 600_000, Ordering::Relaxed);
    flush_region(&engine, active_id, None).await;
    // Real time stays well below the loop's 60-second sleep, so only the notifications below can
    // wake the idle worker again.
    tokio::time::sleep(Duration::from_millis(200)).await;
    let checks = listener.count(idle_worker);
    assert!(
        checks > 0,
        "the idle worker should check its periodical tasks"
    );

    // The clock did not move, so no WAL snapshot is republished: this flush only sends the
    // group's flush notification.
    put_rows(
        &engine,
        active_id,
        Rows {
            schema,
            rows: build_rows_for_key("b", 0, 2, 0),
        },
    )
    .await;
    flush_region(&engine, active_id, None).await;
    tokio::time::timeout(Duration::from_secs(3), async {
        while listener.count(idle_worker) == checks {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("a flush notification must also check the worker's periodical tasks");
    engine.stop().await.unwrap();
}

#[tokio::test]
async fn test_flush_bounds_row_group_bytes_of_wide_rows() {
    use api::v1::SemanticType;
    use api::v1::helper::row;
    use api::v1::value::ValueData;
    use datatypes::prelude::ConcreteDataType;

    let mut env = TestEnv::new().await;
    let engine = env.create_engine(MitoConfig::default()).await;
    let region_id = RegionId::new(1, 1);
    let mut request = CreateRequestBuilder::new().tag_num(1).field_num(1).build();
    request
        .column_metadatas
        .iter_mut()
        .find(|c| c.semantic_type == SemanticType::Field)
        .unwrap()
        .column_schema
        .data_type = ConcreteDataType::string_datatype();
    let schema = rows_schema(&request);
    engine
        .handle_request(region_id, RegionRequest::Create(request))
        .await
        .unwrap();

    // 64 rows of 4 MiB: a 128 MiB row group holds at most 32 of them.
    let rows = (0..64)
        .map(|i| {
            row(vec![
                ValueData::StringValue("a".to_string()),
                ValueData::StringValue(format!("{i:08}").repeat(512 * 1024)),
                ValueData::TimestampMillisecondValue(i * 1000),
            ])
        })
        .collect();
    put_rows(&engine, region_id, Rows { schema, rows }).await;
    flush_region(&engine, region_id, None).await;

    let version = engine.get_region(region_id).unwrap().version();
    let files: Vec<_> = version
        .ssts
        .levels()
        .iter()
        .flat_map(|level| level.files.values())
        .collect();
    assert!(!files.is_empty());
    for file in files {
        let meta = file.meta_ref();
        assert!(meta.num_row_groups > 1, "{meta:?}");
        assert!(
            meta.num_rows.div_ceil(meta.num_row_groups) <= 32,
            "{meta:?}"
        );
        // A row group holds up to 32 rows of 4 MiB.
        assert!(meta.max_row_group_decoded_size >= 4 << 20, "{meta:?}");
    }
}
