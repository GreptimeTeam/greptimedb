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

use std::num::NonZeroU64;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use api::v1::{ArrowIpc, Rows};
use common_base::readable_size::ReadableSize;
use common_error::ext::{ErrorExt, RetryHint, WhateverResult};
use common_error::status_code::StatusCode;
use common_recordbatch::DfRecordBatch;
use common_test_util::flight::encode_to_flight_data;
use common_test_util::temp_dir::create_temp_dir;
use common_time::Timestamp;
use common_time::util::current_time_millis;
use datatypes::arrow::array::{ArrayRef, Float64Array, StringArray, TimestampMillisecondArray};
use datatypes::arrow::datatypes::{DataType, Field, Schema, TimeUnit};
use object_store::ObjectStore;
use object_store::layers::mock::MockLayerBuilder;
use store_api::region_engine::{RegionEngine, RegionManifestInfo, RegionRole};
use store_api::region_request::{
    RegionBulkInsertsRequest, RegionCloseRequest, RegionPutRequest, RegionRequest,
};
use store_api::storage::{FileId, RegionId};
use tokio::sync::{Barrier, mpsc, oneshot};

use crate::cache::file_cache::{FileType, IndexKey};
use crate::config::MitoConfig;
use crate::engine::MitoEngine;
use crate::engine::listener::EventListener;
use crate::manifest::action::RegionEdit;
use crate::region::{LeaderState, MitoRegionRef, RegionState};
use crate::request::{RegionEditRequest, WorkerRequest};
use crate::sst::file::{ColumnIndexMetadata, FileMeta, IndexType};
use crate::sst::location;
use crate::test_util::{
    CreateRequestBuilder, DeltaFaults, TestEnv, build_rows, put_rows, rows_schema,
};
use crate::time_provider::mock::MockTimeProvider;

#[test]
fn test_preload_sst_on_ingest() {
    use super::parse_preload_sst_on_ingest;

    assert!(!parse_preload_sst_on_ingest(None));
    assert!(parse_preload_sst_on_ingest(Some("true")));
    assert!(!parse_preload_sst_on_ingest(Some("false")));
    assert!(!parse_preload_sst_on_ingest(Some("invalid")));
}

#[tokio::test]
async fn test_delayed_series_index_notification_after_removal() -> WhateverResult<()> {
    use crate::test_util::sst_util::new_sparse_primary_key;
    use crate::test_util::{
        build_series_index_request, flush_region, sparse_metric_create_request, sparse_metric_put,
    };
    let mut env = TestEnv::new().await;
    let engine = env
        .create_engine(MitoConfig {
            ..Default::default()
        })
        .await;
    let region_id = RegionId::new(1, 1);
    engine
        .handle_request(
            region_id,
            RegionRequest::Create(sparse_metric_create_request("narthex")),
        )
        .await?;
    let region = engine.get_region(region_id).unwrap();
    let key = new_sparse_primary_key(&["api"], &region.metadata(), 42, 7);
    engine
        .handle_request(region_id, sparse_metric_put(key, 1000, Some(1.0)))
        .await?;
    flush_region(&engine, region_id, None).await;
    engine
        .handle_request(region_id, build_series_index_request())
        .await?;
    let version = region.version();
    let index = version.ssts.series_indexes().values().next().unwrap();
    engine
        .edit_region(
            region_id,
            RegionEdit {
                series_indexes_to_remove: vec![index.file_id()],
                ..Default::default()
            },
        )
        .await?;
    let (tx, rx) = oneshot::channel();
    engine
        .inner
        .workers
        .submit_to_worker(
            region_id,
            WorkerRequest::Background {
                region_id,
                notify: crate::request::BackgroundNotify::RegionEdit(
                    crate::request::RegionEditResult {
                        region_id,
                        origin: region.clone(),
                        edit: RegionEdit {
                            series_indexes_to_add: vec![index.meta_ref().clone().into()],
                            ..Default::default()
                        },
                        waiters: crate::request::Waiters::one(tx),
                        result: Ok(crate::request::RegionEditOutcome::Written),
                        preload_sst_cache: false,
                        published_at: None,
                        editing: None,
                    },
                ),
            },
        )
        .await?;
    rx.await.unwrap()?;
    assert!(region.version().ssts.series_indexes().is_empty());
    engine.stop().await?;
    Ok(())
}

#[tokio::test]
async fn test_runtime_edits_share_manifest_file_metadata() {
    for flush in [false, true] {
        let mut env = TestEnv::new().await;
        let engine = env
            .create_engine(MitoConfig {
                schedule_compaction_after_edit: false,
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
        if flush {
            crate::test_util::put_rows(
                &engine,
                region_id,
                api::v1::Rows {
                    schema,
                    rows: build_rows(0, 10),
                },
            )
            .await;
            crate::test_util::flush_region(&engine, region_id, None).await;
        } else {
            engine
                .edit_region(
                    region_id,
                    RegionEdit {
                        files_to_add: vec![
                            FileMeta {
                                region_id,
                                file_id: FileId::random(),
                                ..Default::default()
                            }
                            .into(),
                        ],
                        ..Default::default()
                    },
                )
                .await
                .unwrap();
        }
        let region = engine.get_region(region_id).unwrap();
        let manifest = region.manifest_ctx.manifest().await;
        let version = region.version();
        assert!(!manifest.files.is_empty());
        for handle in version.ssts.levels().iter().flat_map(|level| level.files()) {
            let meta = &manifest.files[&handle.file_id().file_id()];
            assert!(
                std::ptr::eq(meta.as_ref(), handle.meta_ref()),
                "flush={flush}"
            );
        }
    }
}

#[tokio::test]
async fn test_edit_region_schedule_compaction() {
    for flat_format in [true, false] {
        for schedule_compaction_after_edit in [true, false] {
            test_edit_region_schedule_compaction_with_format(
                flat_format,
                schedule_compaction_after_edit,
            )
            .await;
        }
    }
}

async fn test_edit_region_schedule_compaction_with_format(
    flat_format: bool,
    schedule_compaction_after_edit: bool,
) {
    let mut env = TestEnv::new().await;

    struct EditRegionListener {
        tx: Mutex<Option<oneshot::Sender<RegionId>>>,
    }

    impl EventListener for EditRegionListener {
        fn on_compaction_scheduled(&self, region_id: RegionId) {
            let mut tx = self.tx.lock().unwrap();
            tx.take().unwrap().send(region_id).unwrap();
        }
    }

    let (tx, mut rx) = oneshot::channel();
    let config = MitoConfig {
        min_compaction_interval: Duration::from_secs(60 * 60),
        schedule_compaction_after_edit,
        default_flat_format: flat_format,
        ..Default::default()
    };
    let initial_time = current_time_millis();
    let time_provider = Arc::new(MockTimeProvider::new(initial_time));
    let engine = env
        .create_engine_with_time(
            config.clone(),
            None,
            Some(Arc::new(EditRegionListener {
                tx: Mutex::new(Some(tx)),
            })),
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
    engine
        .handle_request(
            region_id,
            RegionRequest::Create(CreateRequestBuilder::new().build()),
        )
        .await
        .unwrap();
    let region = engine.get_region(region_id).unwrap();
    let initial_schedule_time = region.last_schedule_compaction_millis();
    assert_eq!(initial_time, initial_schedule_time);

    let new_edit = |file_starts: &[i64]| RegionEdit {
        files_to_add: file_starts
            .iter()
            .map(|start| FileMeta {
                region_id: region.region_id,
                file_id: FileId::random(),
                time_range: (
                    Timestamp::new_millisecond(*start),
                    Timestamp::new_millisecond(1000 * 1000),
                ),
                ..Default::default()
            })
            .map(Into::into)
            .collect(),
        files_to_remove: vec![],
        timestamp_ms: None,
        compaction_time_window: None,
        flushed_entry_id: None,
        flushed_sequence: None,
        committed_sequence: None,
        ..Default::default()
    };
    engine
        .edit_region(region.region_id, new_edit(&[0, 10, 50, 80]))
        .await
        .unwrap();
    // Asserts that the compaction of the region is not scheduled,
    // because the minimum time interval between two compactions is not passed.
    assert_eq!(rx.try_recv(), Err(oneshot::error::TryRecvError::Empty));
    assert_eq!(
        initial_schedule_time,
        region.last_schedule_compaction_millis()
    );

    // Simulates the time has passed the min compaction interval,
    let next_schedule_time = initial_time + config.min_compaction_interval.as_millis() as i64;
    time_provider.set_now(next_schedule_time);
    // ... then edits the region again,
    engine
        .edit_region(region.region_id, new_edit(&[90]))
        .await
        .unwrap();

    // ... finally asserts that the compaction of the region is scheduled, or not: controlled by the
    // "schedule_compaction_after_edit" config.
    let recv_or_timeout = tokio::time::timeout(Duration::from_secs(2), rx).await;
    if schedule_compaction_after_edit {
        let actual = recv_or_timeout.unwrap().unwrap();
        assert_eq!(region_id, actual);
        // Wait for the `last_schedule_compaction_millis` to update.
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert_eq!(next_schedule_time, region.last_schedule_compaction_millis());
    } else {
        assert!(recv_or_timeout.is_err());
    }
}

#[rstest::rstest]
#[case::without_index(None)]
#[case::known_index_size(Some(7))]
#[case::unknown_index_size(Some(0))]
#[tokio::test]
async fn test_edit_region_fill_cache(
    #[values(false, true)] flat_format: bool,
    #[case] index_file_size: Option<u64>,
) {
    let mut env = TestEnv::new().await;

    struct EditRegionListener {
        tx: Mutex<Option<oneshot::Sender<FileId>>>,
    }

    impl EventListener for EditRegionListener {
        fn on_file_cache_filled(&self, file_id: FileId) {
            let mut tx = self.tx.lock().unwrap();
            tx.take().unwrap().send(file_id).unwrap();
        }
    }

    let (tx, rx) = oneshot::channel();
    let engine = env
        .create_engine_with(
            MitoConfig {
                // Write cache must be enabled to download the ingested SST file.
                enable_write_cache: true,
                default_flat_format: flat_format,
                ..Default::default()
            },
            None,
            Some(Arc::new(EditRegionListener {
                tx: Mutex::new(Some(tx)),
            })),
            None,
        )
        .await;

    let region_id = RegionId::new(1, 1);
    engine
        .handle_request(
            region_id,
            RegionRequest::Create(CreateRequestBuilder::new().build()),
        )
        .await
        .unwrap();
    let region = engine.get_region(region_id).unwrap();

    let file_id = FileId::random();
    // Simulating the ingestion of an SST file.
    env.get_object_store()
        .unwrap()
        .write(
            &format!("{}/{}.parquet", region.table_dir(), file_id),
            b"x".as_slice(),
        )
        .await
        .unwrap();

    let mut meta = FileMeta {
        region_id,
        file_id,
        index_version: 3,
        ..Default::default()
    };
    if let Some(size) = index_file_size {
        meta.index_file_size = size;
        meta.indexes.push(ColumnIndexMetadata {
            column_id: 0,
            created_indexes: smallvec::smallvec![IndexType::HllIndex],
            ..Default::default()
        });
    }
    let index_path = location::index_file_path(
        region.table_dir(),
        meta.index_id(),
        region.access_layer.path_type(),
    );
    region
        .access_layer
        .object_store()
        .write(&index_path, b"payload".as_slice())
        .await
        .unwrap();
    let edit = RegionEdit {
        files_to_add: vec![meta.into()],
        files_to_remove: vec![],
        timestamp_ms: None,
        compaction_time_window: None,
        flushed_entry_id: None,
        flushed_sequence: None,
        committed_sequence: None,
        ..Default::default()
    };
    engine.edit_region(region.region_id, edit).await.unwrap();

    // Asserts that the background downloading of the SST is succeeded.
    let actual = tokio::time::timeout(Duration::from_secs(9), rx)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(file_id, actual);
    // The listener runs after both download attempts, including the skipped-index path.
    let cache_manager = engine.cache_manager();
    let file_cache = cache_manager.write_cache().unwrap().file_cache();
    let index_key = IndexKey::new(region_id, file_id, FileType::Puffin(3));
    let expected_cached = index_file_size.is_some_and(|size| size > 0);
    assert_eq!(file_cache.contains_key(&index_key), expected_cached);
    let path = file_cache.cache_file_path(index_key);
    if expected_cached {
        assert_eq!(
            file_cache.local_store().read(&path).await.unwrap().to_vec(),
            b"payload"
        );
    } else {
        assert!(!file_cache.local_store().exists(&path).await.unwrap());
    }
}

struct FillListener(Mutex<Option<oneshot::Sender<FileId>>>);

impl EventListener for FillListener {
    fn on_file_cache_filled(&self, file_id: FileId) {
        if let Some(tx) = self.0.lock().unwrap().take() {
            let _ = tx.send(file_id);
        }
    }
}

fn valid_parquet_bytes() -> Vec<u8> {
    let schema = Arc::new(Schema::new(vec![Field::new(
        "ts",
        DataType::Timestamp(TimeUnit::Millisecond, None),
        false,
    )]));
    let batch = datatypes::arrow::record_batch::RecordBatch::try_new(
        schema.clone(),
        vec![Arc::new(TimestampMillisecondArray::from(vec![1, 2]))],
    )
    .unwrap();
    let mut bytes = Vec::new();
    {
        let mut writer = parquet::arrow::ArrowWriter::try_new(&mut bytes, schema, None).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
    }
    bytes
}

#[tokio::test]
async fn test_edit_region_preloads_ingested_file_only_when_enabled() {
    for concurrency in [1, 0] {
        let reads = Arc::new(AtomicUsize::new(0));
        let observed = reads.clone();
        let layer = MockLayerBuilder::default()
            .reader_factory(Arc::new(move |path, _, inner| {
                if path.ends_with(".parquet") {
                    observed.fetch_add(1, Ordering::Relaxed);
                }
                inner
            }))
            .build()
            .unwrap();
        let mut env = TestEnv::new().await.with_mock_layer(layer);
        let (tx, rx) = oneshot::channel();
        let engine = env
            .create_engine_with(
                MitoConfig {
                    enable_write_cache: true,
                    // A zero concurrency disables edit preloads.
                    ingested_file_preload_concurrency: concurrency,
                    schedule_compaction_after_edit: false,
                    ..Default::default()
                },
                None,
                Some(Arc::new(FillListener(Mutex::new(Some(tx))))),
                None,
            )
            .await;
        let region_id = RegionId::new(1, 1);
        engine
            .handle_request(
                region_id,
                RegionRequest::Create(CreateRequestBuilder::new().build()),
            )
            .await
            .unwrap();
        let region = engine.get_region(region_id).unwrap();

        // Write the file where the preload reads it, with valid Parquet metadata so a
        // completed preload keeps its cache entry.
        let file_id = FileId::random();
        let payload = valid_parquet_bytes();
        let sst_path = location::sst_file_path(
            region.table_dir(),
            crate::sst::file::RegionFileId::new(region_id, file_id),
            region.access_layer.path_type(),
        );
        env.get_object_store()
            .unwrap()
            .write(&sst_path, payload.clone())
            .await
            .unwrap();

        let edit = RegionEdit {
            files_to_add: vec![
                FileMeta {
                    region_id,
                    file_id,
                    file_size: payload.len() as u64,
                    ..Default::default()
                }
                .into(),
            ],
            ..Default::default()
        };
        engine.edit_region(region_id, edit).await.unwrap();

        let cache_manager = engine.cache_manager();
        let file_cache = cache_manager.write_cache().unwrap().file_cache();
        let index_key = IndexKey::new(region_id, file_id, FileType::Parquet);
        if concurrency > 0 {
            // The download of the ingested file at its region path is what reports a fill; a
            // wrong path or a broken preload would time out here.
            let filled = tokio::time::timeout(Duration::from_secs(9), rx)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(file_id, filled);
            assert!(reads.load(Ordering::Relaxed) >= 1);
            assert!(file_cache.contains_key(&index_key));
        } else {
            assert!(
                tokio::time::timeout(Duration::from_millis(500), rx)
                    .await
                    .is_err(),
                "a disabled preload must not download the ingested file"
            );
            assert_eq!(0, reads.load(Ordering::Relaxed));
            assert!(!file_cache.contains_key(&index_key));
        }

        engine.stop().await.unwrap();
    }
}

#[tokio::test]
async fn test_edit_region_preloads_independently_for_oversized_parquet_data() {
    let mut env = TestEnv::new().await;
    let cache_dir = create_temp_dir("");
    // Data and index have separate budgets: 200 MiB with 90% for indexes leaves two equal
    // 100 MiB budgets, so a 150 MiB data file does not fit while a small index does.
    let config = MitoConfig {
        index_cache_percent: 90,
        schedule_compaction_after_edit: false,
        ..MitoConfig::default().enable_write_cache(
            cache_dir.path().to_string_lossy().into_owned(),
            ReadableSize::mb(200),
            None,
        )
    };
    let (tx, rx) = oneshot::channel();
    let engine = env
        .create_engine_with(
            config,
            None,
            Some(Arc::new(FillListener(Mutex::new(Some(tx))))),
            None,
        )
        .await;

    let region_id = RegionId::new(1, 1);
    engine
        .handle_request(
            region_id,
            RegionRequest::Create(CreateRequestBuilder::new().build()),
        )
        .await
        .unwrap();
    let region = engine.get_region(region_id).unwrap();

    let file_id = FileId::random();
    let payload = b"puffin payload".to_vec();
    let meta = FileMeta {
        region_id,
        file_id,
        // Declared sizes only: the oversized data file is never fetched, so it need not exist.
        file_size: ReadableSize::mb(150).as_bytes(),
        index_version: 3,
        index_file_size: payload.len() as u64,
        indexes: vec![ColumnIndexMetadata {
            column_id: 0,
            created_indexes: smallvec::smallvec![IndexType::HllIndex],
            ..Default::default()
        }],
        ..Default::default()
    };
    let index_path = location::index_file_path(
        region.table_dir(),
        meta.index_id(),
        region.access_layer.path_type(),
    );
    region
        .access_layer
        .object_store()
        .write(&index_path, payload.clone())
        .await
        .unwrap();

    engine
        .edit_region(
            region_id,
            RegionEdit {
                files_to_add: vec![meta.into()],
                ..Default::default()
            },
        )
        .await
        .unwrap();

    // The index alone satisfies the preload, so the listener must still report the file.
    let filled = tokio::time::timeout(Duration::from_secs(9), rx)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(file_id, filled);

    let file_cache = engine.cache_manager().write_cache().unwrap().file_cache();
    let index_key = IndexKey::new(region_id, file_id, FileType::Puffin(3));
    let cached = file_cache
        .local_store()
        .read(&file_cache.cache_file_path(index_key))
        .await
        .unwrap();
    assert_eq!(payload, cached.to_vec());
    assert!(!file_cache.contains_key(&IndexKey::new(region_id, file_id, FileType::Parquet)));

    engine.stop().await.unwrap();
}

#[tokio::test]
async fn test_failed_manifest_edit_does_not_schedule_preload() {
    let faults = DeltaFaults::default();
    let mut env = TestEnv::new().await.with_mock_layer(faults.layer());
    let cache_dir = create_temp_dir("");
    let config = MitoConfig::default().enable_write_cache(
        cache_dir.path().to_string_lossy().into_owned(),
        ReadableSize::mb(64),
        None,
    );
    let (tx, rx) = oneshot::channel();
    let engine = env
        .create_engine_with(
            config,
            None,
            Some(Arc::new(FillListener(Mutex::new(Some(tx))))),
            None,
        )
        .await;
    let region_id = RegionId::new(1, 1);
    engine
        .handle_request(
            region_id,
            RegionRequest::Create(CreateRequestBuilder::new().build()),
        )
        .await
        .unwrap();
    let region = engine.get_region(region_id).unwrap();
    let file_id = FileId::random();
    let payload = valid_parquet_bytes();
    let sst_path = location::sst_file_path(
        region.table_dir(),
        crate::sst::file::RegionFileId::new(region_id, file_id),
        region.access_layer.path_type(),
    );
    env.get_object_store()
        .unwrap()
        .write(&sst_path, payload.clone())
        .await
        .unwrap();

    faults.fail_next_write();
    let error = engine
        .edit_region(
            region_id,
            RegionEdit {
                files_to_add: vec![
                    FileMeta {
                        region_id,
                        file_id,
                        file_size: payload.len() as u64,
                        ..Default::default()
                    }
                    .into(),
                ],
                ..Default::default()
            },
        )
        .await
        .unwrap_err();
    assert!(
        error.to_string().contains("Failed to edit region") || error.to_string().contains("failed")
    );
    assert!(
        tokio::time::timeout(Duration::from_millis(500), rx)
            .await
            .is_err(),
        "a failed manifest edit must not schedule a preload"
    );
    let file_cache = engine.cache_manager().write_cache().unwrap().file_cache();
    assert!(!file_cache.contains_key(&IndexKey::new(region_id, file_id, FileType::Parquet)));
    engine.stop().await.unwrap();
}

#[tokio::test]
async fn narthex_import_preloads_all_parts_from_the_physical_owner() {
    struct Listener(Mutex<Option<oneshot::Sender<FileId>>>);
    impl EventListener for Listener {
        fn on_file_cache_filled(&self, id: FileId) {
            self.0.lock().unwrap().take().unwrap().send(id).unwrap();
        }
    }
    let mut env = TestEnv::new().await;
    let (tx, rx) = oneshot::channel();
    let engine = env
        .create_engine_with(
            MitoConfig {
                enable_write_cache: true,
                schedule_compaction_after_edit: false,
                ..Default::default()
            },
            None,
            Some(Arc::new(Listener(Mutex::new(Some(tx))))),
            None,
        )
        .await;
    let target = RegionId::new(1024, 2);
    engine
        .handle_request(
            target,
            RegionRequest::Create(crate::test_util::sparse_metric_create_request("narthex")),
        )
        .await
        .unwrap();
    let region = engine.get_region(target).unwrap();
    let owner = RegionId::new(1024, 1);
    let file = FileMeta {
        region_id: owner,
        level: 0,
        file_id: FileId::random(),
        file_size: 10,
        format: crate::sst::file::FileFormat::NarthexSamples(Box::new(
            crate::sst::file::NarthexSamplesMeta {
                parts: [4, 6]
                    .into_iter()
                    .map(|file_size| crate::sst::file::NarthexSamplePartMeta {
                        file_size,
                        tail_size: 1,
                    })
                    .collect(),
            },
        )),
        ..Default::default()
    };
    let inventory = IndexKey::narthex_objects(&file, &region.access_layer.build_region_dir(owner));
    for (_, path, size) in &inventory {
        region
            .access_layer
            .object_store()
            .write(path, vec![*size as u8; *size as usize])
            .await
            .unwrap();
    }
    let id = file.file_id;
    engine
        .edit_region(
            target,
            RegionEdit {
                files_to_add: vec![file.into()],
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(9), rx)
            .await
            .unwrap()
            .unwrap(),
        id
    );
    let disk = engine.cache_manager().write_cache().unwrap().file_cache();
    for (key, _, size) in inventory {
        let range = 0..size;
        let bytes = disk
            .read_ranges(key, std::slice::from_ref(&range))
            .await
            .unwrap();
        assert_eq!(bytes[0].as_ref(), vec![size as u8; size as usize]);
        assert!(!disk.contains_key(&IndexKey::new(target, id, key.file_type)));
    }
}

#[tokio::test]
async fn test_write_during_region_editing_is_queued() {
    let mut env = TestEnv::new().await;
    let (engine, mut request_rx) = create_engine_with_request_listener(&mut env).await;

    let region_id = RegionId::new(1, 1);
    let create_request = CreateRequestBuilder::new().build();
    let column_schemas = rows_schema(&create_request);
    engine
        .handle_request(region_id, RegionRequest::Create(create_request))
        .await
        .unwrap();
    let region = engine.get_region(region_id).unwrap();

    let manifest_guard = region.manifest_ctx.manifest_manager.write().await;
    let edit = test_region_edit(region.region_id, FileId::random());

    let edit_engine = engine.clone();
    let edit_task = tokio::spawn(async move { edit_engine.edit_region(region_id, edit).await });

    wait_until_region_is_in_editing(&region).await;

    drain_worker_recv_events(&mut request_rx);

    let write_engine = engine.clone();
    let rows = Rows {
        schema: column_schemas,
        rows: build_rows(0, 1),
    };
    let write_task = tokio::spawn(async move {
        write_engine
            .handle_request(
                region_id,
                RegionRequest::Put(RegionPutRequest {
                    skip_wal: false,
                    rows,
                    hint: None,
                    partition_expr_version: None,
                }),
            )
            .await
    });
    wait_worker_recv_event(&mut request_rx).await;

    let second_file_id = FileId::random();
    let second_edit = test_region_edit(region.region_id, second_file_id);
    let second_edit_engine = engine.clone();
    let second_edit_task =
        tokio::spawn(async move { second_edit_engine.edit_region(region_id, second_edit).await });
    wait_worker_recv_event(&mut request_rx).await;

    drop(manifest_guard);
    edit_task.await.unwrap().unwrap();
    let output = write_task.await.unwrap().unwrap();
    assert_eq!(1, output.affected_rows);
    second_edit_task.await.unwrap().unwrap();

    let second_file_sequence = region_file_sequence(&region, second_file_id);
    assert_eq!(Some(3), second_file_sequence);
}

#[tokio::test]
async fn test_bulk_insert_during_region_editing_is_queued() {
    let mut env = TestEnv::new().await;
    let (engine, mut request_rx) = create_engine_with_request_listener(&mut env).await;

    let region_id = RegionId::new(1, 1);
    engine
        .handle_request(
            region_id,
            RegionRequest::Create(CreateRequestBuilder::new().build()),
        )
        .await
        .unwrap();
    let region = engine.get_region(region_id).unwrap();

    let manifest_guard = region.manifest_ctx.manifest_manager.write().await;
    let edit = test_region_edit(region.region_id, FileId::random());

    let edit_engine = engine.clone();
    let edit_task = tokio::spawn(async move { edit_engine.edit_region(region_id, edit).await });

    wait_until_region_is_in_editing(&region).await;

    drain_worker_recv_events(&mut request_rx);

    let bulk_engine = engine.clone();
    let bulk_task = tokio::spawn(async move {
        bulk_engine
            .handle_request(
                region_id,
                RegionRequest::BulkInserts(build_bulk_insert_request(region_id, 0, 1)),
            )
            .await
    });

    wait_worker_recv_event(&mut request_rx).await;

    let second_file_id = FileId::random();
    let second_edit = test_region_edit(region.region_id, second_file_id);
    let second_edit_engine = engine.clone();
    let second_edit_task =
        tokio::spawn(async move { second_edit_engine.edit_region(region_id, second_edit).await });
    wait_worker_recv_event(&mut request_rx).await;

    drop(manifest_guard);
    edit_task.await.unwrap().unwrap();
    let output = bulk_task.await.unwrap().unwrap();
    assert_eq!(1, output.affected_rows);
    second_edit_task.await.unwrap().unwrap();

    let second_file_sequence = region_file_sequence(&region, second_file_id);
    assert_eq!(Some(3), second_file_sequence);
}

#[tokio::test]
async fn test_stalled_write_fails_fast_if_region_closed_during_editing() {
    let mut env = TestEnv::new().await;
    let (engine, mut request_rx) = create_engine_with_request_listener(&mut env).await;

    let region_id = RegionId::new(1, 1);
    let create_request = CreateRequestBuilder::new().build();
    let column_schemas = rows_schema(&create_request);
    engine
        .handle_request(region_id, RegionRequest::Create(create_request))
        .await
        .unwrap();
    let region = engine.get_region(region_id).unwrap();

    let manifest_guard = region.manifest_ctx.manifest_manager.write().await;
    let edit = test_region_edit(region.region_id, FileId::random());

    let edit_engine = engine.clone();
    let edit_task = tokio::spawn(async move { edit_engine.edit_region(region_id, edit).await });

    wait_until_region_is_in_editing(&region).await;

    drain_worker_recv_events(&mut request_rx);

    let write_engine = engine.clone();
    let rows = Rows {
        schema: column_schemas,
        rows: build_rows(0, 1),
    };
    let write_task = tokio::spawn(async move {
        write_engine
            .handle_request(
                region_id,
                RegionRequest::Put(RegionPutRequest {
                    skip_wal: false,
                    rows,
                    hint: None,
                    partition_expr_version: None,
                }),
            )
            .await
    });

    wait_worker_recv_event(&mut request_rx).await;

    let second_edit_engine = engine.clone();
    let second_edit = test_region_edit(region.region_id, FileId::random());
    let second_edit_task =
        tokio::spawn(async move { second_edit_engine.edit_region(region_id, second_edit).await });
    wait_worker_recv_event(&mut request_rx).await;

    let close_engine = engine.clone();
    let close_task = tokio::spawn(async move {
        close_engine
            .handle_request(
                region_id,
                RegionRequest::Close(RegionCloseRequest::default()),
            )
            .await
    });

    wait_worker_recv_event(&mut request_rx).await;

    drop(manifest_guard);
    close_task.await.unwrap().unwrap();

    let write_result = tokio::time::timeout(Duration::from_secs(3), write_task)
        .await
        .expect("stalled write should fail after region is closed")
        .unwrap();
    assert_eq!(
        StatusCode::RegionNotFound,
        write_result.unwrap_err().status_code()
    );
    assert_eq!(
        StatusCode::RegionNotFound,
        second_edit_task.await.unwrap().unwrap_err().status_code()
    );
    assert!(edit_task.await.unwrap().is_err());
}

#[rstest::rstest]
#[case::import(false, 0)]
#[case::ingest(true, 60)]
#[tokio::test]
async fn test_raw_add_only_region_edits_are_merged(
    #[case] ingest: bool,
    #[case] expected_bytes: u64,
) {
    let mut env = TestEnv::new().await;
    let (engine, mut request_rx) = create_engine_with_request_listener(&mut env).await;

    let region_id = RegionId::new(1, 1);
    engine
        .handle_request(
            region_id,
            RegionRequest::Create(CreateRequestBuilder::new().build()),
        )
        .await
        .unwrap();
    let region = engine.get_region(region_id).unwrap();

    // Hold the manifest lock so the first edit keeps the region in `Editing`.
    // The following two edits will be queued in `RegionEditQueue`.
    let manifest_guard = region.manifest_ctx.manifest_manager.write().await;

    let first_file_id = FileId::random();
    let first_edit = test_region_edit(region.region_id, first_file_id);
    let first_edit_engine = engine.clone();
    let first_edit_task =
        tokio::spawn(async move { first_edit_engine.edit_region(region_id, first_edit).await });

    wait_until_region_is_in_editing(&region).await;

    drain_worker_recv_events(&mut request_rx);

    // Both queued edits are raw add-only edits, so they should be merged into
    // a single edit and share the same committed sequence.
    let file = |file_size| FileMeta {
        region_id,
        file_id: FileId::random(),
        file_size,
        ..Default::default()
    };
    let (a, b, c) = (file(10), file(20), file(30));
    let second_file_id = a.file_id;
    let third_file_id = c.file_id;
    let submit = |files| {
        let engine = engine.clone();
        tokio::spawn(async move {
            if ingest {
                engine.ingest_ssts(region_id, files, 0).await
            } else {
                engine
                    .edit_region(
                        region_id,
                        RegionEdit {
                            files_to_add: files.into_iter().map(Into::into).collect(),
                            ..Default::default()
                        },
                    )
                    .await
            }
        })
    };
    let second_edit_task = submit(vec![a, b.clone()]);
    wait_worker_recv_event(&mut request_rx).await;
    let third_edit_task = submit(vec![b, c]);
    wait_worker_recv_event(&mut request_rx).await;

    drop(manifest_guard);

    first_edit_task.await.unwrap().unwrap();
    second_edit_task.await.unwrap().unwrap();
    third_edit_task.await.unwrap().unwrap();

    // The first edit gets sequence 1. The merged queued edit gets sequence 2,
    // so both files from the second and third requests share sequence 2.
    assert_eq!(Some(1), region_file_sequence(&region, first_file_id));
    assert_eq!(Some(2), region_file_sequence(&region, second_file_id));
    assert_eq!(Some(2), region_file_sequence(&region, third_file_id));
    assert_eq!(
        engine
            .get_region_statistic(region_id)
            .unwrap()
            .ingested_parquet_bytes,
        expected_bytes
    );
}

#[tokio::test]
async fn test_region_edit_with_file_sequence_is_not_merged() {
    let mut env = TestEnv::new().await;
    let (engine, mut request_rx) = create_engine_with_request_listener(&mut env).await;

    let region_id = RegionId::new(1, 1);
    engine
        .handle_request(
            region_id,
            RegionRequest::Create(CreateRequestBuilder::new().build()),
        )
        .await
        .unwrap();
    let region = engine.get_region(region_id).unwrap();

    // Hold the manifest lock so the first edit keeps the region in `Editing`.
    // The following two edits will be queued in `RegionEditQueue`.
    let manifest_guard = region.manifest_ctx.manifest_manager.write().await;

    let first_file_id = FileId::random();
    let first_edit = test_region_edit(region.region_id, first_file_id);
    let first_edit_engine = engine.clone();
    let first_edit_task =
        tokio::spawn(async move { first_edit_engine.edit_region(region_id, first_edit).await });

    wait_until_region_is_in_editing(&region).await;

    drain_worker_recv_events(&mut request_rx);

    let second_file_id = FileId::random();
    let mut second_edit = test_region_edit(region.region_id, second_file_id);
    // A file that already carries a sequence is not a raw add-only edit and
    // must not be merged with the next queued edit.
    second_edit.files_to_add[0].make_mut().sequence = NonZeroU64::new(99);
    let second_edit_engine = engine.clone();
    let second_edit_task =
        tokio::spawn(async move { second_edit_engine.edit_region(region_id, second_edit).await });
    wait_worker_recv_event(&mut request_rx).await;

    let third_file_id = FileId::random();
    let third_edit = test_region_edit(region.region_id, third_file_id);
    let third_edit_engine = engine.clone();
    let third_edit_task =
        tokio::spawn(async move { third_edit_engine.edit_region(region_id, third_edit).await });
    wait_worker_recv_event(&mut request_rx).await;

    drop(manifest_guard);

    first_edit_task.await.unwrap().unwrap();
    second_edit_task.await.unwrap().unwrap();
    third_edit_task.await.unwrap().unwrap();

    // Because the second edit is not mergeable, the third edit runs separately
    // and receives the next committed sequence.
    assert_eq!(Some(1), region_file_sequence(&region, first_file_id));
    assert_eq!(Some(2), region_file_sequence(&region, second_file_id));
    assert_eq!(Some(3), region_file_sequence(&region, third_file_id));
}

#[tokio::test]
async fn test_failed_region_edit_preserves_sequence() {
    let mut env = TestEnv::new().await;
    let engine = env
        .create_engine(MitoConfig {
            schedule_compaction_after_edit: false,
            ..Default::default()
        })
        .await;
    let region_id = RegionId::new(1, 1);
    engine
        .handle_request(
            region_id,
            RegionRequest::Create(CreateRequestBuilder::new().build()),
        )
        .await
        .unwrap();
    let region = engine.get_region(region_id).unwrap();
    region.version_control.update_last_sequence(2);
    let manifest_guard = region.manifest_ctx.manifest_manager.write().await;
    let (tx, rx) = oneshot::channel();
    engine
        .inner
        .workers
        .submit_to_worker(
            region_id,
            WorkerRequest::EditRegion(RegionEditRequest::new(
                region_id,
                test_region_edit(region_id, FileId::random()),
                false,
                tx,
            )),
        )
        .await
        .unwrap();
    // Sync fails before taking the manifest lock, after the edit starts.
    assert!(
        engine
            .sync_region(region_id, RegionManifestInfo::mito(0, 0, 0).into())
            .await
            .is_err()
    );
    assert_eq!(region.state(), RegionState::Leader(LeaderState::EDITING));
    assert_eq!(region.version_control.current().last_sequence, 3);
    assert_eq!(region.version_control.committed_sequence(), 0);
    region.set_role(RegionRole::Follower);
    drop(manifest_guard);
    assert!(rx.await.unwrap().is_err());
    assert_eq!(region.version_control.current().last_sequence, 3);
    assert_eq!(region.version_control.committed_sequence(), 0);

    region.set_role(RegionRole::Leader);
    let file_id = FileId::random();
    engine
        .edit_region(region_id, test_region_edit(region_id, file_id))
        .await
        .unwrap();
    assert_eq!(region_file_sequence(&region, file_id), Some(4));
    let current = region.version_control.current();
    assert_eq!((current.last_sequence, current.committed_sequence), (4, 4));
}

#[tokio::test]
async fn test_region_edit_clears_preserve_row_sequence() {
    let mut env = TestEnv::new().await;
    let (engine, _) = create_engine_with_request_listener(&mut env).await;

    let region_id = RegionId::new(1, 1);
    engine
        .handle_request(
            region_id,
            RegionRequest::Create(CreateRequestBuilder::new().build()),
        )
        .await
        .unwrap();
    let region = engine.get_region(region_id).unwrap();

    let file_id = FileId::random();
    let mut edit = test_region_edit(region.region_id, file_id);
    // The caller claims the file preserves per-row sequences...
    edit.files_to_add[0].make_mut().preserve_row_sequence = true;

    engine.edit_region(region.region_id, edit).await.unwrap();

    // ...but a generic region edit assigns a new destination sequence domain
    // without proving or rewriting the physical per-row sequence column, so the
    // marker must be cleared while the assigned sequence stays committed + 1.
    let version = region.version();
    let file = version.ssts.levels()[0]
        .files
        .iter()
        .find(|(id, _)| **id == file_id)
        .unwrap()
        .1;
    assert!(!file.meta_ref().preserve_row_sequence);
    assert_eq!(Some(1), file.meta_ref().sequence.map(|s| s.get()));
}

#[tokio::test]
async fn test_region_edit_clears_row_sequence_provenance() {
    use crate::sst::file::RowSequenceProvenance;

    let mut env = TestEnv::new().await;
    let (engine, _) = create_engine_with_request_listener(&mut env).await;

    let region_id = RegionId::new(1, 1);
    engine
        .handle_request(
            region_id,
            RegionRequest::Create(CreateRequestBuilder::new().build()),
        )
        .await
        .unwrap();
    let region = engine.get_region(region_id).unwrap();

    let file_id = FileId::random();
    let mut edit = test_region_edit(region.region_id, file_id);
    // The caller claims the file carries this region's allocator numbers...
    edit.files_to_add[0].make_mut().row_sequence_provenance = Some(RowSequenceProvenance::Original);

    engine.edit_region(region.region_id, edit).await.unwrap();

    // ...but a generic region edit installs an object this region never saw, so the claim is
    // dropped from the version and from the manifest a reopen rebuilds it from.
    let version = region.version();
    let file = version.ssts.levels()[0]
        .files
        .iter()
        .find(|(id, _)| **id == file_id)
        .unwrap()
        .1;
    assert_eq!(None, file.meta_ref().row_sequence_provenance);
    assert!(!file.meta_ref().has_original_row_sequences());
    let manifest = region.manifest_ctx.manifest().await;
    assert_eq!(
        None, manifest.files[&file_id].row_sequence_provenance,
        "the persisted metadata must agree with the version"
    );
}

/// A region's own indexed, proved L0 file re-imported through the external edit API. The proof is
/// a statement about bytes this region already shows, so re-admission keeps it rather than taking
/// the cleared copy the caller sent.
#[tokio::test]
async fn test_reimport_of_own_l0_meta_keeps_the_visible_proof() {
    use crate::sst::file::RowSequenceProvenance;
    use crate::test_util::{build_rows_for_key, flush_region, reopen_region};

    let mut env = TestEnv::new().await;
    let engine = env
        .create_engine(MitoConfig {
            schedule_compaction_after_edit: false,
            ..Default::default()
        })
        .await;
    let region_id = RegionId::new(1, 1);
    let request = CreateRequestBuilder::new()
        .insert_option("append_mode", "true")
        .insert_option("preserve_row_sequence", "true")
        .build_with_index();
    let schema = rows_schema(&request);
    let table_dir = request.table_dir.clone();
    let options = request.options.clone();
    engine
        .handle_request(region_id, RegionRequest::Create(request))
        .await
        .unwrap();
    put_rows(
        &engine,
        region_id,
        Rows {
            schema,
            rows: build_rows_for_key("a", 0, 3, 0),
        },
    )
    .await;
    flush_region(&engine, region_id, None).await;

    let region = engine.get_region(region_id).unwrap();
    let before = region.version().ssts.levels()[0]
        .files()
        .next()
        .expect("the flush writes one file")
        .clone();
    let own_meta = before.meta_ref().clone();
    assert!(own_meta.has_original_row_sequences());
    assert!(own_meta.exists_index());
    assert!(!own_meta.dedup_marker_trusted);

    let mut resubmitted = own_meta.clone();
    resubmitted.row_sequence_provenance = None;
    engine
        .edit_region(
            region_id,
            RegionEdit {
                files_to_add: vec![resubmitted.clone().into()],
                ..Default::default()
            },
        )
        .await
        .unwrap();

    let version = region.version();
    let after = &version.ssts.levels()[0].files[&resubmitted.file_id];
    assert_eq!(
        Some(RowSequenceProvenance::Original),
        after.meta_ref().row_sequence_provenance,
        "the visible object keeps the proof it already states"
    );
    assert!(after.meta_ref().has_original_row_sequences());
    assert_eq!(before.index_id(), after.index_id());
    assert_eq!(
        before.meta_ref().index_version,
        after.meta_ref().index_version
    );
    let manifest = region.manifest_ctx.manifest().await;
    assert_eq!(
        Some(RowSequenceProvenance::Original),
        manifest.files[&resubmitted.file_id].row_sequence_provenance,
        "the caller states nothing about the bytes the region already shows"
    );

    reopen_region(&engine, region_id, table_dir, false, options).await;
    let reopened = engine.get_region(region_id).unwrap();
    let manifest = reopened.manifest_ctx.manifest().await;
    assert_eq!(
        Some(RowSequenceProvenance::Original),
        manifest.files[&resubmitted.file_id].row_sequence_provenance,
        "a reopen rebuilds the version from this manifest, so the proof survives"
    );
    assert_eq!(
        Some(RowSequenceProvenance::Original),
        reopened.version().ssts.levels()[0].files[&resubmitted.file_id]
            .meta_ref()
            .row_sequence_provenance
    );
}

#[tokio::test]
async fn test_external_edit_rejects_same_file_at_different_levels() {
    let mut env = TestEnv::new().await;
    let engine = env
        .create_engine(MitoConfig {
            schedule_compaction_after_edit: false,
            ..Default::default()
        })
        .await;
    let region_id = RegionId::new(1, 1);
    engine
        .handle_request(
            region_id,
            RegionRequest::Create(CreateRequestBuilder::new().build()),
        )
        .await
        .unwrap();
    let region = engine.get_region(region_id).unwrap();
    let file = FileMeta {
        region_id,
        file_id: FileId::random(),
        file_size: 123,
        json2_path_stats_trusted: true,
        ..Default::default()
    };
    let mut moved = file.clone();
    moved.level = 1;
    let before = region.manifest_ctx.manifest().await;
    let sequence = region.version_control.current().last_sequence;
    let bytes = region.region_statistic().ingested_parquet_bytes;
    for files in [
        vec![file.clone(), moved.clone()],
        vec![moved.clone(), file.clone()],
    ] {
        let error = engine
            .edit_region(
                region_id,
                RegionEdit {
                    files_to_add: files.into_iter().map(Into::into).collect(),
                    ..Default::default()
                },
            )
            .await
            .unwrap_err();
        assert_eq!(error.status_code(), StatusCode::InvalidArguments);
        let after = region.manifest_ctx.manifest().await;
        assert_eq!(after.manifest_version, before.manifest_version);
        assert!(after.files.is_empty());
        assert!(
            region
                .version()
                .ssts
                .levels()
                .iter()
                .all(|level| level.files.is_empty())
        );
        assert_eq!(region.version_control.current().last_sequence, sequence);
        assert_eq!(region.region_statistic().ingested_parquet_bytes, bytes);
    }

    let error = engine
        .edit_region(
            region_id,
            RegionEdit {
                files_to_add: vec![file.clone().into()],
                files_to_remove: vec![moved.clone()],
                ..Default::default()
            },
        )
        .await
        .unwrap_err();
    assert_eq!(error.status_code(), StatusCode::InvalidArguments);
    let after = region.manifest_ctx.manifest().await;
    assert_eq!(after.manifest_version, before.manifest_version);
    assert!(after.files.is_empty());
    assert_eq!(region.version_control.current().last_sequence, sequence);

    engine
        .edit_region(
            region_id,
            RegionEdit {
                files_to_add: vec![file.clone().into(), file.clone().into()],
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let before_retry = region.manifest_ctx.manifest().await;
    assert_eq!(before_retry.files.len(), 1);
    assert!(!before_retry.files[&file.file_id].json2_path_stats_trusted);
    let version = region.version();
    assert_eq!(
        version
            .ssts
            .levels()
            .iter()
            .map(|level| level.files().count())
            .sum::<usize>(),
        1
    );
    assert_eq!(
        version.ssts.levels()[0].files[&file.file_id].meta_ref(),
        before_retry.files[&file.file_id].as_ref()
    );
    let sequence = region.version_control.current().last_sequence;
    let mut foreign_moved = moved.clone();
    foreign_moved.region_id = RegionId::new(region_id.table_id(), region_id.region_number() + 1);
    for (added, removed) in [
        (None, moved.clone()),
        (Some(file.clone()), moved.clone()),
        (None, foreign_moved.clone()),
        (Some(file.clone()), foreign_moved),
    ] {
        let error = engine
            .edit_region(
                region_id,
                RegionEdit {
                    files_to_add: added.into_iter().map(Into::into).collect(),
                    files_to_remove: vec![removed],
                    ..Default::default()
                },
            )
            .await
            .unwrap_err();
        assert_eq!(error.status_code(), StatusCode::InvalidArguments);
        let after = region.manifest_ctx.manifest().await;
        assert_eq!(after.manifest_version, before_retry.manifest_version);
        assert_eq!(after.files, before_retry.files);
        let version = region.version();
        assert_eq!(
            version
                .ssts
                .levels()
                .iter()
                .map(|level| level.files().count())
                .sum::<usize>(),
            1
        );
        assert_eq!(
            version.ssts.levels()[0].files[&file.file_id].meta_ref(),
            before_retry.files[&file.file_id].as_ref()
        );
        assert_eq!(region.version_control.current().last_sequence, sequence);
        assert_eq!(region.region_statistic().ingested_parquet_bytes, bytes);
    }
    engine.ingest_ssts(region_id, vec![moved], 0).await.unwrap();
    let after_retry = region.manifest_ctx.manifest().await;
    assert_eq!(after_retry.manifest_version, before_retry.manifest_version);
    assert_eq!(
        after_retry.files[&file.file_id],
        before_retry.files[&file.file_id]
    );
    assert_eq!(region.version_control.current().last_sequence, sequence);
    assert_eq!(region.region_statistic().ingested_parquet_bytes, bytes);
    let version = region.version();
    assert_eq!(
        version
            .ssts
            .levels()
            .iter()
            .map(|level| level.files().count())
            .sum::<usize>(),
        1
    );
    assert_eq!(
        version.ssts.levels()[0].files[&file.file_id].meta_ref(),
        after_retry.files[&file.file_id].as_ref()
    );
    let mut foreign = file.clone();
    foreign.region_id = RegionId::new(region_id.table_id(), region_id.region_number() + 1);
    foreign.level = 1;
    engine
        .edit_region(
            region_id,
            RegionEdit {
                files_to_add: vec![foreign.clone().into()],
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let manifest = region.manifest_ctx.manifest().await;
    let version = region.version();
    assert_eq!(manifest.files[&file.file_id].region_id, foreign.region_id);
    assert_eq!(manifest.files[&file.file_id].level, 1);
    assert_eq!(
        version
            .ssts
            .levels()
            .iter()
            .map(|level| level.files().count())
            .sum::<usize>(),
        1
    );
    assert_eq!(
        version.ssts.levels()[1].files[&file.file_id].meta_ref(),
        manifest.files[&file.file_id].as_ref()
    );
    engine.stop().await.unwrap();
}

#[rstest::rstest]
#[case::edit(false, false, false, false)]
#[case::edit_before_flush_notification(false, true, false, false)]
#[case::cross_level_before_flush_notification(false, true, true, false)]
#[case::untrusted_cross_level_before_flush_notification(false, true, true, true)]
#[case::untrusted_cross_level_ingest_before_flush_notification(true, true, true, true)]
#[case::ingest_retry(true, false, false, false)]
#[tokio::test]
async fn test_json2_path_stats_trust_for_same_id(
    #[case] ingest: bool,
    #[case] delay_flush: bool,
    #[case] cross_level: bool,
    #[case] non_json: bool,
) {
    use api::helper::encode_json_value;
    use api::v1::helper::row;
    use api::v1::value::ValueData;
    use common_base::Plugins;
    use datatypes::extension::json::{Json2ExtensionType, JsonMetadata};
    use datatypes::json::JsonSettings;
    use datatypes::json::value::JsonValue;
    use datatypes::prelude::ConcreteDataType;
    use datatypes::types::json_type::JsonNativeType;
    use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
    use store_api::ManifestVersion;
    use tokio::sync::Notify;

    use crate::engine::region_hook::{RegionHook, RegionHookRef};
    use crate::manifest::action::{RegionMetaAction, RegionMetaActionList};
    use crate::sst::parquet::json_path_stats::PathStats;
    use crate::test_util::{flush_region, reopen_region};

    #[derive(Debug, Default)]
    struct PauseFlush {
        committed: Notify,
        resume: Notify,
    }

    #[async_trait::async_trait]
    impl RegionHook for PauseFlush {
        async fn on_manifest_updated(
            &self,
            _region_id: RegionId,
            actions: &RegionMetaActionList,
            _version: ManifestVersion,
        ) {
            if actions.actions.iter().any(|action| {
                matches!(action, RegionMetaAction::Edit(edit) if edit.flushed_entry_id.is_some())
            }) {
                self.committed.notify_one();
                self.resume.notified().await;
            }
        }
    }

    let mut env = TestEnv::new().await;
    let plugins = Plugins::new();
    let hook = Arc::new(PauseFlush::default());
    if delay_flush {
        plugins.insert(hook.clone() as RegionHookRef);
    }
    let engine = env
        .create_engine_with_plugins(
            MitoConfig {
                schedule_compaction_after_edit: false,
                ..Default::default()
            },
            plugins,
        )
        .await;
    let region_id = RegionId::new(1, 1);
    let mut builder = CreateRequestBuilder::new()
        .insert_option("append_mode", "true")
        .insert_option("memtable.type", "bulk")
        .insert_option("sst_format", "flat");
    if !non_json {
        builder = builder.field_datatype(ConcreteDataType::json2(JsonNativeType::object()));
    }
    let mut request = builder.build_with_index();
    if !non_json {
        request.column_metadatas[1]
            .column_schema
            .with_extension_type(&Json2ExtensionType::new(Arc::new(JsonMetadata::new(
                JsonSettings::try_new(vec![], Some(0)).unwrap(),
            ))));
    }
    let schema = rows_schema(&request);
    let table_dir = request.table_dir.clone();
    let options = request.options.clone();
    engine
        .handle_request(region_id, RegionRequest::Create(request))
        .await
        .unwrap();
    put_rows(
        &engine,
        region_id,
        Rows {
            schema,
            rows: if non_json {
                build_rows(0, 1)
            } else {
                vec![row(vec![
                    ValueData::StringValue("a".to_string()),
                    ValueData::JsonValue(encode_json_value(JsonValue::from(
                        serde_json::json!({"m": 7}),
                    ))),
                    ValueData::TimestampMillisecondValue(1000),
                ])]
            },
        },
    )
    .await;
    let pending_flush = if delay_flush {
        let engine = engine.clone();
        let task = tokio::spawn(async move { flush_region(&engine, region_id, None).await });
        tokio::time::timeout(Duration::from_secs(10), hook.committed.notified())
            .await
            .unwrap();
        Some(task)
    } else {
        flush_region(&engine, region_id, None).await;
        None
    };
    let region = engine.get_region(region_id).unwrap();
    let before = region.manifest_ctx.manifest().await;
    let file = before.files.values().next().unwrap().as_ref().clone();
    assert_eq!(file.json2_path_stats_trusted, !non_json);
    assert!(!file.dedup_marker_trusted);
    if !non_json {
        assert!(file.exists_index());
        let bytes = region
            .access_layer
            .object_store()
            .read(&file.file_path(
                region.access_layer.table_dir(),
                region.access_layer.path_type(),
            ))
            .await
            .unwrap()
            .to_bytes();
        let reader = ParquetRecordBatchReaderBuilder::try_new(bytes).unwrap();
        assert!(PathStats::from_metadata(reader.metadata()).is_some());
    }
    let saved_sequence = region.version_control.current().last_sequence;
    let saved_bytes = region.region_statistic().ingested_parquet_bytes;
    let old_handle = if delay_flush {
        assert!(
            region
                .version()
                .ssts
                .levels()
                .iter()
                .all(|level| !level.files.contains_key(&file.file_id))
        );
        None
    } else {
        Some(region.version().ssts.levels()[0].files[&file.file_id].clone())
    };

    if !delay_flush {
        let mut moved = file.clone();
        moved.level = 1;
        for remove in [false, true] {
            let error = engine
                .edit_region(
                    region_id,
                    RegionEdit {
                        files_to_add: vec![moved.clone().into()],
                        files_to_remove: if remove { vec![file.clone()] } else { vec![] },
                        ..Default::default()
                    },
                )
                .await
                .unwrap_err();
            assert_eq!(error.status_code(), StatusCode::InvalidArguments);
            let after = region.manifest_ctx.manifest().await;
            assert_eq!(after.manifest_version, before.manifest_version);
            assert_eq!(after.files.len(), 1);
            assert_eq!(after.files[&file.file_id].as_ref(), &file);
            let version = region.version();
            assert_eq!(
                version
                    .ssts
                    .levels()
                    .iter()
                    .map(|level| level.files().count())
                    .sum::<usize>(),
                1
            );
            assert_eq!(
                version.ssts.levels()[0].files[&file.file_id].meta_ref(),
                &file
            );
            assert_eq!(
                region.version_control.current().last_sequence,
                saved_sequence
            );
        }
    }

    let expected_level = file.level;
    let expected_trust = (!cross_level && ingest) || (cross_level && file.json2_path_stats_trusted);
    if ingest {
        let mut retry = file.clone();
        retry.file_size += 1;
        retry.sequence = None;
        retry.json2_path_stats_trusted = false;
        if cross_level {
            retry.level = 1;
        }
        let result = engine
            .ingest_ssts(
                region_id,
                vec![retry],
                region.metadata().partition_expr_version,
            )
            .await;
        if cross_level {
            assert_eq!(
                result.unwrap_err().status_code(),
                StatusCode::InvalidArguments
            );
        } else {
            result.unwrap();
        }
        let after = region.manifest_ctx.manifest().await;
        assert_eq!(after.manifest_version, before.manifest_version);
        assert_eq!(after.files, before.files);
        assert_eq!(after.files[&file.file_id].as_ref(), &file);
        if !cross_level {
            assert_eq!(
                region.version().ssts.levels()[0].files[&file.file_id].meta_ref(),
                &file
            );
            assert_eq!(
                region.version_control.current().last_sequence,
                saved_sequence
            );
        }
        assert_eq!(
            region.region_statistic().ingested_parquet_bytes,
            saved_bytes
        );
    } else {
        if cross_level {
            let mut removed = file.clone();
            removed.level = 1;
            let error = engine
                .edit_region(
                    region_id,
                    RegionEdit {
                        files_to_remove: vec![removed],
                        ..Default::default()
                    },
                )
                .await
                .unwrap_err();
            assert_eq!(error.status_code(), StatusCode::InvalidArguments);
            let after = region.manifest_ctx.manifest().await;
            assert_eq!(after.manifest_version, before.manifest_version);
            assert_eq!(after.files, before.files);
        }
        let mut imported = file.clone();
        if cross_level {
            imported.level = 1;
        }
        let result = engine
            .edit_region(
                region_id,
                RegionEdit {
                    files_to_add: vec![imported.into()],
                    ..Default::default()
                },
            )
            .await;
        if cross_level {
            let error = result.unwrap_err();
            assert_eq!(error.status_code(), StatusCode::InvalidArguments);
            let after = region.manifest_ctx.manifest().await;
            assert_eq!(after.manifest_version, before.manifest_version);
            assert_eq!(after.files, before.files);
            assert_eq!(after.files[&file.file_id].as_ref(), &file);
        } else {
            result.unwrap();
        }
    }
    if let Some(task) = pending_flush {
        hook.resume.notify_one();
        task.await.unwrap();
    }
    if let Some(old_handle) = old_handle {
        assert!(old_handle.meta_ref().json2_path_stats_trusted);
        assert!(!old_handle.dedup_marker_trusted());
    }
    for reopened in [false, true] {
        if reopened {
            reopen_region(&engine, region_id, table_dir.clone(), true, options.clone()).await;
        }
        let region = engine.get_region(region_id).unwrap();
        let manifest = region.manifest_ctx.manifest().await;
        let version = region.version();
        assert_eq!(manifest.files.len(), 1);
        assert_eq!(manifest.files[&file.file_id].level, expected_level);
        assert_eq!(
            manifest.files[&file.file_id].json2_path_stats_trusted,
            expected_trust
        );
        assert_eq!(
            version
                .ssts
                .levels()
                .iter()
                .map(|level| level.files().count())
                .sum::<usize>(),
            1
        );
        let handle = &version.ssts.levels()[expected_level as usize].files[&file.file_id];
        assert_eq!(handle.meta_ref().json2_path_stats_trusted, expected_trust);
        assert_eq!(handle.meta_ref(), manifest.files[&file.file_id].as_ref());
        assert!(!handle.dedup_marker_trusted());
        assert_eq!(handle.index_id(), file.index_id());
        if expected_trust {
            assert_eq!(handle.meta_ref(), &file);
        }
    }
    engine.stop().await.unwrap();
}

async fn wait_until_region_is_in_editing(region: &MitoRegionRef) {
    tokio::time::timeout(Duration::from_secs(3), async {
        while region.state() != RegionState::Leader(LeaderState::EDITING) {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
}

fn region_file_sequence(region: &MitoRegionRef, file_id: FileId) -> Option<u64> {
    region.version().ssts.levels()[0]
        .files
        .iter()
        .find(|(id, _)| **id == file_id)
        .and_then(|(_, file)| file.meta_ref().sequence)
        .map(|sequence| sequence.get())
}

struct RecvRequestListener {
    tx: mpsc::UnboundedSender<usize>,
}

impl EventListener for RecvRequestListener {
    fn on_recv_requests(&self, request_num: usize) {
        let _ = self.tx.send(request_num);
    }
}

async fn create_engine_with_request_listener(
    env: &mut TestEnv,
) -> (MitoEngine, mpsc::UnboundedReceiver<usize>) {
    let (tx, rx) = mpsc::unbounded_channel();
    let engine = env
        .create_engine_with(
            MitoConfig::default(),
            None,
            Some(Arc::new(RecvRequestListener { tx })),
            None,
        )
        .await;
    (engine, rx)
}

fn drain_worker_recv_events(rx: &mut mpsc::UnboundedReceiver<usize>) {
    while rx.try_recv().is_ok() {}
}

async fn wait_worker_recv_event(rx: &mut mpsc::UnboundedReceiver<usize>) {
    tokio::time::timeout(Duration::from_secs(3), rx.recv())
        .await
        .unwrap()
        .unwrap();
}

fn test_region_edit(region_id: RegionId, file_id: FileId) -> RegionEdit {
    RegionEdit {
        files_to_add: vec![
            FileMeta {
                region_id,
                file_id,
                level: 0,
                ..Default::default()
            }
            .into(),
        ],
        files_to_remove: vec![],
        timestamp_ms: None,
        compaction_time_window: None,
        flushed_entry_id: None,
        flushed_sequence: None,
        committed_sequence: None,
        ..Default::default()
    }
}

fn build_bulk_insert_request(
    region_id: RegionId,
    start: usize,
    end: usize,
) -> RegionBulkInsertsRequest {
    let schema = Arc::new(Schema::new(vec![
        Field::new("tag_0", DataType::Utf8, true),
        Field::new("field_0", DataType::Float64, true),
        Field::new(
            "ts",
            DataType::Timestamp(TimeUnit::Millisecond, None),
            false,
        ),
    ]));
    let tag = Arc::new(StringArray::from_iter_values(
        (start..end).map(|value| value.to_string()),
    )) as ArrayRef;
    let field = Arc::new(Float64Array::from_iter_values(
        (start..end).map(|value| value as f64),
    )) as ArrayRef;
    let ts = Arc::new(TimestampMillisecondArray::from_iter_values(
        (start..end).map(|value| value as i64 * 1000),
    )) as ArrayRef;
    let payload = DfRecordBatch::try_new(schema, vec![tag, field, ts]).unwrap();
    let (schema, record_batch) = encode_to_flight_data(payload.clone());

    RegionBulkInsertsRequest {
        skip_wal: false,
        region_id,
        payload,
        raw_data: ArrowIpc {
            schema: schema.data_header,
            data_header: record_batch.data_header,
            payload: record_batch.data_body,
        },
        partition_expr_version: None,
        aligned_schema_version: None,
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_edit_region_concurrently() {
    test_edit_region_concurrently_with_format(false).await;
    test_edit_region_concurrently_with_format(true).await;
}

async fn test_edit_region_concurrently_with_format(flat_format: bool) {
    const EDITS_PER_TASK: usize = 10;
    let tasks_count = 10;

    // A task that creates SST files and edits the region with them.
    struct Task {
        region: MitoRegionRef,
        ssts: Vec<FileMeta>,
    }

    impl Task {
        async fn create_ssts(&mut self, object_store: &ObjectStore) {
            for _ in 0..EDITS_PER_TASK {
                let file = FileMeta {
                    region_id: self.region.region_id,
                    file_id: FileId::random(),
                    level: 0,
                    ..Default::default()
                };
                object_store
                    .write(
                        &format!("{}/{}.parquet", self.region.table_dir(), file.file_id),
                        b"x".as_slice(),
                    )
                    .await
                    .unwrap();
                self.ssts.push(file);
            }
        }

        async fn edit_region(self, engine: MitoEngine) {
            for sst in self.ssts {
                let edit = RegionEdit {
                    files_to_add: vec![sst.into()],
                    files_to_remove: vec![],
                    timestamp_ms: None,
                    compaction_time_window: None,
                    flushed_entry_id: None,
                    flushed_sequence: None,
                    committed_sequence: None,
                    ..Default::default()
                };
                engine
                    .edit_region(self.region.region_id, edit)
                    .await
                    .unwrap();
            }
        }
    }

    let mut env = TestEnv::new().await;
    let engine = env
        .create_engine(MitoConfig {
            default_flat_format: flat_format,
            // Suppress the compaction to not impede the speed of this kinda stress testing.
            min_compaction_interval: Duration::from_secs(60 * 60),
            ..Default::default()
        })
        .await;

    let region_id = RegionId::new(1, 1);
    engine
        .handle_request(
            region_id,
            RegionRequest::Create(CreateRequestBuilder::new().build()),
        )
        .await
        .unwrap();
    let region = engine.get_region(region_id).unwrap();

    let mut tasks = Vec::with_capacity(tasks_count);
    let object_store = env.get_object_store().unwrap();
    for _ in 0..tasks_count {
        let mut task = Task {
            region: region.clone(),
            ssts: Vec::new(),
        };
        task.create_ssts(&object_store).await;
        tasks.push(task);
    }

    let mut futures = Vec::with_capacity(tasks_count);
    let barrier = Arc::new(Barrier::new(tasks_count));
    for task in tasks {
        futures.push(tokio::spawn({
            let barrier = barrier.clone();
            let engine = engine.clone();
            async move {
                barrier.wait().await;
                task.edit_region(engine).await;
            }
        }));
    }
    futures::future::join_all(futures).await;

    assert_eq!(
        region.version().ssts.levels()[0].files.len(),
        tasks_count * EDITS_PER_TASK
    );
}

#[tokio::test]
async fn test_alter_precedes_edit_backlog() {
    use store_api::region_request::{AddColumn, AlterKind, RegionAlterRequest};
    use tokio::sync::Notify;
    struct Listener {
        tx: mpsc::UnboundedSender<usize>,
        altering: Notify,
        release: Notify,
        flushing: Notify,
        release_flush: Notify,
    }
    #[async_trait::async_trait]
    impl EventListener for Listener {
        fn on_recv_requests(&self, count: usize) {
            let _ = self.tx.send(count);
        }
        async fn on_flush_begin(&self, _: RegionId) {
            self.flushing.notify_one();
            self.release_flush.notified().await;
        }
        async fn on_notify_region_change_result_begin(&self, _: RegionId) {
            self.altering.notify_one();
            self.release.notified().await;
        }
    }
    for (dirty, invalid) in [(false, false), (true, false), (false, true)] {
        let mut env = TestEnv::new().await;
        let (tx, mut rx) = mpsc::unbounded_channel();
        let listener = Arc::new(Listener {
            tx,
            altering: Notify::new(),
            release: Notify::new(),
            flushing: Notify::new(),
            release_flush: Notify::new(),
        });
        let engine = env
            .create_engine_with(
                MitoConfig {
                    schedule_compaction_after_edit: false,
                    ..Default::default()
                },
                None,
                Some(listener.clone()),
                None,
            )
            .await;
        let region_id = RegionId::new(1, 1);
        let create = CreateRequestBuilder::new().build();
        let schema = rows_schema(&create);
        engine
            .handle_request(region_id, RegionRequest::Create(create))
            .await
            .unwrap();
        if dirty {
            crate::test_util::put_rows(
                &engine,
                region_id,
                Rows {
                    schema,
                    rows: build_rows(0, 1),
                },
            )
            .await;
        }
        let region = engine.get_region(region_id).unwrap();
        let guard = region.manifest_ctx.manifest_manager.write().await;
        let e = engine.clone();
        let first = tokio::spawn(async move {
            e.edit_region(region_id, test_region_edit(region_id, FileId::random()))
                .await
        });
        wait_until_region_is_in_editing(&region).await;
        drain_worker_recv_events(&mut rx);
        let file_id = FileId::random();
        let e = engine.clone();
        let queued = tokio::spawn(async move {
            e.edit_region(region_id, test_region_edit(region_id, file_id))
                .await
        });
        wait_worker_recv_event(&mut rx).await;
        let e = engine.clone();
        let alter = tokio::spawn(async move {
            e.handle_request(
                region_id,
                RegionRequest::Alter(RegionAlterRequest {
                    kind: AlterKind::AddColumns {
                        columns: vec![AddColumn {
                            column_metadata: store_api::metadata::ColumnMetadata {
                                column_schema: datatypes::schema::ColumnSchema::new(
                                    if invalid { "ts" } else { "new_field" },
                                    datatypes::data_type::ConcreteDataType::float64_datatype(),
                                    true,
                                ),
                                semantic_type: api::v1::SemanticType::Field,
                                column_id: 100,
                            },
                            location: None,
                        }],
                    },
                }),
            )
            .await
        });
        wait_worker_recv_event(&mut rx).await;
        drop(guard);
        let late = if dirty {
            tokio::time::timeout(Duration::from_secs(10), listener.flushing.notified())
                .await
                .unwrap();
            drain_worker_recv_events(&mut rx);
            let e = engine.clone();
            let task = tokio::spawn(async move {
                e.edit_region(region_id, test_region_edit(region_id, FileId::random()))
                    .await
            });
            wait_worker_recv_event(&mut rx).await;
            listener.release_flush.notify_one();
            Some(task)
        } else {
            None
        };
        if invalid {
            assert!(alter.await.unwrap().is_err());
            first.await.unwrap().unwrap();
            tokio::time::timeout(Duration::from_secs(10), queued)
                .await
                .unwrap()
                .unwrap()
                .unwrap();
            continue;
        }
        tokio::time::timeout(Duration::from_secs(10), listener.altering.notified())
            .await
            .unwrap();
        assert_eq!(None, region_file_sequence(&region, file_id));
        assert!(!queued.is_finished());
        assert!(late.as_ref().is_none_or(|task| !task.is_finished()));
        // Queue another ALTER while the first is waiting to notify the worker.
        drain_worker_recv_events(&mut rx);
        let e = engine.clone();
        let second_alter = tokio::spawn(async move {
            e.handle_request(
                region_id,
                RegionRequest::Alter(RegionAlterRequest {
                    kind: AlterKind::AddColumns {
                        columns: vec![AddColumn {
                            column_metadata: store_api::metadata::ColumnMetadata {
                                column_schema: datatypes::schema::ColumnSchema::new(
                                    "new_field_2",
                                    datatypes::data_type::ConcreteDataType::float64_datatype(),
                                    true,
                                ),
                                semantic_type: api::v1::SemanticType::Field,
                                column_id: 101,
                            },
                            location: None,
                        }],
                    },
                }),
            )
            .await
        });
        wait_worker_recv_event(&mut rx).await;
        listener.release.notify_one();
        tokio::time::timeout(Duration::from_secs(10), alter)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        tokio::time::timeout(Duration::from_secs(10), listener.altering.notified())
            .await
            .unwrap();
        // Completing the first ALTER must hand off to the next ALTER before edits.
        assert_eq!(None, region_file_sequence(&region, file_id));
        assert!(!queued.is_finished());
        assert!(late.as_ref().is_none_or(|task| !task.is_finished()));
        listener.release.notify_one();
        tokio::time::timeout(Duration::from_secs(10), second_alter)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        let metadata = region.metadata();
        assert_eq!(metadata.column_by_name("new_field").unwrap().column_id, 100);
        assert_eq!(
            metadata.column_by_name("new_field_2").unwrap().column_id,
            101
        );
        first.await.unwrap().unwrap();
        tokio::time::timeout(Duration::from_secs(10), queued)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert!(region_file_sequence(&region, file_id).is_some());
        if let Some(late) = late {
            tokio::time::timeout(Duration::from_secs(10), late)
                .await
                .unwrap()
                .unwrap()
                .unwrap();
        }
    }
}

#[tokio::test]
async fn test_drop_rejects_alter_and_edit_queues_after_flush_commit() {
    use store_api::region_request::{
        AddColumn, AlterKind, RegionAlterRequest, RegionDropRequest, RegionFlushRequest,
    };
    use tokio::sync::Notify;

    struct Listener {
        tx: mpsc::UnboundedSender<usize>,
        committing: Notify,
        release: Notify,
    }

    #[async_trait::async_trait]
    impl EventListener for Listener {
        fn on_recv_requests(&self, count: usize) {
            let _ = self.tx.send(count);
        }

        async fn on_flush_commit_begin(&self, _: RegionId) {
            self.committing.notify_one();
            self.release.notified().await;
        }
    }

    let mut env = TestEnv::new().await;
    let (tx, mut rx) = mpsc::unbounded_channel();
    let listener = Arc::new(Listener {
        tx,
        committing: Notify::new(),
        release: Notify::new(),
    });
    let engine = env
        .create_engine_with(MitoConfig::default(), None, Some(listener.clone()), None)
        .await;
    let region_id = RegionId::new(1, 1);
    let create = CreateRequestBuilder::new().build();
    let schema = rows_schema(&create);
    engine
        .handle_request(region_id, RegionRequest::Create(create))
        .await
        .unwrap();
    crate::test_util::put_rows(
        &engine,
        region_id,
        Rows {
            schema,
            rows: build_rows(0, 1),
        },
    )
    .await;

    let e = engine.clone();
    let flush = tokio::spawn(async move {
        e.handle_request(
            region_id,
            RegionRequest::Flush(RegionFlushRequest::default()),
        )
        .await
    });
    tokio::time::timeout(Duration::from_secs(10), listener.committing.notified())
        .await
        .unwrap();
    drain_worker_recv_events(&mut rx);

    // DROP can no longer cancel the flush, so it waits for successful completion.
    let e = engine.clone();
    let drop = tokio::spawn(async move {
        e.handle_request(
            region_id,
            RegionRequest::Drop(RegionDropRequest {
                fast_path: false,
                force: false,
                partial_drop: false,
            }),
        )
        .await
    });
    wait_worker_recv_event(&mut rx).await;

    // The first ALTER waits in the flush scheduler; the second uses pending_ddls.
    let mut alters = Vec::new();
    for _ in 0..2 {
        let e = engine.clone();
        alters.push(tokio::spawn(async move {
            e.handle_request(
                region_id,
                RegionRequest::Alter(RegionAlterRequest {
                    kind: AlterKind::AddColumns {
                        columns: vec![AddColumn {
                            column_metadata: store_api::metadata::ColumnMetadata {
                                column_schema: datatypes::schema::ColumnSchema::new(
                                    "new_field",
                                    datatypes::data_type::ConcreteDataType::float64_datatype(),
                                    true,
                                ),
                                semantic_type: api::v1::SemanticType::Field,
                                column_id: 100,
                            },
                            location: None,
                        }],
                    },
                }),
            )
            .await
        }));
        wait_worker_recv_event(&mut rx).await;
    }
    let e = engine.clone();
    let edit = tokio::spawn(async move {
        e.edit_region(region_id, test_region_edit(region_id, FileId::random()))
            .await
    });
    wait_worker_recv_event(&mut rx).await;
    listener.release.notify_one();

    tokio::time::timeout(Duration::from_secs(10), async {
        flush.await.unwrap().unwrap();
        drop.await.unwrap().unwrap();
        assert!(engine.get_region(region_id).is_none());
        for alter in alters {
            let err = alter.await.unwrap().unwrap_err();
            assert_eq!(err.status_code(), StatusCode::RegionNotFound);
        }
        let err = edit.await.unwrap().unwrap_err();
        assert_eq!(err.status_code(), StatusCode::RegionNotFound);
    })
    .await
    .expect("DROP left queued ALTER or edit requests unresolved");
}

/// Submits without awaiting the reply so a test can observe a deferred control request.
async fn submit_control(
    engine: &MitoEngine,
    region_id: RegionId,
    request: crate::request::DdlRequest,
) -> oneshot::Receiver<crate::error::Result<store_api::region_request::AffectedRows>> {
    let (sender, receiver) = oneshot::channel();
    engine
        .inner
        .workers
        .submit_to_worker(
            region_id,
            WorkerRequest::Ddl(crate::request::SenderDdlRequest {
                region_id,
                request,
                sender: sender.into(),
            }),
        )
        .await
        .unwrap();
    receiver
}

#[tokio::test]
async fn test_edit_retirement_rejects_pending_requests() {
    use crate::request::DdlRequest;
    use store_api::region_request::RegionFlushRequest;

    let mut env = TestEnv::new().await;
    let engine = env
        .create_engine(MitoConfig {
            num_workers: 1,
            schedule_compaction_after_edit: false,
            ..Default::default()
        })
        .await;
    let region_id = RegionId::new(1, 1);
    let other_id = RegionId::new(1, 2);
    for id in [region_id, other_id] {
        engine
            .handle_request(
                id,
                RegionRequest::Create(CreateRequestBuilder::new().build()),
            )
            .await
            .unwrap();
    }
    let region = engine.get_region(region_id).unwrap();
    let mut guard = region.manifest_ctx.manifest_manager.write().await;
    let e = engine.clone();
    let edit = tokio::spawn(async move {
        e.edit_region(region_id, test_region_edit(region_id, FileId::random()))
            .await
    });
    wait_until_region_is_in_editing(&region).await;
    let mut flush = submit_control(
        &engine,
        region_id,
        DdlRequest::Flush(RegionFlushRequest::default()),
    )
    .await;
    let (sender, queued_edit) = oneshot::channel();
    engine
        .inner
        .workers
        .submit_to_worker(
            region_id,
            WorkerRequest::EditRegion(RegionEditRequest::new(
                region_id,
                test_region_edit(region_id, FileId::random()),
                true,
                sender,
            )),
        )
        .await
        .unwrap();
    tokio::time::timeout(
        Duration::from_secs(5),
        crate::test_util::flush_region(&engine, other_id, None),
    )
    .await
    .unwrap();
    assert!(matches!(
        flush.try_recv(),
        Err(oneshot::error::TryRecvError::Empty)
    ));

    // A stopped manager without reload pending forces edit completion to retire the region
    // and return early. Its queued requests must finish without another dispatch notification.
    guard.stop().await;
    drop(guard);
    tokio::time::timeout(Duration::from_secs(5), edit)
        .await
        .unwrap()
        .unwrap()
        .unwrap_err();
    let error = tokio::time::timeout(Duration::from_secs(5), flush)
        .await
        .unwrap()
        .unwrap()
        .unwrap_err();
    assert_eq!(StatusCode::RegionNotFound, error.status_code());
    let error = tokio::time::timeout(Duration::from_secs(5), queued_edit)
        .await
        .unwrap()
        .unwrap()
        .unwrap_err();
    assert_eq!(StatusCode::RegionNotFound, error.status_code());
    assert!(!engine.is_region_exists(region_id));
    engine.stop().await.unwrap();
}

#[tokio::test]
async fn test_repartition_flush_waits_for_region_edit() {
    use crate::request::DdlRequest;
    use store_api::region_request::{RegionFlushReason, RegionFlushRequest};

    let mut env = TestEnv::new().await;
    let engine = env
        .create_engine(MitoConfig {
            num_workers: 1,
            schedule_compaction_after_edit: false,
            ..Default::default()
        })
        .await;
    let region_id = RegionId::new(1, 1);
    let other_id = RegionId::new(1, 2);
    for id in [region_id, other_id] {
        engine
            .handle_request(
                id,
                RegionRequest::Create(CreateRequestBuilder::new().build()),
            )
            .await
            .unwrap();
    }
    let region = engine.get_region(region_id).unwrap();
    let guard = region.manifest_ctx.manifest_manager.write().await;
    let e = engine.clone();
    let edit = tokio::spawn(async move {
        e.edit_region(region_id, test_region_edit(region_id, FileId::random()))
            .await
    });
    wait_until_region_is_in_editing(&region).await;
    let mut flush = submit_control(
        &engine,
        region_id,
        DdlRequest::Flush(RegionFlushRequest {
            reason: Some(RegionFlushReason::Repartition),
            ..Default::default()
        }),
    )
    .await;
    // The same worker processes this barrier after admitting the flush. It must remain free
    // to serve another region while the first region's manifest lock is held.
    tokio::time::timeout(
        Duration::from_secs(5),
        crate::test_util::flush_region(&engine, other_id, None),
    )
    .await
    .unwrap();
    let early_reply = flush.try_recv();
    assert!(
        matches!(&early_reply, Err(oneshot::error::TryRecvError::Empty)),
        "flush replied before the edit completed: {early_reply:?}"
    );
    drop(guard);
    tokio::time::timeout(Duration::from_secs(5), edit)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(
        0,
        tokio::time::timeout(Duration::from_secs(5), flush)
            .await
            .unwrap()
            .unwrap()
            .unwrap()
    );
    engine.stop().await.unwrap();
}

#[tokio::test]
async fn test_staging_drains_accepted_edits_before_later_controls() {
    use crate::request::DdlRequest;
    use store_api::region_request::{
        AlterKind, EnterStagingRequest, RegionAlterRequest, RegionFlushRequest, SetRegionOption,
        StagingPartitionDirective,
    };

    let mut env = TestEnv::new().await;
    let engine = env
        .create_engine(MitoConfig {
            num_workers: 1,
            schedule_compaction_after_edit: false,
            ..Default::default()
        })
        .await;
    let region_id = RegionId::new(1, 1);
    let other_id = RegionId::new(1, 2);
    for id in [region_id, other_id] {
        engine
            .handle_request(
                id,
                RegionRequest::Create(CreateRequestBuilder::new().build()),
            )
            .await
            .unwrap();
    }
    let region = engine.get_region(region_id).unwrap();
    let guard = region.manifest_ctx.manifest_manager.write().await;
    let e = engine.clone();
    let first = tokio::spawn(async move {
        e.edit_region(region_id, test_region_edit(region_id, FileId::random()))
            .await
    });
    wait_until_region_is_in_editing(&region).await;
    let file_id = FileId::random();
    let (tx, queued) = oneshot::channel();
    engine
        .inner
        .workers
        .submit_to_worker(
            region_id,
            WorkerRequest::EditRegion(RegionEditRequest::new(
                region_id,
                test_region_edit(region_id, file_id),
                false,
                tx,
            )),
        )
        .await
        .unwrap();
    crate::test_util::flush_region(&engine, other_id, None).await;
    let staging = submit_control(
        &engine,
        region_id,
        DdlRequest::EnterStaging(EnterStagingRequest {
            partition_directive: StagingPartitionDirective::RejectAllWrites,
        }),
    )
    .await;
    let mut alter = submit_control(
        &engine,
        region_id,
        DdlRequest::Alter(RegionAlterRequest {
            kind: AlterKind::SetRegionOptions {
                options: vec![SetRegionOption::SkipWal(false)],
            },
        }),
    )
    .await;
    let mut later = submit_control(
        &engine,
        region_id,
        DdlRequest::Flush(RegionFlushRequest::default()),
    )
    .await;
    crate::test_util::flush_region(&engine, other_id, None).await;
    let err = tokio::time::timeout(
        Duration::from_secs(5),
        engine.edit_region(region_id, test_region_edit(region_id, FileId::random())),
    )
    .await
    .unwrap()
    .unwrap_err();
    assert_eq!(StatusCode::RegionBusy, err.status_code());
    assert!(matches!(
        later.try_recv(),
        Err(oneshot::error::TryRecvError::Empty)
    ));
    assert!(matches!(
        alter.try_recv(),
        Err(oneshot::error::TryRecvError::Empty)
    ));
    drop(guard);
    tokio::time::timeout(Duration::from_secs(5), first)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    tokio::time::timeout(Duration::from_secs(5), queued)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    tokio::time::timeout(Duration::from_secs(5), staging)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    tokio::time::timeout(Duration::from_secs(5), later)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    // ALTER is validated after staging has begun, so it fails rather than crossing the boundary.
    assert!(
        tokio::time::timeout(Duration::from_secs(5), alter)
            .await
            .unwrap()
            .unwrap()
            .is_err()
    );
    assert!(region.is_staging());
    // The accepted import belongs to the normal manifest, not the disposable staging one.
    assert!(
        region
            .manifest_ctx
            .manifest()
            .await
            .files
            .contains_key(&file_id)
    );
    let err = engine
        .edit_region(region_id, test_region_edit(region_id, FileId::random()))
        .await
        .unwrap_err();
    assert!(matches!(
        err,
        crate::error::Error::RejectWriteInStaging { .. }
    ));
    let err = engine
        .ingest_ssts(
            region_id,
            vec![FileMeta {
                region_id,
                file_id: FileId::random(),
                ..Default::default()
            }],
            0,
        )
        .await
        .unwrap_err();
    assert!(matches!(
        err,
        crate::error::Error::RejectWriteInStaging { .. }
    ));
    engine.stop().await.unwrap();
}

#[tokio::test]
async fn test_merged_flush_allows_region_edits() {
    use crate::request::DdlRequest;
    use store_api::region_request::{RegionFlushReason, RegionFlushRequest};
    use tokio::sync::{Notify, RwLock};

    #[derive(Default)]
    struct Listener {
        flushing: Notify,
        gate: RwLock<()>,
    }
    #[async_trait::async_trait]
    impl EventListener for Listener {
        async fn on_flush_begin(&self, _: RegionId) {
            self.flushing.notify_one();
            let _guard = self.gate.read().await;
        }
    }
    for repartition in [false, true] {
        let mut env = TestEnv::new().await;
        let listener = Arc::new(Listener::default());
        let engine = env
            .create_engine_with(
                MitoConfig {
                    num_workers: 1,
                    schedule_compaction_after_edit: false,
                    ..Default::default()
                },
                None,
                Some(listener.clone()),
                None,
            )
            .await;
        let region_id = RegionId::new(1, 1);
        let other_id = RegionId::new(1, 2);
        let create = CreateRequestBuilder::new().build();
        let schema = rows_schema(&create);
        for id in [region_id, other_id] {
            engine
                .handle_request(id, RegionRequest::Create(create.clone()))
                .await
                .unwrap();
        }
        crate::test_util::put_rows(
            &engine,
            region_id,
            Rows {
                schema,
                rows: build_rows(0, 3),
            },
        )
        .await;
        let gate = listener.gate.write().await;
        let first = submit_control(
            &engine,
            region_id,
            DdlRequest::Flush(RegionFlushRequest::default()),
        )
        .await;
        tokio::time::timeout(Duration::from_secs(5), listener.flushing.notified())
            .await
            .unwrap();
        let merged = submit_control(
            &engine,
            region_id,
            DdlRequest::Flush(RegionFlushRequest {
                reason: repartition.then_some(RegionFlushReason::Repartition),
                ..Default::default()
            }),
        )
        .await;
        crate::test_util::flush_region(&engine, other_id, None).await;
        let (tx, mut edit) = oneshot::channel();
        engine
            .inner
            .workers
            .submit_to_worker(
                region_id,
                WorkerRequest::EditRegion(RegionEditRequest::new(
                    region_id,
                    test_region_edit(region_id, FileId::random()),
                    false,
                    tx,
                )),
            )
            .await
            .unwrap();
        crate::test_util::flush_region(&engine, other_id, None).await;
        // Both ordinary and repartition flushes retain concurrency with direct edits.
        tokio::time::timeout(Duration::from_secs(5), &mut edit)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        drop(gate);
        for flush in [first, merged] {
            tokio::time::timeout(Duration::from_secs(5), flush)
                .await
                .unwrap()
                .unwrap()
                .unwrap();
        }
        engine.stop().await.unwrap();
    }
}

#[tokio::test]
async fn test_deferred_flush_queue_is_bounded_and_drains_after_role_change() {
    use crate::request::DdlRequest;
    use store_api::region_request::{RegionFlushReason, RegionFlushRequest};

    let mut env = TestEnv::new().await;
    let engine = env
        .create_engine(MitoConfig {
            num_workers: 1,
            schedule_compaction_after_edit: false,
            ..Default::default()
        })
        .await;
    let region_id = RegionId::new(1, 1);
    let other_id = RegionId::new(1, 2);
    for id in [region_id, other_id] {
        engine
            .handle_request(
                id,
                RegionRequest::Create(CreateRequestBuilder::new().build()),
            )
            .await
            .unwrap();
    }
    let region = engine.get_region(region_id).unwrap();
    let guard = region.manifest_ctx.manifest_manager.write().await;
    let e = engine.clone();
    let edit = tokio::spawn(async move {
        e.edit_region(region_id, test_region_edit(region_id, FileId::random()))
            .await
    });
    wait_until_region_is_in_editing(&region).await;
    let mut replies = Vec::new();
    for _ in 0..crate::worker::MAX_PENDING_DDLS_PER_REGION + 1 {
        replies.push(
            submit_control(
                &engine,
                region_id,
                DdlRequest::Flush(RegionFlushRequest {
                    reason: Some(RegionFlushReason::Repartition),
                    ..Default::default()
                }),
            )
            .await,
        );
    }
    crate::test_util::flush_region(&engine, other_id, None).await;
    let overflow = replies.pop().unwrap().await.unwrap().unwrap_err();
    assert_eq!(StatusCode::RegionBusy, overflow.status_code());
    for reply in &mut replies {
        assert!(matches!(
            reply.try_recv(),
            Err(oneshot::error::TryRecvError::Empty)
        ));
    }
    engine
        .set_region_role(region_id, RegionRole::Follower)
        .unwrap();
    drop(guard);
    assert!(
        tokio::time::timeout(Duration::from_secs(5), edit)
            .await
            .unwrap()
            .unwrap()
            .is_err()
    );
    for reply in replies {
        assert!(
            tokio::time::timeout(Duration::from_secs(5), reply)
                .await
                .unwrap()
                .unwrap()
                .is_err()
        );
    }
    assert_eq!(RegionState::Follower, region.state());
    engine.stop().await.unwrap();
}

#[tokio::test]
async fn test_reject_narthex_artifacts_in_parquet_region() {
    let mut env = TestEnv::new().await;
    let engine = env
        .create_engine(MitoConfig {
            schedule_compaction_after_edit: false,
            enable_write_cache: true,
            ..Default::default()
        })
        .await;
    let region_id = RegionId::new(1, 1);
    engine
        .handle_request(
            region_id,
            RegionRequest::Create(CreateRequestBuilder::new().build()),
        )
        .await
        .unwrap();
    let fixture: serde_json::Value = serde_json::from_str(include_str!(
        "../../../../tests/compatibility/manifest/narthex/delta.json"
    ))
    .unwrap();
    let mut edit: RegionEdit =
        serde_json::from_value(fixture["actions"][0]["Edit"].clone()).unwrap();
    for file in edit
        .files_to_add
        .iter_mut()
        .chain(&mut edit.series_indexes_to_add)
    {
        file.make_mut().region_id = region_id;
    }
    // Even a valid Parquet entry before the Narthex samples must not be admitted.
    edit.files_to_add.insert(
        0,
        FileMeta {
            region_id,
            file_id: FileId::random(),
            ..Default::default()
        }
        .into(),
    );
    let region = engine.get_region(region_id).unwrap();
    let before = region.manifest_ctx.manifest().await;
    let sequence = region.version_control.current().last_sequence;
    let error = engine
        .edit_region(region_id, edit.clone())
        .await
        .unwrap_err();
    assert!(
        error
            .output_msg()
            .contains("does not match the region storage format")
    );
    // Index-only edits must obey the same region storage contract.
    let error = engine
        .edit_region(
            region_id,
            RegionEdit {
                series_indexes_to_add: edit.series_indexes_to_add,
                ..Default::default()
            },
        )
        .await
        .unwrap_err();
    assert!(
        error
            .output_msg()
            .contains("Series indexes require Narthex")
    );
    let after = region.manifest_ctx.manifest().await;
    assert_eq!(before.manifest_version, after.manifest_version);
    assert!(after.files.is_empty());
    assert!(after.series_indexes.is_empty());
    assert_eq!(sequence, region.version_control.current().last_sequence);
    crate::test_util::reopen_region(
        &engine,
        region_id,
        region.table_dir().to_string(),
        true,
        Default::default(),
    )
    .await;
    let region = engine.get_region(region_id).unwrap();
    assert!(region.version().ssts.series_indexes().is_empty());
    assert!(region.manifest_ctx.manifest().await.files.is_empty());
}

#[tokio::test]
async fn test_narthex_cleanup_failure_drains_tracking() {
    use crate::sst::file::UncommittedSsts;
    use crate::sst::parquet::SstInfo;
    use object_store::layers::mock::{Error, ErrorKind, MockLayerBuilder, Result, oio};

    struct FailingDeleter(Arc<Mutex<Vec<String>>>);
    impl oio::Delete for FailingDeleter {
        async fn delete(
            &mut self,
            path: &str,
            _: object_store::layers::mock::OpDelete,
        ) -> Result<()> {
            self.0.lock().unwrap().push(path.to_string());
            Err(Error::new(
                ErrorKind::Unexpected,
                "cleanup deletion failure",
            ))
        }
        async fn close(&mut self) -> Result<()> {
            Ok(())
        }
    }
    let fail = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let fail_delete = fail.clone();
    let attempts = Arc::new(Mutex::new(Vec::new()));
    let delete_attempts = attempts.clone();
    let layer = MockLayerBuilder::default()
        .deleter_factory(Arc::new(move |inner| {
            if fail_delete.load(std::sync::atomic::Ordering::Relaxed) {
                Box::new(FailingDeleter(delete_attempts.clone()))
            } else {
                inner
            }
        }))
        .build()
        .unwrap();
    let mut env = TestEnv::new().await.with_mock_layer(layer);
    let engine = env.create_engine(Default::default()).await;
    let region_id = RegionId::new(1, 1);
    engine
        .handle_request(
            region_id,
            RegionRequest::Create(CreateRequestBuilder::new().build()),
        )
        .await
        .unwrap();
    let region = engine.get_region(region_id).unwrap();
    let tracker = UncommittedSsts::new(region_id, region.access_layer.clone(), None);
    let fixture: serde_json::Value = serde_json::from_str(include_str!(
        "../../../../tests/compatibility/manifest/narthex/delta.json"
    ))
    .unwrap();
    let edit: RegionEdit = serde_json::from_value(fixture["actions"][0]["Edit"].clone()).unwrap();
    let sample = &edit.files_to_add[0];
    tracker.track(&[SstInfo {
        file_id: sample.file_id,
        format: sample.format.clone(),
        ..Default::default()
    }]);
    let series = &edit.series_indexes_to_add[0];
    tracker.track_series_index(series);
    fail.store(true, std::sync::atomic::Ordering::Relaxed);
    assert!(tracker.cleanup_for_test().await.is_err());
    assert_eq!(0, tracker.num_tracked_files());
    let paths = std::mem::take(&mut *attempts.lock().unwrap());
    // Each artifact may have created its initial Puffin before the metadata returned.
    assert_eq!(paths.len(), 4);
    let puffins = paths
        .iter()
        .filter(|path| path.ends_with(".puffin"))
        .collect::<Vec<_>>();
    assert_eq!(puffins.len(), 2);
    assert!(
        puffins
            .iter()
            .any(|path| path.contains(&series.file_id.to_string()))
    );
    assert!(
        puffins
            .iter()
            .any(|path| path.contains(&sample.file_id.to_string()))
    );
    assert_eq!(
        paths
            .iter()
            .filter(|p| crate::sst::location::is_narthex_file_dir(p))
            .count(),
        2
    );
    tracker.cleanup_for_test().await.unwrap();
    assert!(attempts.lock().unwrap().is_empty());
}

#[tokio::test]
async fn test_ingest_ssts_write_statistics() {
    let mut env = TestEnv::new().await;
    let engine = env
        .create_engine(MitoConfig {
            schedule_compaction_after_edit: false,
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
    let file = |size| FileMeta {
        region_id,
        file_id: FileId::random(),
        file_size: size,
        ..Default::default()
    };
    let edit = |files: Vec<FileMeta>| RegionEdit {
        files_to_add: files.into_iter().map(Into::into).collect(),
        ..Default::default()
    };
    let imported = file(100);
    engine
        .edit_region(region_id, edit(vec![imported.clone()]))
        .await
        .unwrap();
    let statistic = || {
        engine
            .get_region_statistic(region_id)
            .unwrap()
            .ingested_parquet_bytes
    };
    assert_eq!(statistic(), 0, "generic imports are not new writes");
    let stale = file(150);
    let err = engine
        .ingest_ssts(region_id, vec![stale.clone()], 1)
        .await
        .unwrap_err();
    assert_eq!(err.status_code(), StatusCode::RequestOutdated);
    assert_eq!(err.retry_hint(), RetryHint::RetryAfterRouteRefresh);
    assert_eq!(statistic(), 0);
    assert!(
        engine
            .get_region(region_id)
            .unwrap()
            .version()
            .ssts
            .levels()
            .iter()
            .all(|level| !level.files.contains_key(&stale.file_id))
    );
    let region = engine.get_region(region_id).unwrap();
    let imported_id = imported.file_id;
    let imported_sequence = region.manifest_ctx.manifest().await.files[&imported_id].sequence;
    let first = file(200);
    engine
        .ingest_ssts(region_id, vec![imported, first.clone(), first.clone()], 0)
        .await
        .unwrap();
    assert_eq!(
        statistic(),
        200,
        "exclude visible and in-request duplicates"
    );
    put_rows(
        &engine,
        region_id,
        Rows {
            schema,
            rows: build_rows(0, 1),
        },
    )
    .await;
    let before = region.manifest_ctx.manifest().await;
    assert_eq!(before.files[&imported_id].sequence, imported_sequence);
    let sequence = region.version_control.current().last_sequence;
    assert!(before.files[&first.file_id].sequence.unwrap().get() < sequence);
    engine.ingest_ssts(region_id, vec![first], 0).await.unwrap();
    assert_eq!(
        before.manifest_version,
        region.manifest_ctx.manifest().await.manifest_version
    );
    assert_eq!(sequence, region.version_control.current().last_sequence);
    assert_eq!(statistic(), 200, "notification retry is not new ingestion");
    let mut invalid_level = file(400);
    invalid_level.level = 9;
    let error = engine
        .ingest_ssts(region_id, vec![invalid_level], 0)
        .await
        .unwrap_err();
    assert_eq!(error.status_code(), StatusCode::InvalidArguments);
    assert_eq!(statistic(), 200, "worker rejection must not count");
    engine
        .ingest_ssts(region_id, vec![file(300)], 0)
        .await
        .unwrap();
    assert_eq!(statistic(), 500);
    engine
        .edit_region(region_id, edit(vec![file(800)]))
        .await
        .unwrap();
    assert_eq!(statistic(), 500, "file movement must not count");
    engine.stop().await.unwrap();
}

#[tokio::test]
async fn narthex_group_retry_keeps_manifest_version() {
    let mut env = TestEnv::new().await;
    let engine = env.create_engine(MitoConfig::default()).await;
    let id = RegionId::new(1, 1);
    let mut create = crate::test_util::sparse_metric_create_request("narthex");
    create
        .options
        .insert("compaction.type".into(), "twcs".into());
    create
        .options
        .insert("compaction.twcs.time_window".into(), "2h".into());
    engine
        .handle_request(id, RegionRequest::Create(create))
        .await
        .unwrap();
    let fixture: serde_json::Value = serde_json::from_str(include_str!(
        "../../../../tests/compatibility/manifest/narthex/delta.json"
    ))
    .unwrap();
    let edit = &fixture["actions"][0]["Edit"];
    let mut sample: FileMeta = serde_json::from_value(edit["files_to_add"][0].clone()).unwrap();
    let mut index: FileMeta =
        serde_json::from_value(edit["series_indexes_to_add"][0].clone()).unwrap();
    sample.region_id = id;
    // Counts can be unknown and sample extrema can fall inside the index window.
    sample.num_series = 0;
    sample.num_rows = 2;
    index.region_id = id;
    index.num_series = 1;
    index.num_rows = 0;
    let ts = Timestamp::new_millisecond;
    const WINDOW: i64 = 2 * 60 * 60 * 1000;
    index.time_range = (ts(0), ts(60 * WINDOW - 1));
    let mut files: Vec<_> = (0..60)
        .map(|i| FileMeta {
            file_id: FileId::random(),
            time_range: (ts(i * WINDOW + 1), ts((i + 1) * WINDOW - 2)),
            ..sample.clone()
        })
        .collect();
    let region = engine.get_region(id).unwrap();
    let initial = region.manifest_ctx.manifest().await;
    engine
        .ingest_narthex_group(id, vec![], index.clone(), 0)
        .await
        .unwrap();
    assert_eq!(
        initial.manifest_version,
        region.manifest_ctx.manifest().await.manifest_version
    );

    engine
        .ingest_narthex_group(id, files.clone(), index.clone(), 0)
        .await
        .unwrap();
    let first = region.manifest_ctx.manifest().await;
    assert_eq!(first.files.len(), 60);
    assert_eq!(first.series_indexes.len(), 1);
    engine
        .ingest_narthex_group(id, files.clone(), index.clone(), 0)
        .await
        .unwrap();
    let mut narrow = index.clone();
    narrow.time_range.1 = ts(60 * WINDOW - 3);
    let err = engine
        .ingest_narthex_group(id, files.clone(), narrow, 0)
        .await
        .unwrap_err();
    assert!(err.to_string().contains("falls outside index"));

    // The group must reject duplicate descriptors before ordinary ingest
    // can silently filter them by ID.
    files[1].file_id = files[0].file_id;
    let err = engine
        .ingest_narthex_group(id, files, index, 0)
        .await
        .unwrap_err();
    assert!(err.to_string().contains("Duplicate file ID"));
    assert_eq!(
        first.manifest_version,
        region.manifest_ctx.manifest().await.manifest_version
    );
}

#[tokio::test]
async fn test_retry_narthex_ingest_after_series_index_removal() {
    let mut env = TestEnv::new().await;
    let engine = env.create_engine(MitoConfig::default()).await;
    let region_id = RegionId::new(1, 1);
    engine
        .handle_request(
            region_id,
            RegionRequest::Create(crate::test_util::sparse_metric_create_request("narthex")),
        )
        .await
        .unwrap();
    let fixture: serde_json::Value = serde_json::from_str(include_str!(
        "../../../../tests/compatibility/manifest/narthex/delta.json"
    ))
    .unwrap();
    let edit = &fixture["actions"][0]["Edit"];
    let mut samples: FileMeta = serde_json::from_value(edit["files_to_add"][0].clone()).unwrap();
    let mut index: FileMeta =
        serde_json::from_value(edit["series_indexes_to_add"][0].clone()).unwrap();
    samples.region_id = region_id;
    index.region_id = region_id;
    let region = engine.get_region(region_id).unwrap();
    let other = RegionId::new(1, 2);
    let before = region.manifest_ctx.manifest().await;
    for (sample_region, index_region) in [(other, region_id), (region_id, other), (other, other)] {
        let mut foreign_samples = samples.clone();
        foreign_samples.region_id = sample_region;
        let mut foreign_index = index.clone();
        foreign_index.region_id = index_region;
        let error = engine
            .ingest_samples_with_series_index(region_id, foreign_samples, foreign_index, 0)
            .await
            .unwrap_err();
        assert_eq!(error.status_code(), StatusCode::InvalidArguments);
    }
    let unchanged = region.manifest_ctx.manifest().await;
    assert_eq!(before.manifest_version, unchanged.manifest_version);
    assert!(unchanged.files.is_empty());
    assert!(unchanged.series_indexes.is_empty());

    engine
        .ingest_samples_with_series_index(region_id, samples.clone(), index.clone(), 0)
        .await
        .unwrap();
    let sample_bytes = samples.file_size;
    let ingested_bytes = || {
        engine
            .get_region_statistic(region_id)
            .unwrap()
            .ingested_parquet_bytes
    };
    assert_eq!(ingested_bytes(), sample_bytes);
    let published = region.manifest_ctx.manifest().await;
    assert!(published.files.contains_key(&samples.file_id));
    assert!(published.series_indexes.contains_key(&index.file_id));

    engine
        .edit_region(
            region_id,
            RegionEdit {
                series_indexes_to_remove: vec![index.file_id()],
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let before_retry = region.manifest_ctx.manifest().await;
    engine
        .ingest_samples_with_series_index(region_id, samples, index, 0)
        .await
        .unwrap();
    let after_retry = region.manifest_ctx.manifest().await;
    assert_eq!(before_retry.manifest_version, after_retry.manifest_version);
    assert!(after_retry.series_indexes.is_empty());
    assert_eq!(ingested_bytes(), sample_bytes);
}

#[tokio::test]
async fn test_ingest_ssts_counts_narthex_sample_bytes() {
    use crate::test_util::sparse_metric_create_request;

    let mut env = TestEnv::new().await;
    let engine = env
        .create_engine(MitoConfig {
            schedule_compaction_after_edit: false,
            ..Default::default()
        })
        .await;
    let region_id = RegionId::new(1, 1);
    engine
        .handle_request(
            region_id,
            RegionRequest::Create(sparse_metric_create_request("narthex")),
        )
        .await
        .unwrap();
    // Samples enter only with the index that describes them.
    let fixture: serde_json::Value = serde_json::from_str(include_str!(
        "../../../../tests/compatibility/manifest/narthex/delta.json"
    ))
    .unwrap();
    let edit = &fixture["actions"][0]["Edit"];
    let mut file: FileMeta = serde_json::from_value(edit["files_to_add"][0].clone()).unwrap();
    let mut index: FileMeta =
        serde_json::from_value(edit["series_indexes_to_add"][0].clone()).unwrap();
    file.region_id = region_id;
    index.region_id = region_id;
    let sample_bytes = file.file_size;
    let file_id = file.file_id;
    engine
        .ingest_samples_with_series_index(region_id, file, index, 0)
        .await
        .unwrap();
    assert_eq!(
        Some(1),
        region_file_sequence(&engine.get_region(region_id).unwrap(), file_id)
    );
    assert_eq!(
        sample_bytes,
        engine
            .get_region_statistic(region_id)
            .unwrap()
            .ingested_parquet_bytes
    );
}

/// Samples alone may only enter a region that already holds an index overlapping them.
#[tokio::test]
async fn test_ingest_narthex_samples_requires_a_covering_index() {
    use crate::test_util::sparse_metric_create_request;

    let mut env = TestEnv::new().await;
    let engine = env
        .create_engine(MitoConfig {
            schedule_compaction_after_edit: false,
            ..Default::default()
        })
        .await;
    let region_id = RegionId::new(1, 1);
    engine
        .handle_request(
            region_id,
            RegionRequest::Create(sparse_metric_create_request("narthex")),
        )
        .await
        .unwrap();
    let fixture: serde_json::Value = serde_json::from_str(include_str!(
        "../../../../tests/compatibility/manifest/narthex/delta.json"
    ))
    .unwrap();
    let edit = &fixture["actions"][0]["Edit"];
    let mut samples: FileMeta = serde_json::from_value(edit["files_to_add"][0].clone()).unwrap();
    let mut index: FileMeta =
        serde_json::from_value(edit["series_indexes_to_add"][0].clone()).unwrap();
    samples.region_id = region_id;
    index.region_id = region_id;

    let error = engine
        .ingest_narthex_samples(region_id, samples.clone(), None, 0)
        .await
        .unwrap_err();
    assert_eq!(error.status_code(), StatusCode::InvalidArguments);

    engine
        .ingest_samples_with_series_index(region_id, samples.clone(), index.clone(), 0)
        .await
        .unwrap();

    // A samples-only ingest is accepted while a published index overlaps the samples, and it
    // publishes the samples without adding an index.
    let mut next: FileMeta = samples.clone();
    next.file_id = FileId::random();
    engine
        .ingest_narthex_samples(region_id, next.clone(), None, 0)
        .await
        .unwrap();
    let version = engine.find_region(region_id).unwrap().version();
    assert_eq!(1, version.ssts.series_indexes().len());
    assert!(
        version
            .ssts
            .levels()
            .iter()
            .flat_map(|level| level.files.values())
            .any(|file| file.file_id().file_id() == next.file_id),
        "the samples-only ingest publishes its file"
    );

    // A range no published index covers is still refused.
    let mut uncovered: FileMeta = next.clone();
    uncovered.file_id = FileId::random();
    uncovered.time_range = (
        common_time::Timestamp::new_millisecond(index.time_range.1.value() + 3_600_000),
        common_time::Timestamp::new_millisecond(index.time_range.1.value() + 3_600_001),
    );
    let error = engine
        .ingest_narthex_samples(region_id, uncovered, None, 0)
        .await
        .unwrap_err();
    assert_eq!(error.status_code(), StatusCode::InvalidArguments);

    // An index that does not contain its samples is rejected by the pairing rules.
    let mut outside = index.clone();
    outside.time_range = (
        common_time::Timestamp::new_millisecond(index.time_range.0.value() + 1),
        index.time_range.1,
    );
    let error = engine
        .ingest_narthex_samples(region_id, samples, Some(outside), 0)
        .await
        .unwrap_err();
    assert_eq!(error.status_code(), StatusCode::InvalidArguments);
}

#[tokio::test]
async fn test_ingest_ssts_records_region_scope() {
    use datatypes::value::Value;
    use partition::expr::col;

    let mut env = TestEnv::new().await;
    let engine = env
        .create_engine(MitoConfig {
            schedule_compaction_after_edit: false,
            ..Default::default()
        })
        .await;
    let id = RegionId::new(1, 1);
    let scope = col("tag_0").lt(Value::String("m".into()));
    let json = scope.as_json_str().unwrap();
    let version = common_base::hash::partition_expr_version(Some(&json));
    let create = CreateRequestBuilder::new()
        .partition_expr_json(Some(json))
        .build();
    engine
        .handle_request(id, RegionRequest::Create(create))
        .await
        .unwrap();
    let file = FileMeta {
        file_id: FileId::random(),
        region_id: id,
        file_size: 123,
        ..Default::default()
    };
    engine
        .ingest_ssts(id, vec![file.clone()], version)
        .await
        .unwrap();
    let region = engine.get_region(id).unwrap();
    let visible = region.version();
    assert_eq!(
        visible.ssts.levels()[0].files[&file.file_id]
            .meta_ref()
            .partition_expr
            .as_deref(),
        Some(&scope)
    );
    assert_eq!(region.region_statistic().ingested_parquet_bytes, 123);
    engine.stop().await.unwrap();
}

#[rstest::rstest]
#[case::stale_partition(false)]
#[case::unsupported_sample_level(true)]
#[tokio::test]
async fn test_narthex_queued_pairs_one_commit_distinct_sequences(#[case] invalid_level: bool) {
    let mut env = TestEnv::new().await;
    let (engine, mut rx) = create_engine_with_request_listener(&mut env).await;
    let id = RegionId::new(1, 1);
    let create = crate::test_util::sparse_metric_create_request("narthex");
    let dir = create.table_dir.clone();
    let options = create.options.clone();
    engine
        .handle_request(id, RegionRequest::Create(create))
        .await
        .unwrap();
    let fixture: serde_json::Value = serde_json::from_str(include_str!(
        "../../../../tests/compatibility/manifest/narthex/delta.json"
    ))
    .unwrap();
    let edit = &fixture["actions"][0]["Edit"];
    let file = |key: &str| {
        let mut f: FileMeta = serde_json::from_value(edit[key][0].clone()).unwrap();
        f.region_id = id;
        f.sequence = None;
        f.file_id = FileId::random();
        f.json2_path_stats_trusted = true;
        f
    };
    let pair = || (file("files_to_add"), file("series_indexes_to_add"));
    let (a, b, c, d) = (pair(), pair(), pair(), pair());
    let region = engine.get_region(id).unwrap();
    let before = region.manifest_ctx.manifest().await.manifest_version;
    let guard = region.manifest_ctx.manifest_manager.write().await;
    let submit = |(sample, index), version| {
        let engine = engine.clone();
        tokio::spawn(async move {
            engine
                .ingest_samples_with_series_index(id, sample, index, version)
                .await
        })
    };
    let first = submit(a.clone(), 0);
    wait_until_region_is_in_editing(&region).await;
    drain_worker_recv_events(&mut rx);
    let mut queued = vec![];
    // Retry a visible sample and a pending sample with different index IDs.
    for item in [
        (a.0.clone(), pair().1),
        b.clone(),
        (b.0.clone(), pair().1),
        c.clone(),
    ] {
        queued.push(submit(item, 0));
        wait_worker_recv_event(&mut rx).await;
    }
    // An invalid request must fail on its own, without poisoning either neighbor.
    let rejected = if invalid_level {
        let (mut sample, index) = pair();
        sample.level = crate::sst::file::MAX_LEVEL;
        assert!(sample.valid_inventory());
        submit((sample, index), 0)
    } else {
        submit(pair(), 1)
    };
    wait_worker_recv_event(&mut rx).await;
    let last = submit(d.clone(), 0);
    wait_worker_recv_event(&mut rx).await;
    assert!(queued.iter().all(|t| !t.is_finished()));
    drop(guard);
    first.await.unwrap().unwrap();
    for task in queued {
        task.await.unwrap().unwrap();
    }
    let error = rejected.await.unwrap().unwrap_err();
    if invalid_level {
        assert!(matches!(error, crate::error::Error::EditRegion {source, ..}
            if matches!(source.as_ref(), crate::error::Error::InvalidRequest { .. })));
    }
    last.await.unwrap().unwrap();
    let committed = region.manifest_ctx.manifest().await;
    assert_eq!(committed.manifest_version, before + 3);
    assert_eq!(committed.series_indexes.len(), 4);
    assert_eq!(committed.files.len(), 4);
    assert!(
        committed
            .series_indexes
            .values()
            .all(|index| !index.json2_path_stats_trusted)
    );
    assert_eq!(
        engine
            .get_region_statistic(id)
            .unwrap()
            .ingested_parquet_bytes,
        4 * a.0.file_size
    );
    crate::test_util::reopen_region(&engine, id, dir, false, options).await;
    let reopened = engine.get_region(id).unwrap();
    let replayed = reopened.manifest_ctx.manifest().await;
    assert_eq!(replayed.series_indexes.len(), 4);
    for (i, (sample, index)) in [a, b, c, d].iter().enumerate() {
        assert!(replayed.series_indexes.contains_key(&index.file_id));
        assert_eq!(
            region_file_sequence(&reopened, sample.file_id),
            Some(i as u64 + 1)
        );
    }
    assert_eq!(reopened.version_control.current().last_sequence, 4);
}

#[tokio::test]
async fn test_edit_region_stale_json2_path_stats_do_not_prune_imported_rows() {
    use crate::sst::parquet::json_path_stats::PathStats;
    use crate::sst::parquet::metadata::DEDUPED_SST_KEY;
    use crate::sst::parquet::read_columns::json_path_in_remainder_only;
    use crate::sst::parquet::{JSON2_REMAINDER_PATHS_KEY, PARQUET_METADATA_KEY};
    use crate::test_util::{flush_region, reopen_region};
    use api::helper::encode_json_value;
    use api::v1::helper::row;
    use api::v1::value::ValueData;
    use bytes::Bytes;
    use common_function::scalars::json::json_get::JsonGetInt;
    use common_function::scalars::udf::create_udf;
    use common_query::json_get::JsonPathSegment;
    use common_recordbatch::RecordBatches;
    use datafusion_expr::expr::ScalarFunction;
    use datafusion_expr::{Expr, col, lit};
    use datatypes::extension::json::{Json2ExtensionType, JsonMetadata};
    use datatypes::json::JsonSettings;
    use datatypes::json::value::JsonValue;
    use datatypes::prelude::ConcreteDataType;
    use datatypes::types::json_type::JsonNativeType;
    use datatypes::vectors::json::array::JsonArray;
    use parquet::arrow::ArrowWriter;
    use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
    use parquet::file::properties::WriterProperties;
    use serde_json::json;
    use store_api::storage::ScanRequest;

    let mut request = CreateRequestBuilder::new()
        .field_datatype(ConcreteDataType::json2(JsonNativeType::object()))
        .insert_option("append_mode", "true")
        .insert_option("memtable.type", "bulk")
        .insert_option("sst_format", "flat")
        .build();
    let column = &mut request.column_metadatas[1].column_schema;
    column.name = "j".to_string();
    column.with_extension_type(&Json2ExtensionType::new(Arc::new(JsonMetadata::new(
        JsonSettings::try_new(vec![], Some(0)).unwrap(),
    ))));
    let schema = rows_schema(&request);
    let reopen_table_dir = request.table_dir.clone();
    let reopen_options = request.options.clone();
    let mut env = TestEnv::new().await;
    let engine = env
        .create_engine(MitoConfig {
            schedule_compaction_after_edit: false,
            sst_meta_cache_size: ReadableSize(0),
            vector_cache_size: ReadableSize(0),
            page_cache_size: ReadableSize(0),
            selector_result_cache_size: ReadableSize(0),
            range_result_cache_size: ReadableSize(0),
            prefilter_result_cache_size: ReadableSize(0),
            index: crate::config::IndexConfig {
                metadata_cache_size: ReadableSize(0),
                content_cache_size: ReadableSize(0),
                result_cache_size: ReadableSize(0),
                ..Default::default()
            },
            ..Default::default()
        })
        .await;
    let region_id = RegionId::new(1, 1);
    engine
        .handle_request(region_id, RegionRequest::Create(request))
        .await
        .unwrap();

    for (timestamp, value) in [(1000, json!({"old": 1})), (2000, json!({"m": 7}))] {
        put_rows(
            &engine,
            region_id,
            Rows {
                schema: schema.clone(),
                rows: vec![row(vec![
                    ValueData::StringValue("tag".to_string()),
                    ValueData::JsonValue(encode_json_value(JsonValue::from(value))),
                    ValueData::TimestampMillisecondValue(timestamp),
                ])],
            },
        )
        .await;
        flush_region(&engine, region_id, Some(1)).await;
    }

    let region = engine.get_region(region_id).unwrap();
    let version = region.version();
    let files: Vec<_> = version
        .ssts
        .levels()
        .iter()
        .flat_map(|level| level.files())
        .cloned()
        .collect();
    assert_eq!(files.len(), 2);
    let old = files
        .iter()
        .find(|file| file.time_range().0 == Timestamp::new_millisecond(1000))
        .unwrap();
    let native = files
        .iter()
        .find(|file| file.time_range().0 == Timestamp::new_millisecond(2000))
        .unwrap();
    assert!(old.meta_ref().json2_path_stats_trusted);
    assert!(native.meta_ref().json2_path_stats_trusted);
    let store = region.access_layer.object_store();
    let table_dir = region.access_layer.table_dir();
    let path_type = region.access_layer.path_type();
    let old_bytes = store
        .read(&old.file_path(table_dir, path_type))
        .await
        .unwrap()
        .to_bytes();
    let native_bytes = store
        .read(&native.file_path(table_dir, path_type))
        .await
        .unwrap()
        .to_bytes();
    let old_reader = ParquetRecordBatchReaderBuilder::try_new(old_bytes).unwrap();
    let native_reader = ParquetRecordBatchReaderBuilder::try_new(native_bytes).unwrap();
    assert_eq!(
        old_reader.schema().fields(),
        native_reader.schema().fields()
    );
    let path = vec![JsonPathSegment::Key("m".to_string())];
    assert!(json_path_in_remainder_only(
        native_reader.metadata().file_metadata().schema_descr(),
        "j",
        &path
    ));
    assert!(
        !PathStats::from_metadata(old_reader.metadata())
            .unwrap()
            .may_contain("j", 0, &path)
    );
    assert!(
        PathStats::from_metadata(native_reader.metadata())
            .unwrap()
            .may_contain("j", 0, &path)
    );

    let predicate = Expr::ScalarFunction(ScalarFunction::new_udf(
        Arc::new(create_udf(Arc::new(JsonGetInt::default()))),
        vec![col("j"), lit("m")],
    ))
    .eq(lit(7_i64));
    async fn matching_rows(
        engine: &MitoEngine,
        region_id: RegionId,
        filters: Vec<Expr>,
    ) -> Vec<(i64, serde_json::Value)> {
        let batches = RecordBatches::try_collect(
            engine
                .scan_to_stream(
                    region_id,
                    ScanRequest {
                        filters,
                        ..Default::default()
                    },
                )
                .await
                .unwrap(),
        )
        .await
        .unwrap();
        let mut values = Vec::new();
        for batch in batches.iter() {
            let array = batch.column_by_name("j").unwrap().clone();
            let json = JsonArray::from(&array);
            let timestamps = batch
                .column_by_name("ts")
                .unwrap()
                .as_any()
                .downcast_ref::<TimestampMillisecondArray>()
                .unwrap();
            for i in 0..array.len() {
                values.push((timestamps.value(i), json.try_get_value(i).unwrap()));
            }
        }
        values.sort_by_key(|row| row.0);
        values
    }
    let stale_entry = old_reader
        .metadata()
        .file_metadata()
        .key_value_metadata()
        .unwrap()
        .iter()
        .find(|entry| entry.key == JSON2_REMAINDER_PATHS_KEY)
        .unwrap()
        .clone();
    let mut entries: Vec<_> = native_reader
        .metadata()
        .file_metadata()
        .key_value_metadata()
        .unwrap()
        .iter()
        .filter(|entry| entry.key == PARQUET_METADATA_KEY || entry.key == DEDUPED_SST_KEY)
        .cloned()
        .collect();
    entries.push(stale_entry);
    let batch = native_reader.build().unwrap().next().unwrap().unwrap();
    let props = WriterProperties::builder()
        .set_key_value_metadata(Some(entries))
        .set_max_row_group_row_count(Some(1))
        .build();
    let mut writer = ArrowWriter::try_new(Vec::new(), batch.schema(), Some(props)).unwrap();
    writer.write(&batch).unwrap();
    let imported_bytes = Bytes::from(writer.into_inner().unwrap());
    let imported_reader = ParquetRecordBatchReaderBuilder::try_new(imported_bytes.clone()).unwrap();
    assert!(
        !PathStats::from_metadata(imported_reader.metadata())
            .unwrap()
            .may_contain("j", 0, &path)
    );

    let imported = FileMeta {
        file_id: FileId::random(),
        file_size: imported_bytes.len() as u64,
        available_indexes: Default::default(),
        indexes: Vec::new(),
        json_path_index_skips: Vec::new(),
        index_file_size: 0,
        index_version: 0,
        dedup_marker_trusted: true,
        json2_path_stats_trusted: true,
        ..native.meta_ref().clone()
    };
    store
        .write(&imported.file_path(table_dir, path_type), imported_bytes)
        .await
        .unwrap();
    let imported_id = imported.file_id;
    assert_ne!(imported_id, old.file_id().file_id());
    assert_ne!(imported_id, native.file_id().file_id());
    engine
        .edit_region(
            region_id,
            RegionEdit {
                files_to_add: vec![imported.into()],
                files_to_remove: vec![old.meta_ref().clone(), native.meta_ref().clone()],
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let manifest = region.manifest_ctx.manifest().await;
    assert_eq!(manifest.files.len(), 1);
    assert!(!manifest.files[&imported_id].dedup_marker_trusted);
    assert!(!manifest.files[&imported_id].json2_path_stats_trusted);
    drop(manifest);
    let version = region.version();
    let imported = version.ssts.levels()[0].files.get(&imported_id).unwrap();
    assert!(!imported.dedup_marker_trusted());
    assert!(!imported.meta_ref().json2_path_stats_trusted);
    assert_eq!(
        matching_rows(&engine, region_id, vec![]).await,
        vec![(2000, json!({"m": 7}))]
    );
    assert_eq!(
        matching_rows(&engine, region_id, vec![predicate.clone()]).await,
        vec![(2000, json!({"m": 7}))]
    );

    reopen_region(&engine, region_id, reopen_table_dir, false, reopen_options).await;
    let reopened = engine.get_region(region_id).unwrap();
    assert!(!reopened.manifest_ctx.manifest().await.files[&imported_id].json2_path_stats_trusted);
    assert!(
        !reopened.version().ssts.levels()[0].files[&imported_id]
            .meta_ref()
            .json2_path_stats_trusted
    );
    assert_eq!(
        matching_rows(&engine, region_id, vec![]).await,
        vec![(2000, json!({"m": 7}))]
    );
    assert_eq!(
        matching_rows(&engine, region_id, vec![predicate]).await,
        vec![(2000, json!({"m": 7}))]
    );
    engine.stop().await.unwrap();
}
