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
        let manifest = region.region_ctx.manifest().await;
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
                enable_write_cache: Some(true),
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

async fn create_warmup_engine(
    env: &mut TestEnv,
    cache_dir: &std::path::Path,
    files: &[(u32, u64)],
    capacity: u64,
    bandwidth: ReadableSize,
) -> MitoEngine {
    let engine = env
        .create_engine(MitoConfig {
            ingested_file_preload_concurrency: 0,
            ingested_file_preload_max_bandwidth: bandwidth,
            schedule_compaction_after_edit: false,
            ..MitoConfig::default().enable_write_cache(
                cache_dir.to_string_lossy().into_owned(),
                ReadableSize(capacity),
                None,
            )
        })
        .await;
    for &(n, size) in files {
        let region_id = RegionId::new(11, n);
        engine
            .handle_request(
                region_id,
                RegionRequest::Create(CreateRequestBuilder::new().build()),
            )
            .await
            .unwrap();
        let region = engine.get_region(region_id).unwrap();
        let time = Timestamp::new_millisecond(i64::from(n));
        let meta = FileMeta {
            region_id,
            file_id: FileId::from_bytes([n as u8; 16]),
            time_range: (time, time),
            file_size: size,
            index_version: 3,
            index_file_size: 3,
            indexes: vec![ColumnIndexMetadata {
                column_id: 0,
                created_indexes: smallvec::smallvec![IndexType::HllIndex],
                ..Default::default()
            }],
            ..Default::default()
        };
        let layer = &region.access_layer;
        let data_path =
            location::sst_file_path(region.table_dir(), meta.file_id(), layer.path_type());
        let index_path =
            location::index_file_path(region.table_dir(), meta.index_id(), layer.path_type());
        layer
            .object_store()
            .write(&data_path, vec![0; size as usize])
            .await
            .unwrap();
        layer
            .object_store()
            .write(&index_path, vec![0; 3])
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
    }
    engine
}

#[tokio::test]
async fn test_warmup_respects_bandwidth_without_edit_workers() {
    let mut env = TestEnv::new().await;
    let cache_dir = create_temp_dir("");
    // The first MiB can use the initial burst. The remainder must wait for a refill.
    let size = ReadableSize::mb(1).as_bytes() * 5 / 4;
    let engine = create_warmup_engine(
        &mut env,
        cache_dir.path(),
        &[(1, size)],
        size * 2,
        ReadableSize::mb(1),
    )
    .await;
    let region = engine.get_region(RegionId::new(11, 1)).unwrap();
    let manager = engine.cache_manager();
    let write = manager.write_cache().unwrap();
    assert!(write.edit_preload_scheduler().is_none());
    let start = tokio::time::Instant::now();
    write
        .build_warmup_job(vec![Arc::downgrade(&region)], None)
        .await;
    assert_eq!(write.file_cache().stats().0.used, size);
    assert!(start.elapsed() >= Duration::from_millis(250));
    engine.stop().await.unwrap();
}

#[tokio::test]
async fn test_stop_cancels_manual_warmup_without_edit_preload() {
    use object_store::layers::mock;

    use crate::cache::preload::WARMUP_CONCURRENCY;

    struct GatedReader {
        inner: mock::Reader,
        started: mpsc::UnboundedSender<oneshot::Sender<()>>,
    }

    impl GatedReader {
        async fn wait(&self) {
            let (tx, rx) = oneshot::channel();
            self.started.send(tx).unwrap();
            rx.await.unwrap();
        }
    }

    impl mock::Read for GatedReader {
        async fn open(
            &self,
            range: mock::BytesRange,
        ) -> mock::Result<(mock::RpRead, Box<dyn mock::ReadStreamDyn>)> {
            self.wait().await;
            self.inner.open_dyn(range).await
        }

        async fn read(
            &self,
            range: mock::BytesRange,
        ) -> mock::Result<(mock::RpRead, mock::Buffer)> {
            self.wait().await;
            self.inner.read_dyn(range).await
        }
    }

    let (started, mut reads) = mpsc::unbounded_channel();
    let layer = MockLayerBuilder::default()
        .reader_factory(Arc::new(move |path, _, inner| {
            if path.ends_with(".parquet") || path.ends_with(".puffin") {
                Box::new(GatedReader {
                    inner,
                    started: started.clone(),
                }) as mock::Reader
            } else {
                inner
            }
        }))
        .build()
        .unwrap();
    let mut env = TestEnv::new().await.with_mock_layer(layer);
    let cache_dir = create_temp_dir("");
    // Each region contributes one data file and one index to the same window.
    let files: Vec<_> = (1..=5).map(|n| (n, 4)).collect();
    let engine =
        create_warmup_engine(&mut env, cache_dir.path(), &files, 40, ReadableSize(0)).await;
    let ids: Vec<_> = files.iter().map(|&(n, _)| RegionId::new(11, n)).collect();
    let manager = engine.cache_manager();
    let write = manager.write_cache().unwrap();
    assert!(write.edit_preload_scheduler().is_none());
    assert_eq!(engine.warmup_table(&ids, None).await, ids.len());
    let mut blocked = Vec::new();
    tokio::time::timeout(Duration::from_secs(10), async {
        for _ in 0..WARMUP_CONCURRENCY {
            blocked.push(reads.recv().await.unwrap());
        }
        assert!(reads.is_empty());
        // A single completion must start the next read without waiting for the batch.
        blocked.pop().unwrap().send(()).unwrap();
        blocked.push(reads.recv().await.unwrap());
        assert!(reads.is_empty());
    })
    .await
    .unwrap();
    assert_eq!(engine.warmup_table(&ids, None).await, ids.len());
    // Shutdown must cancel all blocked reads and drop the queued request.
    tokio::time::timeout(Duration::from_secs(5), write.stop_preloads())
        .await
        .unwrap();
    assert_eq!(engine.warmup_table(&ids, None).await, 0);
    let (data, index) = write.file_cache().stats();
    assert_eq!(data.entries + index.entries, 1);
    engine.stop().await.unwrap();
}

#[tokio::test]
async fn test_cache_inspect_warmup_newest_first() {
    use common_time::range::TimestampRange;
    use futures::StreamExt;

    let mut env = TestEnv::new().await;
    let cache_dir = create_temp_dir("");
    // Two 10-byte budgets. Once the 5-byte file fails to fit after the newest
    // 6 bytes, the older 4-byte file must not be read. Its index still fits.
    let files = [(1, 4), (2, 5), (3, 6), (4, 10)];
    let engine =
        create_warmup_engine(&mut env, cache_dir.path(), &files, 20, ReadableSize(0)).await;
    let regions: Vec<_> = files
        .iter()
        .map(|&(n, _)| Arc::downgrade(&engine.get_region(RegionId::new(11, n)).unwrap()))
        .collect();
    let manager = engine.cache_manager();
    let write = manager.write_cache().unwrap();
    let observe = || async {
        let mut rows = engine
            .scan_ssts_cache(&[], 2, true, true)
            .collect::<Vec<_>>()
            .await
            .into_iter()
            .flatten()
            .map(|e| {
                (
                    e.region_id.region_number(),
                    e.cached_size,
                    e.cached_index_size,
                )
            })
            .collect::<Vec<_>>();
        rows.sort();
        rows
    };
    let range = TimestampRange::new(Timestamp::new_millisecond(1), Timestamp::new_millisecond(4));
    write.build_warmup_job(regions.clone(), range).await;
    assert_eq!(
        observe().await,
        vec![(1, 0, 3), (2, 0, 3), (3, 6, 3), (4, 0, 0)]
    );
    let data = engine
        .inspect_caches(&[])
        .into_iter()
        .find(|e| e.cache_name == "write_cache_data")
        .unwrap();
    assert_eq!((data.capacity, data.used, data.entries), (10, 6, 1));
    // A repeated request keeps the resident files and uses only the free capacity.
    write.build_warmup_job(regions.clone(), None).await;
    assert_eq!(
        observe().await,
        vec![(1, 0, 3), (2, 0, 3), (3, 6, 3), (4, 0, 0)]
    );
    let disk = write.file_cache();
    let key =
        |n: u8, ty| IndexKey::new(RegionId::new(11, n.into()), FileId::from_bytes([n; 16]), ty);
    disk.remove(key(3, FileType::Parquet)).await;
    assert_eq!(
        observe().await,
        vec![(1, 0, 3), (2, 0, 3), (3, 0, 3), (4, 0, 0)]
    );
    for n in 1..=3 {
        disk.remove(key(n, FileType::Puffin(3))).await;
    }
    write.build_warmup_job(regions, None).await;
    assert_eq!(
        observe().await,
        vec![(1, 0, 0), (2, 0, 3), (3, 0, 3), (4, 10, 3)]
    );
    engine.stop().await.unwrap();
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
                    enable_write_cache: Some(true),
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
                enable_write_cache: Some(true),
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
    // Residency follows the original owner and counts only present parts.
    use futures::StreamExt;
    disk.remove(inventory[0].0).await;
    let rows = engine
        .scan_ssts_cache(&[], 1, true, true)
        .next()
        .await
        .unwrap();
    assert_eq!(
        (rows[0].region_id, rows[0].file_size, rows[0].cached_size),
        (target, 10, 6)
    );
    engine
        .cache_manager()
        .write_cache()
        .unwrap()
        .build_warmup_job(vec![Arc::downgrade(&region)], None)
        .await;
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
async fn test_queued_truncate_rejects_only_new_writes() {
    use store_api::region_request::RegionTruncateRequest;

    use crate::request::DdlRequest;

    let mut env = TestEnv::new().await;
    let (engine, mut rx) = create_engine_with_request_listener(&mut env).await;
    let id = RegionId::new(1, 1);
    let create = CreateRequestBuilder::new().build();
    let schema = rows_schema(&create);
    engine
        .handle_request(id, RegionRequest::Create(create))
        .await
        .unwrap();
    let region = engine.get_region(id).unwrap();
    let guard = region.region_ctx.manifest_lock_for_test().write().await;
    let editor = engine.clone();
    let edit = tokio::spawn(async move {
        editor
            .edit_region(id, test_region_edit(id, FileId::random()))
            .await
    });
    wait_until_region_is_in_editing(&region).await;

    let put = |start| {
        RegionRequest::Put(RegionPutRequest {
            rows: Rows {
                schema: schema.clone(),
                rows: build_rows(start, start + 1),
            },
            skip_wal: false,
            hint: None,
            partition_expr_version: None,
        })
    };
    let submit = |request| {
        let engine = engine.clone();
        tokio::spawn(async move { engine.handle_request(id, request).await })
    };

    // Keep the edit in progress until the worker has received both sides of the truncate.
    drain_worker_recv_events(&mut rx);
    let stalled = submit(put(0));
    wait_worker_recv_event(&mut rx).await;
    let truncate = submit_control(
        &engine,
        id,
        DdlRequest::Truncate(RegionTruncateRequest::Unflushed),
    )
    .await;
    wait_worker_recv_event(&mut rx).await;
    let later = submit(put(1));
    wait_worker_recv_event(&mut rx).await;
    let bulk = submit(RegionRequest::BulkInserts(build_bulk_insert_request(
        id, 2, 3,
    )));
    wait_worker_recv_event(&mut rx).await;
    drop(guard);

    tokio::time::timeout(Duration::from_secs(5), async {
        edit.await.unwrap().unwrap();
        assert_eq!(1, stalled.await.unwrap().unwrap().affected_rows);
        truncate.await.unwrap().unwrap();
        for write in [later, bulk] {
            let err = write.await.unwrap().unwrap_err();
            assert_eq!(StatusCode::RegionBusy, err.status_code());
        }
        assert_eq!(0, region.version().memtables.num_rows());
        engine.handle_request(id, put(3)).await.unwrap();
        assert_eq!(1, region.version().memtables.num_rows());
    })
    .await
    .expect("queued truncate did not release writes");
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

    let manifest_guard = region.region_ctx.manifest_lock_for_test().write().await;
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

    let manifest_guard = region.region_ctx.manifest_lock_for_test().write().await;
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

    let manifest_guard = region.region_ctx.manifest_lock_for_test().write().await;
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
    let manifest_guard = region.region_ctx.manifest_lock_for_test().write().await;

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
    let manifest_guard = region.region_ctx.manifest_lock_for_test().write().await;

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
    let manifest_guard = region.region_ctx.manifest_lock_for_test().write().await;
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
    edit.files_to_add[0].make_mut().inherits_source_sequence = true;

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
    assert!(!file.meta_ref().inherits_source_sequence);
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
    let manifest = region.region_ctx.manifest().await;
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
    let manifest = region.region_ctx.manifest().await;
    assert_eq!(
        Some(RowSequenceProvenance::Original),
        manifest.files[&resubmitted.file_id].row_sequence_provenance,
        "the caller states nothing about the bytes the region already shows"
    );

    reopen_region(&engine, region_id, table_dir, false, options).await;
    let reopened = engine.get_region(region_id).unwrap();
    let manifest = reopened.region_ctx.manifest().await;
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

/// Waits for an ordinary edit to enter the manifest update phase.
pub(crate) async fn wait_until_region_is_in_editing(region: &MitoRegionRef) {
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

/// Builds an edit that adds one level-zero file without changing flush progress.
pub(crate) fn test_region_edit(region_id: RegionId, file_id: FileId) -> RegionEdit {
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
async fn test_follower_alter_respects_queued_alter_after_demotion() {
    use crate::request::DdlRequest;
    use crate::test_util::set_skip_wal_request;

    let mut env = TestEnv::new().await;
    let engine = env.create_engine(MitoConfig::default()).await;
    let id = RegionId::new(1, 1);
    engine
        .handle_request(
            id,
            RegionRequest::Create(CreateRequestBuilder::new().build()),
        )
        .await
        .unwrap();
    let region = engine.get_region(id).unwrap();
    region.state_control().begin_edit(false).unwrap();

    // The first ALTER waits for the edit. Demotion makes the next ALTER eligible
    // for the in-memory follower path, but it must still run second.
    let RegionRequest::Alter(alter) = set_skip_wal_request(true) else {
        unreachable!()
    };
    let mut first = submit_control(&engine, id, DdlRequest::Alter(alter)).await;
    // An idempotent create runs on the same worker even during an edit. Its
    // reply proves the first ALTER has reached the queue before demotion.
    engine
        .handle_request(
            id,
            RegionRequest::Create(CreateRequestBuilder::new().build()),
        )
        .await
        .unwrap();
    assert!(matches!(
        first.try_recv(),
        Err(oneshot::error::TryRecvError::Empty)
    ));

    engine.set_region_role(id, RegionRole::Follower).unwrap();
    engine
        .handle_request(id, set_skip_wal_request(false))
        .await
        .unwrap();
    first.await.unwrap().unwrap();
    assert!(!region.version().options.skip_wal);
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
        let guard = region.region_ctx.manifest_lock_for_test().write().await;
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
async fn test_drop_rejects_new_requests_while_waiting_for_flush_commit() {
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

    // Neither a new DDL nor an edit can join a drop waiting on a committed flush.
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
            assert_eq!(err.status_code(), StatusCode::RegionBusy);
        }
        let err = edit.await.unwrap().unwrap_err();
        assert_eq!(err.status_code(), StatusCode::RegionBusy);
    })
    .await
    .expect("DROP left queued ALTER or edit requests unresolved");
}

/// Submits without awaiting the reply so a test can observe a deferred control request.
pub(super) async fn submit_control(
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

fn drop_request() -> crate::request::DdlRequest {
    crate::request::DdlRequest::Drop(store_api::region_request::RegionDropRequest {
        force: false,
        fast_path: false,
        partial_drop: false,
    })
}

#[tokio::test]
async fn test_failed_drop_preserves_flush_on_close_rejection() {
    use std::sync::atomic::AtomicBool;

    use super::pending_tail_test::set_pending_tails;
    use super::staging_test::drop_marker_failure_layer;
    use crate::request::DdlRequest;
    use crate::test_util::tail;

    let mut env = TestEnv::new()
        .await
        .with_node_id(1)
        .with_mock_layer(drop_marker_failure_layer(Arc::new(AtomicBool::new(true))));
    let engine = env.create_engine(MitoConfig::default()).await;
    let id = RegionId::new(1, 1);
    engine
        .handle_request(
            id,
            RegionRequest::Create(CreateRequestBuilder::new().build()),
        )
        .await
        .unwrap();
    set_pending_tails(&engine, id, vec![tail(1, 0, 1)]).await;
    let region = engine.get_region(id).unwrap();
    let guard = region.region_ctx.manifest_lock_for_test().write().await;
    let writer = engine.clone();
    let edit = tokio::spawn(async move {
        writer
            .edit_region(id, test_region_edit(id, FileId::random()))
            .await
    });
    wait_until_region_is_in_editing(&region).await;

    let removal = submit_control(&engine, id, drop_request()).await;
    let close = submit_control(
        &engine,
        id,
        DdlRequest::Close(RegionCloseRequest::default()),
    )
    .await;
    let strict = submit_control(
        &engine,
        id,
        DdlRequest::Close(RegionCloseRequest {
            flush_on_close: true,
        }),
    )
    .await;
    drop(guard);
    tokio::time::timeout(Duration::from_secs(5), async {
        edit.await.unwrap().unwrap();
        removal.await.unwrap().unwrap_err();
        close.await.unwrap().unwrap();
        assert!(matches!(
            strict.await.unwrap(),
            Err(crate::error::Error::RegionPendingTails { .. })
        ));
    })
    .await
    .unwrap();
}

#[rstest::rstest]
#[case::success(false)]
#[case::marker_failure(true)]
#[tokio::test]
async fn test_drop_during_edit(#[case] fail_marker: bool) {
    use super::staging_test::drop_marker_failure_layer;
    use crate::request::DdlRequest;
    use std::sync::atomic::AtomicBool;
    use store_api::region_request::RegionFlushRequest;
    let mut env = TestEnv::new()
        .await
        .with_mock_layer(drop_marker_failure_layer(Arc::new(AtomicBool::new(
            fail_marker,
        ))));
    let engine = env
        .create_engine(MitoConfig {
            num_workers: 1,
            schedule_compaction_after_edit: false,
            ..Default::default()
        })
        .await;
    let id = RegionId::new(1, 1);
    let other = RegionId::new(1, 2);
    for region_id in [id, other] {
        engine
            .handle_request(
                region_id,
                RegionRequest::Create(CreateRequestBuilder::new().build()),
            )
            .await
            .unwrap();
    }
    let region = engine.get_region(id).unwrap();
    let guard = region.region_ctx.manifest_lock_for_test().write().await;
    let e = engine.clone();
    let active = tokio::spawn(async move {
        e.edit_region(id, test_region_edit(id, FileId::random()))
            .await
    });
    wait_until_region_is_in_editing(&region).await;
    let (tx, queued) = oneshot::channel();
    engine
        .inner
        .workers
        .submit_to_worker(
            id,
            WorkerRequest::EditRegion(RegionEditRequest::new(
                id,
                test_region_edit(id, FileId::random()),
                false,
                tx,
            )),
        )
        .await
        .unwrap();
    let flush = submit_control(
        &engine,
        id,
        DdlRequest::Flush(RegionFlushRequest::default()),
    )
    .await;
    let mut removal = submit_control(&engine, id, drop_request()).await;
    let duplicate = submit_control(&engine, id, drop_request()).await;
    let close = if fail_marker {
        None
    } else {
        Some(
            submit_control(
                &engine,
                id,
                DdlRequest::Close(RegionCloseRequest::default()),
            )
            .await,
        )
    };
    tokio::time::timeout(Duration::from_secs(5), async {
        crate::test_util::flush_region(&engine, other, None).await;
        assert!(matches!(
            removal.try_recv(),
            Err(oneshot::error::TryRecvError::Empty)
        ));
        assert_eq!(
            duplicate.await.unwrap().unwrap_err().status_code(),
            StatusCode::RegionBusy
        );
        let err = engine
            .edit_region(id, test_region_edit(id, FileId::random()))
            .await
            .unwrap_err();
        assert_eq!(err.status_code(), StatusCode::RegionBusy);
        let err = engine
            .handle_request(
                id,
                RegionRequest::BulkInserts(build_bulk_insert_request(id, 0, 1)),
            )
            .await
            .unwrap_err();
        assert_eq!(err.status_code(), StatusCode::RegionBusy);
        drop(guard);
        active.await.unwrap().unwrap();
        let result = removal.await.unwrap();
        let Some(close) = close else {
            result.unwrap_err();
            queued.await.unwrap().unwrap();
            flush.await.unwrap().unwrap();
            assert!(region.is_writable());
            return;
        };
        result.unwrap();
        close.await.unwrap().unwrap();
        assert_eq!(
            flush.await.unwrap().unwrap_err().status_code(),
            StatusCode::RegionNotFound
        );
        assert_eq!(
            queued.await.unwrap().unwrap_err().status_code(),
            StatusCode::RegionNotFound
        );
        assert!(engine.get_region(id).is_none());
    })
    .await
    .unwrap();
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
    let mut guard = region.region_ctx.manifest_lock_for_test().write().await;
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
    let guard = region.region_ctx.manifest_lock_for_test().write().await;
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
    let guard = region.region_ctx.manifest_lock_for_test().write().await;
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
            requirements: store_api::region_request::RegionRequirements::empty(),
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
            .region_ctx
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

#[rstest::rstest]
#[case::serial(false)]
#[case::overlap(true)]
#[tokio::test]
async fn test_flush_manifest_during_edit(#[case] overlap: bool) {
    use store_api::region_request::RegionFlushRequest;

    use super::object_store_wal_test::wait_until;
    use crate::request::DdlRequest;

    let mut env = TestEnv::new().await;
    let engine = env
        .create_engine(MitoConfig {
            num_workers: 1,
            schedule_compaction_after_edit: false,
            ..Default::default()
        })
        .await;
    let id = RegionId::new(1, 1);
    let create = CreateRequestBuilder::new().build();
    let schema = rows_schema(&create);
    engine
        .handle_request(id, RegionRequest::Create(create))
        .await
        .unwrap();
    put_rows(
        &engine,
        id,
        Rows {
            schema,
            rows: build_rows(0, 3),
        },
    )
    .await;
    let region = engine.get_region(id).unwrap();
    let manager = region.region_ctx.manifest_lock_for_test();
    let file_id = FileId::from_bytes([42; 16]);
    let edit = || engine.edit_region(id, test_region_edit(id, file_id));
    tokio::time::timeout(Duration::from_secs(15), async {
        // Tokio's fair RwLock blocks new readers once the flush writer queues.
        // An edit admitted now enters Editing but cannot publish before that flush.
        let guard = manager.read().await;
        let flush = submit_control(
            &engine,
            id,
            DdlRequest::Flush(RegionFlushRequest::default()),
        )
        .await;
        wait_until(|| manager.try_read().is_err()).await;
        if overlap {
            let (edited, flushed) = tokio::join!(edit(), async {
                wait_until_region_is_in_editing(&region).await;
                drop(guard);
                flush.await.unwrap()
            });
            edited.unwrap();
            flushed.unwrap();
        } else {
            drop(guard);
            flush.await.unwrap().unwrap();
            edit().await.unwrap();
        }
        let manifest = region.region_ctx.manifest().await;
        assert_eq!(manifest.files.len(), 2);
        assert!(manifest.files.contains_key(&file_id));
        assert!(region.version().memtables.is_empty());
        assert_eq!(manifest.flushed_sequence, 3);
    })
    .await
    .unwrap();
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

#[rstest::rstest]
#[case::edit_completion(false)]
#[case::follower_alter(true)]
#[tokio::test]
async fn test_deferred_flush_queue_is_bounded_and_drains_after_role_change(
    #[case] submit_alter: bool,
) {
    use store_api::region_request::{
        AlterKind, RegionAlterRequest, RegionFlushReason, RegionFlushRequest, SetRegionOption,
    };

    use crate::request::DdlRequest;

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
    let guard = region.region_ctx.manifest_lock_for_test().write().await;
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

    if submit_alter {
        // A full queue must not mask the role error for a leader-only ALTER.
        let alter = RegionAlterRequest {
            kind: AlterKind::SetRegionOptions {
                options: vec![SetRegionOption::Ttl(None)],
            },
        };
        let err = tokio::time::timeout(
            Duration::from_secs(5),
            engine.handle_request(region_id, RegionRequest::Alter(alter)),
        )
        .await
        .unwrap()
        .unwrap_err();
        assert_eq!(StatusCode::RegionNotReady, err.status_code());
    }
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
            enable_write_cache: Some(true),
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
    let before = region.region_ctx.manifest().await;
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
    let after = region.region_ctx.manifest().await;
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
    assert!(region.region_ctx.manifest().await.files.is_empty());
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
    let imported_sequence = region.region_ctx.manifest().await.files[&imported_id].sequence;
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
    let before = region.region_ctx.manifest().await;
    assert_eq!(before.files[&imported_id].sequence, imported_sequence);
    let sequence = region.version_control.current().last_sequence;
    assert!(before.files[&first.file_id].sequence.unwrap().get() < sequence);
    engine.ingest_ssts(region_id, vec![first], 0).await.unwrap();
    assert_eq!(
        before.manifest_version,
        region.region_ctx.manifest().await.manifest_version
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
    let initial = region.region_ctx.manifest().await;
    engine
        .ingest_narthex_group(id, vec![], index.clone(), 0)
        .await
        .unwrap();
    assert_eq!(
        initial.manifest_version,
        region.region_ctx.manifest().await.manifest_version
    );

    engine
        .ingest_narthex_group(id, files.clone(), index.clone(), 0)
        .await
        .unwrap();
    let first = region.region_ctx.manifest().await;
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
        region.region_ctx.manifest().await.manifest_version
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
    let before = region.region_ctx.manifest().await;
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
    let unchanged = region.region_ctx.manifest().await;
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
    let published = region.region_ctx.manifest().await;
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
    let before_retry = region.region_ctx.manifest().await;
    engine
        .ingest_samples_with_series_index(region_id, samples, index, 0)
        .await
        .unwrap();
    let after_retry = region.region_ctx.manifest().await;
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
        f.inherits_source_sequence = true;
        f.file_id = FileId::random();
        f
    };
    let pair = || (file("files_to_add"), file("series_indexes_to_add"));
    let (a, b, c, d) = (pair(), pair(), pair(), pair());
    let region = engine.get_region(id).unwrap();
    let before = region.region_ctx.manifest().await.manifest_version;
    let guard = region.region_ctx.manifest_lock_for_test().write().await;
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
    let committed = region.region_ctx.manifest().await;
    assert_eq!(committed.manifest_version, before + 3);
    assert_eq!(committed.series_indexes.len(), 4);
    assert_eq!(committed.files.len(), 4);
    assert_eq!(
        engine
            .get_region_statistic(id)
            .unwrap()
            .ingested_parquet_bytes,
        4 * a.0.file_size
    );
    crate::test_util::reopen_region(&engine, id, dir, false, options).await;
    let reopened = engine.get_region(id).unwrap();
    let replayed = reopened.region_ctx.manifest().await;
    assert_eq!(replayed.series_indexes.len(), 4);
    assert!(
        replayed
            .files
            .values()
            .chain(replayed.series_indexes.values())
            .all(|file| !file.inherits_source_sequence)
    );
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
async fn test_periodic_flush_during_edit() {
    use super::object_store_wal_test::wait_until;
    let now = current_time_millis();
    let clock = Arc::new(MockTimeProvider::new(now));
    let mut env = TestEnv::new().await;
    let engine = env
        .create_engine_with_time(
            MitoConfig {
                num_workers: 1,
                auto_flush_interval: Duration::from_secs(60),
                schedule_compaction_after_edit: false,
                ..Default::default()
            },
            None,
            None,
            clock.clone(),
        )
        .await;
    let id = RegionId::new(1, 1);
    let other = RegionId::new(1, 2);
    let create = CreateRequestBuilder::new().build();
    let schema = rows_schema(&create);
    for target in [id, other] {
        engine
            .handle_request(target, RegionRequest::Create(create.clone()))
            .await
            .unwrap();
    }
    let rows = || Rows {
        schema: schema.clone(),
        rows: build_rows(0, 3),
    };
    put_rows(&engine, id, rows()).await;
    let region = engine.get_region(id).unwrap();
    let witness = engine.get_region(other).unwrap();
    let manager = region.region_ctx.manifest_lock_for_test();
    tokio::time::timeout(Duration::from_secs(20), async {
        let guard = manager.read().await;
        let edit = engine.edit_region(id, test_region_edit(id, FileId::from_bytes([1; 16])));
        let (result, ()) = tokio::join!(edit, async {
            wait_until_region_is_in_editing(&region).await;
            put_rows(&engine, other, rows()).await;
            let at = now + 600_000;
            clock.set_now(at);
            clock.set_elapsed(600_000);
            wait_until(|| witness.last_flush_millis() == at).await;
            clock.set_elapsed(0);
            // The edit still holds up publication. The worker must have frozen
            // the target memtable at the same periodic check as the witness.
            assert_eq!(region.version().memtables.immutables().len(), 1);
            drop(guard);
        });
        result.unwrap();
        wait_until(|| region.version().memtables.is_empty()).await;
        let manifest = region.region_ctx.manifest().await;
        assert_eq!(manifest.files.len(), 2);
        assert!(manifest.flushed_entry_id > 0);
    })
    .await
    .unwrap();
}
