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
use std::sync::{Arc, Mutex};
use std::time::Duration;

use api::v1::{ArrowIpc, Rows};
use common_error::ext::{ErrorExt, WhateverResult};
use common_error::status_code::StatusCode;
use common_recordbatch::DfRecordBatch;
use common_test_util::flight::encode_to_flight_data;
use common_time::Timestamp;
use common_time::util::current_time_millis;
use datatypes::arrow::array::{ArrayRef, Float64Array, StringArray, TimestampMillisecondArray};
use datatypes::arrow::datatypes::{DataType, Field, Schema, TimeUnit};
use object_store::ObjectStore;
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
use crate::region::{MitoRegionRef, RegionLeaderState, RegionRoleState};
use crate::request::{RegionEditRequest, WorkerRequest};
use crate::sst::file::{ColumnIndexMetadata, FileMeta, IndexType};
use crate::sst::location;
use crate::test_util::{CreateRequestBuilder, TestEnv, build_rows, rows_schema};
use crate::time_provider::mock::MockTimeProvider;

#[tokio::test]
async fn test_delayed_series_index_notification_after_removal() -> WhateverResult<()> {
    use crate::test_util::sst_util::new_sparse_primary_key;
    use crate::test_util::{
        build_series_index_request, flush_region, sparse_metric_create_request, sparse_metric_put,
    };
    let mut env = TestEnv::new().await;
    let engine = env
        .create_engine(MitoConfig {
            experimental_enable_series_index: true,
            experimental_series_index_min_files: 1,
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
                            series_indexes_to_add: vec![index.meta_ref().clone()],
                            ..Default::default()
                        },
                        waiters: crate::request::Waiters::one(tx),
                        result: Ok(crate::request::RegionEditOutcome::Written),
                        is_staging: false,
                        update_region_state: false,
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
                        files_to_add: vec![FileMeta {
                            region_id,
                            file_id: FileId::random(),
                            ..Default::default()
                        }],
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
        files_to_add: vec![meta],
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

#[tokio::test]
async fn test_raw_add_only_region_edits_are_merged() {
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
    let second_file_id = FileId::random();
    let second_edit = test_region_edit(region.region_id, second_file_id);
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

    // The first edit gets sequence 1. The merged queued edit gets sequence 2,
    // so both files from the second and third requests share sequence 2.
    assert_eq!(Some(1), region_file_sequence(&region, first_file_id));
    assert_eq!(Some(2), region_file_sequence(&region, second_file_id));
    assert_eq!(Some(2), region_file_sequence(&region, third_file_id));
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
    second_edit.files_to_add[0].sequence = NonZeroU64::new(99);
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
    assert_eq!(
        region.state(),
        RegionRoleState::Leader(RegionLeaderState::Editing)
    );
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
    edit.files_to_add[0].preserve_row_sequence = true;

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
    edit.files_to_add[0].row_sequence_provenance =
        Some(RowSequenceProvenance::original(region_id, file_id));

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

/// A shared reference reclassifies a visible L0 file without moving its bytes, so it states what
/// that object states: a caller-supplied window or key range cannot narrow it, because a read
/// prunes a file by its own bounds before it checks the proof the reference inherited.
#[cfg(feature = "enterprise")]
#[tokio::test]
async fn test_shared_reclassification_keeps_the_visible_row_bounds() {
    use bytes::Bytes;
    use common_recordbatch::RecordBatches;
    use datafusion_common::ScalarValue;
    use datafusion_expr::{col, lit};
    use datatypes::value::Value;
    use partition::expr::{PartitionExpr, RestrictedOp, col as partition_col};
    use store_api::storage::{CursorShard, ScanRequest};

    use crate::engine::scan_slice_test::{piece_scan, scan_row_sequences};
    use crate::read::flat_projection::FlatProjectionMapper;
    use crate::read::scan_region::{PredicateGroup, ScanInput};
    use crate::sst::file::{FileHandle, LEVEL_SHARED, SHARED_LEVEL_SLOT};
    use crate::test_util::sst_util::new_primary_key;
    use crate::test_util::{
        flush_region, new_noop_file_purger, put_rows, reopen_region, rows_schema,
    };

    /// Rows of the region inside the window `[0s, 3s)`, which only contains the flushed rows.
    async fn rows_in_window(engine: &MitoEngine, region_id: RegionId) -> usize {
        let request = ScanRequest {
            filters: vec![
                col("ts")
                    .gt_eq(lit(ScalarValue::TimestampMillisecond(Some(0), None)))
                    .and(col("ts").lt(lit(ScalarValue::TimestampMillisecond(Some(3_000), None)))),
            ],
            ..Default::default()
        };
        let stream = engine.scan_to_stream(region_id, request).await.unwrap();
        RecordBatches::try_collect(stream)
            .await
            .unwrap()
            .iter()
            .map(|batch| batch.num_rows())
            .sum()
    }

    /// The rows of tag `tag` and the sequence each carries, read through an exact scan that opts
    /// into the files' own numbers.
    async fn tag_rows(engine: &MitoEngine, region_id: RegionId, tag: &str) -> Vec<(i64, u64)> {
        let snapshot = engine
            .get_region(region_id)
            .unwrap()
            .version_control
            .committed_sequence();
        scan_row_sequences(
            engine,
            region_id,
            ScanRequest {
                filters: vec![col("tag_0").eq(lit(tag))],
                ..piece_scan(region_id, vec![CursorShard::whole_domain(0)], 0, snapshot)
            },
        )
        .await
    }

    /// Whether the scanner skips `file` by its manifest-level bounds for `tag_0 = tag`.
    fn prunes(region: &MitoRegionRef, file: &FileHandle, tag: &str) -> bool {
        let metadata = region.version().metadata.clone();
        let mapper = FlatProjectionMapper::new(&metadata, [0, 1, 2]).unwrap();
        let predicate = PredicateGroup::new(&metadata, &[col("tag_0").eq(lit(tag))]).unwrap();
        ScanInput::builder(region.access_layer.clone(), mapper)
            .with_predicate(predicate)
            .build()
            .can_manifest_prune_file(file)
    }

    let mut env = TestEnv::with_prefix("shared-reclassification-bounds").await;
    let engine = env
        .create_engine(MitoConfig {
            schedule_compaction_after_edit: false,
            ..Default::default()
        })
        .await;
    let region_id = RegionId::new(1, 1);
    let create = CreateRequestBuilder::new()
        .insert_option("append_mode", "true")
        .insert_option("preserve_row_sequence", "true")
        .build();
    engine
        .handle_request(region_id, RegionRequest::Create(create.clone()))
        .await
        .unwrap();
    put_rows(
        &engine,
        region_id,
        Rows {
            schema: rows_schema(&create),
            rows: build_rows(0, 3),
        },
    )
    .await;
    flush_region(&engine, region_id, None).await;
    assert_eq!(3, rows_in_window(&engine, region_id).await);

    let region = engine.get_region(region_id).unwrap();
    let source = region.version().ssts.levels()[0]
        .files()
        .next()
        .expect("the flush writes one file")
        .meta_ref()
        .clone();
    assert!(
        source.has_original_row_sequences(),
        "the preserving flush proves its rows"
    );
    let source_min = source
        .primary_key_min
        .clone()
        .expect("the flush records the object's key range");
    let source_max = source
        .primary_key_max
        .clone()
        .expect("the flush records the object's key range");
    let row_of_tag_1 = vec![(1_000, 2)];
    assert_eq!(
        row_of_tag_1,
        tag_rows(&engine, region_id, "1").await,
        "the flushed row of tag `1` is visible before the move"
    );
    // Well-formed bounds of the same encoding, disjoint from every key the object holds: a file
    // that stated them would be pruned from a read of the row they exclude.
    let supplied = Bytes::from(new_primary_key(&["zz"]));
    assert!(
        source_max < supplied,
        "the supplied key range excludes every key the object holds"
    );
    let supplied_meta = FileMeta {
        primary_key_min: Some(supplied.clone()),
        primary_key_max: Some(supplied),
        ..source.clone()
    };
    assert!(
        prunes(
            &region,
            &FileHandle::new(supplied_meta.clone(), new_noop_file_purger()),
            "1"
        ),
        "the supplied key range would prune the file from the read of that row"
    );
    assert!(
        !prunes(
            &region,
            &FileHandle::new(source.clone(), new_noop_file_purger()),
            "1"
        ),
        "the object's own key range holds the row, so its file cannot be pruned"
    );
    let scope = PartitionExpr::new(
        partition_col("tag_0"),
        RestrictedOp::GtEq,
        Value::UInt32(1).into(),
    );
    engine
        .edit_region(
            region_id,
            RegionEdit {
                files_to_add: vec![FileMeta {
                    level: LEVEL_SHARED,
                    // A falsely disjoint window and a scope this object never had.
                    time_range: (
                        Timestamp::new_millisecond(10_000),
                        Timestamp::new_millisecond(10_000),
                    ),
                    partition_expr: Some(scope.into()),
                    row_sequence_provenance: None,
                    ..supplied_meta
                }],
                ..Default::default()
            },
        )
        .await
        .unwrap();

    let region = engine.get_region(region_id).unwrap();
    let version = region.version();
    let shared_handle = &version.ssts.levels()[SHARED_LEVEL_SLOT].files[&source.file_id];
    let shared = shared_handle.meta_ref().clone();
    assert_eq!(
        source.time_range, shared.time_range,
        "the moved object keeps the bounds its rows have"
    );
    assert_eq!(
        (Some(source_min), Some(source_max)),
        (
            shared.primary_key_min.clone(),
            shared.primary_key_max.clone()
        ),
        "the moved object keeps the key range its rows have"
    );
    assert!(
        !prunes(&region, shared_handle, "1"),
        "the installed reference states the object's own key range"
    );
    assert_eq!(source.partition_expr, shared.partition_expr);
    assert_eq!(
        source.row_sequence_provenance,
        shared.row_sequence_provenance
    );
    assert!(shared.has_original_row_sequences());
    assert!(version.ssts.levels()[0].files.is_empty());
    assert_eq!(
        3,
        rows_in_window(&engine, region_id).await,
        "the original timestamps stay readable after the move"
    );
    assert_eq!(
        row_of_tag_1,
        tag_rows(&engine, region_id, "1").await,
        "the row the supplied key range excluded is still served, with its own sequence"
    );
    let manifest = region.manifest_ctx.manifest().await;
    assert_eq!(
        source.time_range,
        manifest.files[&source.file_id].time_range
    );
    assert_eq!(
        source.primary_key_min, manifest.files[&source.file_id].primary_key_min,
        "the manifest commits the object's own key range"
    );

    reopen_region(
        &engine,
        region_id,
        region.table_dir().to_string(),
        true,
        create.options.clone(),
    )
    .await;
    let reopened = engine.get_region(region_id).unwrap();
    assert_eq!(
        manifest.files[&source.file_id].as_ref(),
        reopened.version().ssts.levels()[SHARED_LEVEL_SLOT].files[&source.file_id].meta_ref()
    );
    assert_eq!(
        3,
        rows_in_window(&engine, region_id).await,
        "a reopen rebuilds the same bounds"
    );
    assert_eq!(
        row_of_tag_1,
        tag_rows(&engine, region_id, "1").await,
        "a reopen rebuilds the same key range, so the row is still served"
    );
}

/// A level slot and the manifest are keyed by bare `FileId`, while a handle names one physical
/// object. Installing another creator's file under a live `FileId` must show that object's own
/// bounds, index generation and proof, and a delayed notification must not switch the region back
/// to the object the manifest replaced.
#[tokio::test]
async fn test_same_file_id_of_another_creator_installs_the_committed_handle() {
    use crate::sst::file::{RegionFileId, RowSequenceProvenance};
    use crate::test_util::reopen_region;

    /// Installs `meta` the way a copy or repartition route does, keeping the stated inventory.
    async fn install_reference(engine: &MitoEngine, region_id: RegionId, meta: FileMeta) {
        let (tx, rx) = oneshot::channel();
        let request = RegionEditRequest::new(
            region_id,
            RegionEdit {
                files_to_add: vec![meta],
                ..Default::default()
            },
            false,
            tx,
        )
        .for_copy_region();
        engine
            .inner
            .workers
            .submit_to_worker(region_id, WorkerRequest::EditRegion(request))
            .await
            .unwrap();
        rx.await.unwrap().unwrap();
    }

    let mut env = TestEnv::with_prefix("same-file-id-other-creator").await;
    let engine = env
        .create_engine(MitoConfig {
            schedule_compaction_after_edit: false,
            ..Default::default()
        })
        .await;
    let region_id = RegionId::new(1, 1);
    let creator_id = RegionId::new(1, 0);
    engine
        .handle_request(
            region_id,
            RegionRequest::Create(CreateRequestBuilder::new().build()),
        )
        .await
        .unwrap();
    let file_id = FileId::random();
    let creator = FileMeta {
        region_id: creator_id,
        file_id,
        index_version: 2,
        available_indexes: smallvec::smallvec![IndexType::InvertedIndex],
        index_file_size: 100,
        num_rows: 7,
        time_range: (
            Timestamp::new_millisecond(5_000),
            Timestamp::new_millisecond(6_000),
        ),
        row_sequence_provenance: Some(RowSequenceProvenance::original(creator_id, file_id)),
        ..Default::default()
    };
    install_reference(&engine, region_id, creator.clone()).await;
    let region = engine.get_region(region_id).unwrap();
    assert_eq!(
        creator.row_sequence_provenance,
        region.version().ssts.levels()[0].files[&file_id]
            .meta_ref()
            .row_sequence_provenance,
        "the reference keeps the proof its inventory states"
    );

    // A physical copy of the same bytes reuses the file ID under this region with its own index
    // generation of equal freshness and no proof of the numbers inside them.
    let copy = FileMeta {
        region_id,
        file_id,
        index_version: 2,
        available_indexes: smallvec::smallvec![IndexType::BloomFilterIndex],
        index_file_size: 200,
        num_rows: 3,
        time_range: (
            Timestamp::new_millisecond(0),
            Timestamp::new_millisecond(1_000),
        ),
        ..Default::default()
    };
    install_reference(&engine, region_id, copy.clone()).await;

    let installed = region.version().ssts.levels()[0].files[&file_id]
        .meta_ref()
        .clone();
    assert_eq!(RegionFileId::new(region_id, file_id), installed.file_id());
    assert_eq!(copy.time_range, installed.time_range);
    assert_eq!(copy.num_rows, installed.num_rows);
    assert_eq!(copy.available_indexes, installed.available_indexes);
    assert_eq!(copy.index_file_size, installed.index_file_size);
    assert_eq!(
        None, installed.row_sequence_provenance,
        "another creator's proof is not carried across"
    );
    let manifest = region.manifest_ctx.manifest().await;
    assert_eq!(
        RegionFileId::new(region_id, file_id),
        manifest.files[&file_id].file_id()
    );

    // A delayed notification of the replaced object states a newer index generation of its own;
    // it must not switch the region back to an object the manifest no longer commits.
    let mut stale = creator;
    stale.index_version = 3;
    region
        .apply_published_edit(
            RegionEdit {
                files_to_add: vec![stale],
                ..Default::default()
            },
            &[],
        )
        .await;
    let after_late = region.version().ssts.levels()[0].files[&file_id]
        .meta_ref()
        .clone();
    assert_eq!(RegionFileId::new(region_id, file_id), after_late.file_id());
    assert_eq!(copy.time_range, after_late.time_range);
    assert_eq!(copy.num_rows, after_late.num_rows);

    reopen_region(
        &engine,
        region_id,
        region.table_dir().to_string(),
        true,
        Default::default(),
    )
    .await;
    let reopened = engine.get_region(region_id).unwrap();
    let manifest = reopened.manifest_ctx.manifest().await;
    let visible = reopened.version().ssts.levels()[0].files[&file_id]
        .meta_ref()
        .clone();
    assert_eq!(RegionFileId::new(region_id, file_id), visible.file_id());
    assert_eq!(manifest.files[&file_id].as_ref(), &visible);
}

async fn wait_until_region_is_in_editing(region: &MitoRegionRef) {
    tokio::time::timeout(Duration::from_secs(3), async {
        while region.state() != RegionRoleState::Leader(RegionLeaderState::Editing) {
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
        files_to_add: vec![FileMeta {
            region_id,
            file_id,
            level: 0,
            ..Default::default()
        }],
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
                    files_to_add: vec![sst],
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
    assert_eq!(RegionRoleState::Follower, region.state());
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
        file.region_id = region_id;
    }
    // Even a valid Parquet entry before the Narthex samples must not be admitted.
    edit.files_to_add.insert(
        0,
        FileMeta {
            region_id,
            file_id: FileId::random(),
            ..Default::default()
        },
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

    struct FailingDeleter(Arc<std::sync::atomic::AtomicUsize>);
    impl oio::Delete for FailingDeleter {
        async fn delete(&mut self, _: &str, _: object_store::layers::mock::OpDelete) -> Result<()> {
            self.0.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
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
    let attempts = Arc::new(std::sync::atomic::AtomicUsize::new(0));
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
    for _ in 0..2 {
        tracker.track(&[SstInfo {
            file_id: FileId::random(),
            format: edit.files_to_add[0].format.clone(),
            ..Default::default()
        }]);
    }
    fail.store(true, std::sync::atomic::Ordering::Relaxed);
    assert!(tracker.cleanup_for_test().await.is_err());
    assert_eq!(0, tracker.num_tracked_files());
    tracker.cleanup_for_test().await.unwrap();
    assert_eq!(2, attempts.load(std::sync::atomic::Ordering::Relaxed));
}
