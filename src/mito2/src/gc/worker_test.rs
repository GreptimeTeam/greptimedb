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

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use api::v1::Rows;
use async_trait::async_trait;
use bytes::Bytes;
use common_base::Plugins;
use common_base::readable_size::ReadableSize;
use common_datasource::compression::CompressionType;
use common_telemetry::init_default_ut_logging;
use common_time::Timestamp;
use futures::TryStreamExt;
use object_store::layers::mock::{
    Error as MockError, ErrorKind, MockLayer, MockLayerBuilder, Result as MockResult,
    Timestamp as ObjectTimestamp, oio,
};
use object_store::{Entry, ObjectStore, services};
use store_api::metadata::RegionMetadataRef;
use store_api::region_engine::{RegionEngine as _, RegionRole};
use store_api::region_request::RegionRequest;
use store_api::storage::{FileId, FileRef, FileRefsManifest, GcReport, IndexVersion, RegionId};

use crate::access_layer::AccessLayerRef;
use crate::cache::file_cache::{FileType, IndexKey, IndexValue};
use crate::config::MitoConfig;
use crate::engine::MitoEngine;
use crate::engine::pending_tail_test::set_pending_tails;
use crate::engine::region_hook::{RegionGcInfo, RegionHook, RegionHookRef};
use crate::error::UnexpectedSnafu;
use crate::gc::{DeletableFiles, GcConfig, LocalGcWorker, should_delete_file};
use crate::manifest::action::{RegionEdit, RegionMetaAction, RegionMetaActionList, RemovedFile};
use crate::manifest::storage::{delta_file, gen_path};
use crate::metrics::{GC_ERRORS_TOTAL, GC_SKIPPED_UNPARSABLE_FILES};
use crate::region::{MitoRegionRef, RegionLeaderState};
use crate::sst::file::{
    ColumnIndexMetadata, FileHandle, FileMeta, IndexType, RegionFileId, RegionIndexId,
};
use crate::sst::location;
use crate::test_util::{
    CreateRequestBuilder, TestEnv, build_rows, flush_region, put_rows, rows_schema, tail,
};
use crate::worker::DROPPING_MARKER_FILE;

async fn create_gc_worker(
    mito_engine: &MitoEngine,
    regions: BTreeMap<RegionId, Option<MitoRegionRef>>,
    file_ref_manifest: &FileRefsManifest,
    full_file_listing: bool,
) -> LocalGcWorker {
    let access_layer = regions
        .first_key_value()
        .as_ref()
        .unwrap()
        .1
        .as_ref()
        .unwrap()
        .access_layer
        .clone();
    let cache_manager = mito_engine.cache_manager();

    LocalGcWorker::try_new(
        access_layer,
        Some(cache_manager),
        regions,
        mito_engine.mito_config().gc.clone(),
        file_ref_manifest.clone(),
        &mito_engine.gc_limiter(),
        full_file_listing,
        mito_engine.region_hook(),
    )
    .await
    .unwrap()
}

struct IndexGcTestEnv {
    engine: MitoEngine,
    region: MitoRegionRef,
    worker: LocalGcWorker,
    meta: FileMeta,
    entries: Vec<Entry>,
    removed_files: BTreeMap<Timestamp, HashSet<RemovedFile>>,
    _env: TestEnv,
}

impl IndexGcTestEnv {
    async fn new(full_file_listing: bool) -> Self {
        let mut env = TestEnv::new().await;
        let engine = env
            .create_engine(MitoConfig {
                gc: GcConfig {
                    enable: true,
                    lingering_time: Some(std::time::Duration::from_secs(60 * 60)),
                    ..Default::default()
                },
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
        let meta = FileMeta {
            region_id,
            file_id: FileId::random(),
            available_indexes: smallvec::smallvec![IndexType::InvertedIndex],
            ..Default::default()
        };
        let layer = &region.access_layer;
        let paths = [
            location::sst_file_path(layer.table_dir(), meta.file_id(), layer.path_type()),
            location::index_file_path(layer.table_dir(), meta.index_id(), layer.path_type()),
            location::index_file_path(
                layer.table_dir(),
                RegionIndexId::new(meta.file_id(), 1),
                layer.path_type(),
            ),
        ];
        let mut entries = Vec::new();
        for path in paths {
            entries.push(write_and_list_entry(layer.object_store(), &path).await);
        }
        let removed_files = BTreeMap::from([(
            Timestamp::new_millisecond(0),
            HashSet::from([
                RemovedFile::File(meta.file_id, Some(1)),
                RemovedFile::Index(meta.file_id, 0),
                RemovedFile::Index(meta.file_id, 1),
            ]),
        )]);
        let worker = create_gc_worker(
            &engine,
            BTreeMap::from([(region_id, Some(region.clone()))]),
            &FileRefsManifest::default(),
            full_file_listing,
        )
        .await;
        Self {
            engine,
            region,
            worker,
            meta,
            entries,
            removed_files,
            _env: env,
        }
    }
}

#[rstest::rstest]
#[tokio::test]
async fn test_gc_keeps_sst_across_index_versions(
    #[values(false, true)] full_file_listing: bool,
    #[values(false, true)] old_reader_last: bool,
) {
    use crate::sst::version::SstVersion;

    let env = IndexGcTestEnv::new(full_file_listing).await;
    let meta = &env.meta;
    let region_id = meta.region_id;
    let mut version = SstVersion::new(crate::test_util::memtable_util::metadata_for_test());
    version.add_files(env.region.file_purger.clone(), [meta.clone()].into_iter());
    let old = version.levels()[0].files[&meta.file_id].clone();
    let updated = FileMeta {
        index_version: 1,
        ..meta.clone()
    };
    version.add_files(env.region.file_purger.clone(), [updated].into_iter());
    let new = version.levels()[0].files[&meta.file_id].clone();
    version.mark_all_deleted();
    drop(version);

    let (first, last) = if old_reader_last {
        (new, old)
    } else {
        (old, new)
    };
    let released_version = first.index_id().version;
    let live_version = last.index_id().version;
    let mut handles = [Some(first), Some(last)];
    for released in 0..=2 {
        if released > 0 {
            drop(handles[released - 1].take());
        }
        let refs = env
            .engine
            .get_snapshot_of_file_refs([region_id], HashMap::new())
            .await
            .unwrap();
        let refs = refs.file_refs.get(&region_id).cloned().unwrap_or_default();
        let expected_versions = match released {
            0 => vec![0, 1],
            1 => vec![live_version],
            _ => vec![],
        };
        assert_eq!(
            refs,
            expected_versions
                .into_iter()
                .map(|v| FileRef::new(region_id, meta.file_id, Some(v)))
                .collect()
        );
        let tmp_refs = refs
            .into_iter()
            .map(|f| (f.file_id, f.index_version))
            .collect();
        let DeletableFiles { files: deleted, .. } = env
            .worker
            .list_to_be_deleted_files(
                region_id,
                &HashMap::new(),
                &tmp_refs,
                env.removed_files.clone(),
                env.entries.clone(),
            )
            .await
            .unwrap();
        let deleted: HashSet<_> = deleted.into_iter().collect();
        let expected = match released {
            0 => HashSet::new(),
            1 => HashSet::from([RemovedFile::Index(meta.file_id, released_version)]),
            _ => HashSet::from([
                RemovedFile::File(meta.file_id, if full_file_listing { None } else { Some(1) }),
                RemovedFile::Index(meta.file_id, 0),
                RemovedFile::Index(meta.file_id, 1),
            ]),
        };
        assert_eq!(deleted, expected);
    }
}

#[rstest::rstest]
#[case::manifest(true, Some(3))]
#[case::no_index_reader(false, None)]
#[case::old_index_reader(false, Some(0))]
#[case::other_index_reader(false, Some(3))]
#[tokio::test]
async fn test_gc_reference_protects_parquet_and_only_its_index(
    #[values(false, true)] full_file_listing: bool,
    #[case] in_manifest: bool,
    #[case] index_version: Option<IndexVersion>,
) {
    let env = IndexGcTestEnv::new(full_file_listing).await;
    let file_id = env.meta.file_id;
    let (manifest_refs, tmp_refs) = if in_manifest {
        (HashMap::from([(file_id, index_version)]), HashSet::new())
    } else {
        (HashMap::new(), HashSet::from([(file_id, index_version)]))
    };
    let DeletableFiles { files: deleted, .. } = env
        .worker
        .list_to_be_deleted_files(
            env.meta.region_id,
            &manifest_refs,
            &tmp_refs,
            env.removed_files.clone(),
            env.entries.clone(),
        )
        .await
        .unwrap();
    let expected: HashSet<_> = [0, 1]
        .into_iter()
        .filter(|version| Some(*version) != index_version)
        .map(|version| RemovedFile::Index(file_id, version))
        .collect();
    assert_eq!(deleted.into_iter().collect::<HashSet<_>>(), expected);
}

#[rstest::rstest]
#[tokio::test]
async fn test_gc_reclaims_obsolete_index_after_readers_and_linger_release(
    #[values(false, true)] full_file_listing: bool,
    #[values(false, true)] linger_expired: bool,
    #[values(false, true)] column_only: bool,
) {
    let mut env = IndexGcTestEnv::new(full_file_listing).await;
    if column_only {
        env.meta.available_indexes.clear();
        env.meta.indexes = vec![ColumnIndexMetadata {
            column_id: 0,
            created_indexes: smallvec::smallvec![IndexType::HllIndex],
            ..Default::default()
        }];
    }
    let region_id = env.meta.region_id;
    env.engine
        .set_region_role(region_id, RegionRole::Leader)
        .unwrap();
    let old_reader = FileHandle::new(env.meta.clone(), env.region.file_purger.clone());
    let current_meta = FileMeta {
        index_version: 1,
        ..env.meta.clone()
    };
    let current_reader = old_reader.with_updated_index(current_meta.clone());
    let removed_at = if linger_expired {
        0
    } else {
        chrono::Utc::now().timestamp_millis()
    };
    for meta in [env.meta.clone(), current_meta] {
        env.region
            .manifest_ctx
            .update_manifest(
                RegionLeaderState::Writable,
                RegionMetaActionList::with_action(RegionMetaAction::Edit(RegionEdit {
                    files_to_add: vec![meta.into()],
                    files_to_remove: vec![],
                    timestamp_ms: Some(removed_at),
                    compaction_time_window: None,
                    flushed_entry_id: None,
                    flushed_sequence: None,
                    committed_sequence: None,
                    ..Default::default()
                })),
                false,
            )
            .await
            .unwrap();
    }

    let layer = &env.region.access_layer;
    let parquet = location::sst_file_path(layer.table_dir(), env.meta.file_id(), layer.path_type());
    let old_index =
        location::index_file_path(layer.table_dir(), env.meta.index_id(), layer.path_type());
    let current_index = location::index_file_path(
        layer.table_dir(),
        current_reader.index_id(),
        layer.path_type(),
    );
    let mut old_reader = Some(old_reader);
    for released in [false, true] {
        if released {
            drop(old_reader.take());
        }
        let refs = env
            .engine
            .get_snapshot_of_file_refs([region_id], HashMap::new())
            .await
            .unwrap();
        let worker = create_gc_worker(
            &env.engine,
            BTreeMap::from([(region_id, Some(env.region.clone()))]),
            &refs,
            full_file_listing,
        )
        .await;
        let report = worker.run().await.unwrap();
        let reclaimed = released && linger_expired;
        assert!(report.deleted_files[&region_id].is_empty());
        assert_eq!(
            report.deleted_indexes[&region_id],
            if reclaimed {
                vec![(env.meta.file_id, 0)]
            } else {
                vec![]
            }
        );
        assert!(layer.object_store().exists(&parquet).await.unwrap());
        assert!(layer.object_store().exists(&current_index).await.unwrap());
        assert_eq!(
            layer.object_store().exists(&old_index).await.unwrap(),
            !reclaimed
        );
    }
    drop(current_reader);
}

#[tokio::test]
async fn test_gc_worker_ignores_dropping_marker_file() {
    init_default_ut_logging();

    let mut env = TestEnv::new().await;
    env.log_store = Some(env.create_log_store().await);
    env.object_store_manager = Some(Arc::new(env.create_in_memory_object_store_manager()));

    let engine = env
        .new_mito_engine(MitoConfig {
            gc: GcConfig {
                enable: true,
                lingering_time: None,
                ..Default::default()
            },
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

    let request = CreateRequestBuilder::new().build();
    engine
        .handle_request(region_id, RegionRequest::Create(request))
        .await
        .unwrap();

    let region = engine.get_region(region_id).unwrap();
    let manifest = region.manifest_ctx.manifest().await;
    let marker_path = object_store::util::join_path(
        &region.access_layer.build_region_dir(region_id),
        DROPPING_MARKER_FILE,
    );
    region
        .access_layer
        .object_store()
        .write(&marker_path, Bytes::new())
        .await
        .unwrap();

    let before = GC_SKIPPED_UNPARSABLE_FILES.get();
    let regions = BTreeMap::from([(region_id, Some(region.clone()))]);
    let file_ref_manifest = FileRefsManifest {
        file_refs: Default::default(),
        manifest_version: [(region_id, manifest.manifest_version)].into(),
        cross_region_refs: HashMap::new(),
    };

    let gc_worker = create_gc_worker(&engine, regions, &file_ref_manifest, true).await;
    let report = gc_worker.run().await.unwrap();

    assert!(
        report
            .deleted_files
            .get(&region_id)
            .is_none_or(|files| files.is_empty())
    );
    assert!(report.need_retry_regions.is_empty());
    assert_eq!(GC_SKIPPED_UNPARSABLE_FILES.get(), before);
}

/// `on_region_gc` **fires** on a full-listing pass even when mito itself deleted
/// no files, so an extension can reconcile sidecar-only orphans (failed writes,
/// leftovers from a previous cleanup). Contrast with the fast-mode skip in
/// `test_on_region_gc_skipped_when_no_files_deleted`.
#[tokio::test]
async fn test_on_region_gc_fires_on_full_listing_without_deleted_files() {
    init_default_ut_logging();

    let mut env = TestEnv::new().await;

    let hook = Arc::new(GcCountingHook::default());
    let plugins = Plugins::new();
    plugins.insert(hook.clone() as RegionHookRef);

    let engine = env
        .create_engine_with_plugins(
            MitoConfig {
                gc: GcConfig {
                    enable: true,
                    lingering_time: None,
                    ..Default::default()
                },
                ..Default::default()
            },
            plugins,
        )
        .await;

    let region_id = RegionId::new(1, 3);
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
        .handle_request(region_id, RegionRequest::Create(request.clone()))
        .await
        .unwrap();
    put_rows(
        &engine,
        region_id,
        Rows {
            schema: rows_schema(&request),
            rows: build_rows(0, 3),
        },
    )
    .await;
    flush_region(&engine, region_id, None).await;

    // No truncate: there are no removed files to reclaim this pass.
    let region = engine.get_region(region_id).unwrap();
    let version = region.manifest_ctx.manifest().await.manifest_version;
    let regions = BTreeMap::from([(region_id, Some(region.clone()))]);
    let file_ref_manifest = FileRefsManifest {
        file_refs: Default::default(),
        manifest_version: [(region_id, version)].into(),
        cross_region_refs: HashMap::new(),
    };

    let gc_worker = create_gc_worker(&engine, regions, &file_ref_manifest, true).await;
    gc_worker.run().await.unwrap();

    assert!(
        hook.gc_calls.load(Ordering::Relaxed) >= 1,
        "on_region_gc must fire on a full-listing pass even when no files were deleted"
    );
    assert!(
        !hook.last_is_region_dropped.load(Ordering::Relaxed),
        "a live region's GC pass must report is_region_dropped=false"
    );
}

/// A failing `on_region_gc` must keep the region un-acknowledged: it lands in
/// `need_retry_regions` and is excluded from `processed_regions` / `deleted_files`,
/// so metasrv does not treat it as fully cleaned and the next GC pass replays
/// the callback.
#[tokio::test]
async fn test_on_region_gc_failure_routes_region_to_retry() {
    init_default_ut_logging();

    let mut env = TestEnv::new().await;

    // Fail the first (and only, in this test) extension cleanup.
    let hook = Arc::new(GcCountingHook {
        fail_on_call: 1,
        ..Default::default()
    });
    let plugins = Plugins::new();
    plugins.insert(hook.clone() as RegionHookRef);

    let engine = env
        .create_engine_with_plugins(
            MitoConfig {
                gc: GcConfig {
                    enable: true,
                    lingering_time: None,
                    ..Default::default()
                },
                ..Default::default()
            },
            plugins,
        )
        .await;

    let region_id = RegionId::new(1, 4);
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
        .handle_request(region_id, RegionRequest::Create(request.clone()))
        .await
        .unwrap();
    put_rows(
        &engine,
        region_id,
        Rows {
            schema: rows_schema(&request),
            rows: build_rows(0, 3),
        },
    )
    .await;
    flush_region(&engine, region_id, None).await;
    // Truncate so the flushed SST becomes deletable.
    engine
        .handle_request(
            region_id,
            RegionRequest::Truncate(store_api::region_request::RegionTruncateRequest::All),
        )
        .await
        .unwrap();

    let region = engine.get_region(region_id).unwrap();
    let version = region.manifest_ctx.manifest().await.manifest_version;
    let regions = BTreeMap::from([(region_id, Some(region.clone()))]);
    let file_ref_manifest = FileRefsManifest {
        file_refs: Default::default(),
        manifest_version: [(region_id, version)].into(),
        cross_region_refs: HashMap::new(),
    };

    let gc_worker = create_gc_worker(&engine, regions, &file_ref_manifest, true).await;
    let report = gc_worker.run().await.unwrap();

    assert!(
        hook.gc_calls.load(Ordering::Relaxed) >= 1,
        "on_region_gc should fire when the GC pass deleted files"
    );
    assert!(
        report.need_retry_regions.contains(&region_id),
        "a failed extension cleanup must keep the region in need_retry_regions"
    );
    assert!(
        !report.processed_regions.contains(&region_id),
        "a failed extension cleanup must not acknowledge the region as processed"
    );
    assert!(
        !report.deleted_files.contains_key(&region_id),
        "a failed extension cleanup must not report deleted_files for the region"
    );
}

struct FailingLister;

impl oio::List for FailingLister {
    async fn next(&mut self) -> MockResult<Option<oio::Entry>> {
        Err(MockError::new(ErrorKind::Unexpected, "mock list failure"))
    }
}

/// Blocks the first `next()` call so a test can commit a manifest edit while
/// GC is listing objects.
struct BlockingLister {
    inner: oio::Lister,
    entered: Arc<tokio::sync::Notify>,
    release: Arc<tokio::sync::Notify>,
    blocked: bool,
}

impl oio::List for BlockingLister {
    async fn next(&mut self) -> MockResult<Option<oio::Entry>> {
        if !self.blocked {
            self.blocked = true;
            self.entered.notify_one();
            self.release.notified().await;
        }
        self.inner.next().await
    }
}

#[rstest::rstest]
#[case::pending_tails("pending_tails")]
#[case::newer_manifest("newer_manifest")]
#[case::manifest_list_failure("manifest_list_failure")]
#[case::manifest_mismatch("manifest_mismatch")]
#[tokio::test]
async fn test_full_listing_gc_skips_region(#[case] cause: &str) {
    let fail_manifest_lists = Arc::new(AtomicBool::new(false));
    let fail = fail_manifest_lists.clone();
    let mock_layer = MockLayerBuilder::default()
        .lister_factory(Arc::new(move |path, _, inner| {
            if fail.load(Ordering::Relaxed) && path.contains("/manifest/") {
                Box::new(FailingLister)
            } else {
                inner
            }
        }))
        .build()
        .unwrap();
    let mut env = TestEnv::new().await.with_mock_layer(mock_layer);
    let hook = Arc::new(GcCountingHook::default());
    let plugins = Plugins::new();
    plugins.insert(hook.clone() as RegionHookRef);
    let config = MitoConfig {
        gc: GcConfig {
            enable: true,
            ..Default::default()
        },
        ..Default::default()
    };
    let engine = env.create_engine_with_plugins(config, plugins).await;
    let region_id = RegionId::new(1, 1);
    engine
        .handle_request(
            region_id,
            RegionRequest::Create(CreateRequestBuilder::new().build()),
        )
        .await
        .unwrap();
    let region = engine.get_region(region_id).unwrap();
    let run_gc = async |full_file_listing, mismatch| {
        let mut file_ref_manifest = FileRefsManifest {
            file_refs: Default::default(),
            manifest_version: [(region_id, region.manifest_ctx.manifest_version().await)].into(),
            cross_region_refs: HashMap::new(),
        };
        if mismatch {
            let version = region.manifest_ctx.manifest_version().await;
            file_ref_manifest
                .manifest_version
                .insert(region_id, version + 1);
        }
        let regions = BTreeMap::from([(region_id, Some(region.clone()))]);
        let gc_worker =
            create_gc_worker(&engine, regions, &file_ref_manifest, full_file_listing).await;
        gc_worker.run().await.unwrap()
    };
    let report = run_gc(true, false).await;
    assert!(report.processed_regions.contains(&region_id));
    let fast_report = run_gc(false, false).await;
    assert!(
        fast_report.processed_regions.contains(&region_id),
        "a successful fast GC must still acknowledge the region as processed"
    );
    assert_eq!(1, hook.gc_calls.load(Ordering::Relaxed));

    match cause {
        "pending_tails" => set_pending_tails(&engine, region_id, vec![tail(1, 0, 1)]).await,
        "newer_manifest" => {
            let store = region.manifest_ctx.manifest_manager.read().await.store();
            let version = region.manifest_ctx.manifest_version().await;
            let path = gen_path(
                store.manifest_dir(),
                &delta_file(version + 1),
                CompressionType::Uncompressed,
            );
            let object_store = region.access_layer.object_store();
            object_store.write(&path, b"".as_slice()).await.unwrap();
        }
        "manifest_list_failure" => fail_manifest_lists.store(true, Ordering::Relaxed),
        "manifest_mismatch" => {}
        _ => unreachable!(),
    }
    let error_label = match cause {
        "pending_tails" => "pending_tails",
        "newer_manifest" => "newer_manifest",
        "manifest_list_failure" => "list_failed",
        "manifest_mismatch" => "manifest_mismatch",
        _ => unreachable!(),
    };
    let errors = GC_ERRORS_TOTAL.with_label_values(&[error_label]).get();
    let report = run_gc(true, cause == "manifest_mismatch").await;

    assert_eq!(1, hook.gc_calls.load(Ordering::Relaxed));
    assert!(
        !report.processed_regions.contains(&region_id),
        "an incomplete GC must not acknowledge the region as processed"
    );
    assert!(
        !report.need_retry_regions.contains(&region_id),
        "only a missing manifest version sends a region through repartition retry"
    );
    assert!(
        GC_ERRORS_TOTAL.with_label_values(&[error_label]).get() > errors,
        "the matching error counter must increment"
    );
}

/// A manifest edit committed while GC is listing objects (for example an
/// ordinary `/v1/sst/ingest` admission) must make GC skip the deletion batch
/// and retry later, instead of deleting the just-admitted file as an orphan.
#[tokio::test]
async fn test_gc_defers_deletion_when_manifest_changes_during_listing() {
    let entered = Arc::new(tokio::sync::Notify::new());
    let release = Arc::new(tokio::sync::Notify::new());
    let first_block = Arc::new(AtomicBool::new(true));
    let entered_factory = entered.clone();
    let release_factory = release.clone();
    let first_block_factory = first_block.clone();
    let region_id = RegionId::new(1, 1);
    let region_dir_marker = format!(
        "{}_{:010}",
        region_id.table_id(),
        region_id.region_sequence()
    );
    let mock_layer = MockLayerBuilder::default()
        .lister_factory(Arc::new(move |path, _, inner| {
            let blocks = path.contains(&region_dir_marker)
                && !path.contains("/manifest")
                && first_block_factory.swap(false, Ordering::Relaxed);
            if blocks {
                Box::new(BlockingLister {
                    inner,
                    entered: entered_factory.clone(),
                    release: release_factory.clone(),
                    blocked: false,
                })
            } else {
                inner
            }
        }))
        .build()
        .unwrap();
    let mut env = TestEnv::new().await.with_mock_layer(mock_layer);
    let engine = env
        .create_engine(MitoConfig {
            schedule_compaction_after_edit: false,
            gc: GcConfig {
                enable: true,
                lingering_time: None,
                ..Default::default()
            },
            ..Default::default()
        })
        .await;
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
        ..Default::default()
    };
    let path = location::sst_file_path(
        region.access_layer.table_dir(),
        file.file_id(),
        region.access_layer.path_type(),
    );
    region
        .access_layer
        .object_store()
        .write(&path, Bytes::from_static(b"admitted SST"))
        .await
        .unwrap();
    // Make the file a recently removed candidate so the pass would delete it.
    engine
        .edit_region(
            region_id,
            RegionEdit {
                files_to_add: vec![file.clone().into()],
                ..Default::default()
            },
        )
        .await
        .unwrap();
    engine
        .edit_region(
            region_id,
            RegionEdit {
                files_to_remove: vec![file.clone()],
                ..Default::default()
            },
        )
        .await
        .unwrap();

    let version = region.manifest_ctx.manifest_version().await;
    let file_ref_manifest = FileRefsManifest {
        manifest_version: [(region_id, version)].into(),
        file_refs: Default::default(),
        cross_region_refs: HashMap::new(),
    };
    let regions = BTreeMap::from([(region_id, Some(region.clone()))]);
    let worker = create_gc_worker(&engine, regions, &file_ref_manifest, true).await;

    let tmp_ref_files = HashSet::new();
    let (outcome, ()) = tokio::join!(
        worker.do_region_gc(region_id, Some(region.clone()), &tmp_ref_files),
        async {
            entered.notified().await;
            // Admit the same SST into the manifest while GC is still listing.
            engine
                .edit_region(
                    region_id,
                    RegionEdit {
                        files_to_add: vec![file.into()],
                        ..Default::default()
                    },
                )
                .await
                .unwrap();
            release.notify_one();
        }
    );
    let outcome = outcome.unwrap();
    assert!(outcome.snapshot_changed);
    assert!(outcome.removed_files.is_empty());
    assert!(
        region
            .access_layer
            .object_store()
            .exists(&path)
            .await
            .unwrap(),
        "the admitted SST must not be deleted"
    );
}

#[tokio::test]
async fn test_narthex_artifact_gc_inventory_and_references() {
    let env = IndexGcTestEnv::new(true).await;
    let region_id = env.meta.region_id;
    let layer = &env.region.access_layer;
    let id = FileId::random();
    let region_dir = layer.build_region_dir(region_id);
    let prefix = location::narthex_series_index_dir(&region_dir, id);
    let orphan_id = FileId::random();
    let orphan_dir = location::narthex_series_index_dir(&region_dir, orphan_id);
    let orphan_part = location::narthex_part_path(&orphan_dir, 0, "series");
    let samples_id = FileId::random();
    let samples_dir = location::narthex_samples_dir(&region_dir, samples_id);
    let samples_part = location::narthex_part_path(&samples_dir, 0, "samples");
    let paths = [
        location::narthex_part_path(&prefix, 0, "series"),
        location::narthex_part_path(&prefix, 1, "series"),
        location::narthex_part_path(&prefix, 2, "series"),
    ];
    for path in paths.iter().chain([&orphan_part, &samples_part]) {
        layer
            .object_store()
            .write(path, "narthex".as_bytes())
            .await
            .unwrap();
    }
    let entries = env
        .worker
        .list_from_object_store(region_id, 5)
        .await
        .unwrap();
    let entries: Vec<_> = entries
        .into_iter()
        .filter(|entry| location::parse_narthex_file_id(entry.path()).is_some())
        .collect();
    assert_eq!(entries.len(), paths.len() + 2);
    let removed = RemovedFile::Narthex(id);
    let orphan = RemovedFile::Narthex(orphan_id);
    let threshold = chrono::Utc::now() + chrono::Duration::days(1);
    for (manifest, readers) in [
        (HashMap::from([(id, None)]), HashSet::new()),
        (HashMap::new(), HashSet::from([(id, None)])),
    ] {
        let DeletableFiles { files: delete, .. } = env.worker.filter_deletable_files(
            region_id,
            entries.clone(),
            &manifest,
            &readers,
            &HashSet::new(),
            &HashSet::from([&removed]),
            threshold,
        );
        assert_eq!(
            delete.into_iter().collect::<HashSet<_>>(),
            HashSet::from([orphan.clone(), RemovedFile::Narthex(samples_id)])
        );
    }
    let DeletableFiles {
        files,
        narthex_parts,
        ..
    } = env.worker.filter_deletable_files(
        region_id,
        entries,
        &HashMap::from([(id, None), (samples_id, None)]),
        &HashSet::new(),
        &HashSet::new(),
        &HashSet::new(),
        threshold,
    );
    assert_eq!(files, vec![orphan]);
    env.worker
        .delete_files(region_id, &files, &narthex_parts, false, false)
        .await
        .unwrap();
    assert!(!layer.object_store().exists(&orphan_dir).await.unwrap());
    assert!(layer.object_store().exists(&samples_part).await.unwrap());
    for path in paths {
        assert!(layer.object_store().exists(&path).await.unwrap());
    }
}

#[tokio::test]
async fn test_fast_gc_reclaims_narthex_generations_by_id() {
    let env = IndexGcTestEnv::new(false).await;
    let region_id = env.meta.region_id;
    let layer = &env.region.access_layer;
    let region_dir = layer.build_region_dir(region_id);
    let samples_id = FileId::random();
    let index_id = FileId::random();
    let samples = location::narthex_part_path(
        &location::narthex_samples_dir(&region_dir, samples_id),
        0,
        "samples",
    );
    let index_dir = location::narthex_series_index_dir(&region_dir, index_id);
    let index_part = location::narthex_part_path(&index_dir, 0, "series");
    for path in [&samples, &index_part] {
        layer
            .object_store()
            .write(path, b"partial".as_slice())
            .await
            .unwrap();
    }
    let expired = HashSet::from([
        RemovedFile::Narthex(samples_id),
        RemovedFile::Narthex(index_id),
    ]);
    let removed_files = BTreeMap::from([(Timestamp::new_millisecond(0), expired.clone())]);
    let DeletableFiles {
        files,
        narthex_parts,
        ..
    } = env
        .worker
        .list_to_be_deleted_files(
            region_id,
            &HashMap::new(),
            &HashSet::new(),
            removed_files,
            Vec::new(),
        )
        .await
        .unwrap();
    assert_eq!(files.iter().cloned().collect::<HashSet<_>>(), expired);
    assert!(narthex_parts.is_empty());
    env.worker
        .delete_files(region_id, &files, &narthex_parts, false, false)
        .await
        .unwrap();
    assert!(!layer.object_store().exists(&samples).await.unwrap());
    assert!(!layer.object_store().exists(&index_part).await.unwrap());
}

async fn narthex_gc_candidates(
    region: &MitoRegionRef,
) -> (Vec<RemovedFile>, Vec<String>, RemovedFile) {
    let layer = &region.access_layer;
    let dir = layer.build_region_dir(region.region_id());
    let files: Vec<_> = (0..5)
        .map(|_| RemovedFile::Narthex(FileId::random()))
        .collect();
    let mut paths = vec![];
    for file in &files {
        let path = location::narthex_part_path(
            &location::narthex_series_index_dir(&dir, file.file_id()),
            0,
            "series",
        );
        layer
            .object_store()
            .write(&path, Bytes::from_static(&[0; 256]))
            .await
            .unwrap();
        paths.push(path);
    }

    let protected = RemovedFile::Narthex(FileId::random());
    let mut manager = region.manifest_ctx.manifest_manager.write().await;
    let mut manifest = (*manager.manifest()).clone();
    manifest.removed_files.add_removed_files(files.clone(), 0);
    manifest
        .removed_files
        .add_removed_files(vec![protected.clone()], 0);
    manager.set_manifest(Arc::new(manifest));
    drop(manager);
    (files, paths, protected)
}

async fn narthex_gc_run_candidates(region: &MitoRegionRef) -> (Vec<RemovedFile>, Vec<String>) {
    let (files, paths, protected) = narthex_gc_candidates(region).await;
    let mut manager = region.manifest_ctx.manifest_manager.write().await;
    let mut manifest = (*manager.manifest()).clone();
    manifest.removed_files.clear_deleted_files(vec![protected]);
    manager.set_manifest(Arc::new(manifest));
    (files, paths)
}

#[derive(Debug, Clone, Copy)]
enum BetweenBatches {
    Republish,
    StepDown,
    Stop,
}

#[derive(Debug)]
struct ChangeOnFirstBatch {
    region: MitoRegionRef,
    later: FileId,
    change: BetweenBatches,
}

#[async_trait]
impl RegionHook for ChangeOnFirstBatch {
    async fn on_region_gc(
        &self,
        region_id: RegionId,
        _metadata: Option<&RegionMetadataRef>,
        _layer: &AccessLayerRef,
        _info: &RegionGcInfo<'_>,
    ) -> crate::error::Result<()> {
        use crate::sst::file::{FileFormat, NarthexPartMeta, NarthexSeriesIndexMeta};

        match self.change {
            BetweenBatches::Republish => {
                let file = FileMeta {
                    region_id,
                    file_id: self.later,
                    file_size: 256,
                    format: FileFormat::NarthexSeriesIndex(Box::new(NarthexSeriesIndexMeta {
                        catalog_tail_size: 128,
                        parts: smallvec::smallvec![NarthexPartMeta { file_size: 256 }],
                    })),
                    ..Default::default()
                };
                self.region
                    .manifest_ctx
                    .update_manifest(
                        RegionLeaderState::Writable,
                        RegionMetaActionList::with_action(RegionMetaAction::Edit(RegionEdit {
                            series_indexes_to_add: vec![file.into()],
                            ..Default::default()
                        })),
                        false,
                    )
                    .await?;
            }
            BetweenBatches::StepDown => {
                self.region.set_role(RegionRole::Follower);
            }
            BetweenBatches::Stop => {
                self.region
                    .manifest_ctx
                    .manifest_manager
                    .write()
                    .await
                    .stop()
                    .await
            }
        }
        Ok(())
    }
}

#[rstest::rstest]
#[tokio::test]
async fn test_narthex_gc_rechecks_each_batch(
    #[values(
        BetweenBatches::Republish,
        BetweenBatches::StepDown,
        BetweenBatches::Stop
    )]
    change: BetweenBatches,
) {
    let mut env = IndexGcTestEnv::new(false).await;
    let region = &env.region;
    let (files, paths, _) = narthex_gc_candidates(region).await;
    let version = region.manifest_ctx.manifest_version().await;
    let later = files[2].file_id();
    env.worker.hook = Some(Arc::new(ChangeOnFirstBatch {
        region: region.clone(),
        later,
        change,
    }));
    let result = env
        .worker
        .delete_narthex_batches(region, version, files.clone(), 2)
        .await
        .unwrap();
    assert!(result.snapshot_changed);
    assert!(!result.completed);
    assert!(!result.extension_cleanup_failed);
    assert_eq!(result.removed_files, files[..2]);
    let current = region.manifest_ctx.manifest().await;
    if matches!(change, BetweenBatches::Republish) {
        assert!(current.series_indexes.contains_key(&later));
    }
    for (i, path) in paths.iter().enumerate() {
        assert_eq!(
            region
                .access_layer
                .object_store()
                .exists(path)
                .await
                .unwrap(),
            i >= 2
        );
    }
    assert!(
        current
            .removed_files
            .removed_files
            .iter()
            .all(|entry| files[..2].iter().all(|f| !entry.files.contains(f)))
    );
}

#[tokio::test]
async fn test_narthex_gc_batch_progress_on_late_failure() {
    let mut env = IndexGcTestEnv::new(false).await;
    let region = &env.region;
    let layer = &region.access_layer;
    let (files, paths, protected) = narthex_gc_candidates(region).await;
    let version = region.manifest_ctx.manifest_version().await;
    let hook = Arc::new(GcCountingHook {
        fail_on_call: 2,
        ..Default::default()
    });
    env.worker.hook = Some(hook.clone());

    let result = env
        .worker
        .delete_narthex_batches(region, version, files.clone(), 2)
        .await
        .unwrap();
    assert!(result.extension_cleanup_failed);
    assert!(!result.completed);
    assert_eq!(result.removed_files, files[..2]);
    let current = region.manifest_ctx.manifest_manager.read().await.manifest();
    assert_eq!(
        current.removed_files.removed_files[0].files,
        files[2..].iter().cloned().collect::<HashSet<_>>()
    );
    for (i, path) in paths.iter().enumerate() {
        assert_eq!(layer.object_store().exists(path).await.unwrap(), i == 4);
    }

    // Replaying the already deleted second batch is safe. The tail must also finish.
    let result = env
        .worker
        .delete_narthex_batches(region, version, files[2..].to_vec(), 2)
        .await
        .unwrap();
    assert!(result.completed);
    assert_eq!(result.removed_files, files[2..]);
    assert_eq!(hook.gc_calls.load(Ordering::Relaxed), 4);
    assert!(!layer.object_store().exists(&paths[4]).await.unwrap());
    let current = region.manifest_ctx.manifest_manager.read().await.manifest();
    assert_eq!(current.removed_files.removed_files.len(), 1);
    assert_eq!(
        current.removed_files.removed_files[0].files,
        HashSet::from([protected])
    );
}

struct FastNarthexGcRun {
    region: MitoRegionRef,
    region_id: RegionId,
    layer: AccessLayerRef,
    files: Vec<RemovedFile>,
    paths: Vec<String>,
}

async fn setup_fast_narthex_gc_run(
    env: &mut IndexGcTestEnv,
    hook: RegionHookRef,
) -> FastNarthexGcRun {
    let region = env.region.clone();
    let region_id = region.region_id();
    let layer = region.access_layer.clone();
    let (files, paths) = narthex_gc_run_candidates(&region).await;
    let version = region.manifest_ctx.manifest_version().await;
    env.worker
        .file_ref_manifest
        .manifest_version
        .insert(region_id, version);
    env.worker.narthex_gc_batch_size = 2;
    env.worker.hook = Some(hook);
    FastNarthexGcRun {
        region,
        region_id,
        layer,
        files,
        paths,
    }
}

async fn assert_fast_narthex_gc_run_prefix(
    run: &FastNarthexGcRun,
    report: GcReport,
    survivors: usize,
) -> (HashSet<FileId>, HashSet<RemovedFile>, HashSet<FileId>) {
    let mut merged = GcReport::default();
    merged.merge(report);

    assert!(merged.need_retry_regions.contains(&run.region_id));
    assert!(!merged.processed_regions.contains(&run.region_id));
    assert!(
        merged
            .deleted_indexes
            .get(&run.region_id)
            .is_none_or(|indexes| indexes.is_empty())
    );
    let deleted: HashSet<_> = merged
        .deleted_files
        .get(&run.region_id)
        .expect("the acknowledged batch prefix must be reported")
        .iter()
        .copied()
        .collect();
    let all_ids: HashSet<_> = run.files.iter().map(RemovedFile::file_id).collect();
    assert_eq!(deleted.len(), 2);
    assert!(deleted.is_subset(&all_ids));

    let current = run
        .region
        .manifest_ctx
        .manifest_manager
        .read()
        .await
        .manifest();
    let remaining: HashSet<RemovedFile> = current
        .removed_files
        .removed_files
        .iter()
        .flat_map(|entry| entry.files.iter().cloned())
        .collect();
    let expected_remaining: HashSet<_> = run
        .files
        .iter()
        .filter(|f| !deleted.contains(&f.file_id()))
        .cloned()
        .collect();
    assert_eq!(remaining, expected_remaining);

    let mut existing = HashSet::new();
    for (file, path) in run.files.iter().zip(&run.paths) {
        if run.layer.object_store().exists(path).await.unwrap() {
            existing.insert(file.file_id());
        }
    }
    assert_eq!(existing.len(), survivors);
    assert!(existing.is_disjoint(&deleted));
    (deleted, expected_remaining, existing)
}

/// A late fast-batch failure reports the acknowledged prefix without marking the
/// region processed, and the retry reclaims the rest once.
#[tokio::test]
async fn test_fast_narthex_gc_run_reports_acknowledged_prefix_and_retries() {
    let mut env = IndexGcTestEnv::new(false).await;
    let hook = Arc::new(GcCountingHook {
        fail_on_call: 2,
        ..Default::default()
    });
    let run = setup_fast_narthex_gc_run(&mut env, hook.clone()).await;

    let report = env.worker.run().await.unwrap();
    let (_, expected_remaining, _) = assert_fast_narthex_gc_run_prefix(&run, report, 1).await;

    let version = run.region.manifest_ctx.manifest_version().await;
    let refs = FileRefsManifest {
        manifest_version: [(run.region_id, version)].into(),
        ..Default::default()
    };
    let mut worker = create_gc_worker(
        &env.engine,
        BTreeMap::from([(run.region_id, Some(run.region.clone()))]),
        &refs,
        false,
    )
    .await;
    worker.narthex_gc_batch_size = 2;
    worker.hook = Some(hook);
    let report = worker.run().await.unwrap();
    assert!(report.need_retry_regions.is_empty());
    assert!(report.processed_regions.contains(&run.region_id));
    let deleted: HashSet<_> = report
        .deleted_files
        .get(&run.region_id)
        .expect("the retry must report the remaining records")
        .iter()
        .copied()
        .collect();
    assert_eq!(
        deleted,
        expected_remaining
            .iter()
            .map(RemovedFile::file_id)
            .collect::<HashSet<_>>()
    );
    for path in &run.paths {
        assert!(!run.layer.object_store().exists(path).await.unwrap());
    }
    let current = run
        .region
        .manifest_ctx
        .manifest_manager
        .read()
        .await
        .manifest();
    assert!(current.removed_files.removed_files.is_empty());
}

#[tokio::test]
async fn test_fast_narthex_gc_run_reports_prefix_after_snapshot_change() {
    let mut env = IndexGcTestEnv::new(false).await;
    let hook = Arc::new(ChangeOnFirstBatch {
        region: env.region.clone(),
        later: FileId::random(),
        change: BetweenBatches::Republish,
    });
    let run = setup_fast_narthex_gc_run(&mut env, hook).await;

    let report = env.worker.run().await.unwrap();
    let (deleted, _, existing) = assert_fast_narthex_gc_run_prefix(&run, report, 3).await;
    let gone: HashSet<_> = run
        .files
        .iter()
        .map(RemovedFile::file_id)
        .filter(|id| !existing.contains(id))
        .collect();
    assert_eq!(deleted, gone);
}

/// A full-listing pass reclaims a narthex artifact through the parts its own
/// listing judged: a part appended after that listing survives, keeps the artifact
/// directory, and the next pass, which lists it too, finishes the removal.
#[tokio::test]
async fn test_narthex_artifact_gc_deletes_listed_parts_only() {
    let env = IndexGcTestEnv::new(true).await;
    let region_id = env.meta.region_id;
    let store = env.region.access_layer.object_store();
    let id = FileId::random();
    let dir = location::narthex_series_index_dir(
        &env.region.access_layer.build_region_dir(region_id),
        id,
    );
    let listed = [
        write_and_list_entry(store, &location::narthex_part_path(&dir, 0, "series")).await,
        write_and_list_entry(store, &location::narthex_part_path(&dir, 1, "series")).await,
    ];
    // Appended by a concurrent writer after the pass took its listing snapshot.
    let late = write_and_list_entry(store, &location::narthex_part_path(&dir, 2, "series")).await;
    let removed = RemovedFile::Narthex(id);
    // Expelled long ago, so the artifact is well past its lingering time.
    let removed_files = BTreeMap::from([(
        Timestamp::new_millisecond(0),
        HashSet::from([removed.clone()]),
    )]);

    let DeletableFiles {
        files,
        narthex_parts,
        ..
    } = env
        .worker
        .list_to_be_deleted_files(
            region_id,
            &HashMap::new(),
            &HashSet::new(),
            removed_files.clone(),
            listed.to_vec(),
        )
        .await
        .unwrap();
    assert_eq!(files, vec![removed.clone()]);
    assert_eq!(
        narthex_parts[&id]
            .get(dir.trim_start_matches('/'))
            .map(Vec::len),
        Some(listed.len()),
        "every part this pass judged is reclaimed"
    );
    env.worker
        .delete_files(region_id, &files, &narthex_parts, false, false)
        .await
        .unwrap();
    for entry in &listed {
        assert!(
            !store.exists(entry.path()).await.unwrap(),
            "a judged part is gone: {}",
            entry.path()
        );
    }
    assert!(
        store.exists(late.path()).await.unwrap(),
        "a part this pass never listed survives"
    );
    assert!(
        store.exists(&dir).await.unwrap(),
        "an artifact directory that is still not empty is left for a later pass"
    );

    // The next pass lists the late part as well and can finally reclaim the artifact.
    let DeletableFiles {
        files,
        narthex_parts,
        ..
    } = env
        .worker
        .list_to_be_deleted_files(
            region_id,
            &HashMap::new(),
            &HashSet::new(),
            removed_files,
            vec![late.clone()],
        )
        .await
        .unwrap();
    assert_eq!(files, vec![removed]);
    env.worker
        .delete_files(region_id, &files, &narthex_parts, false, false)
        .await
        .unwrap();
    assert!(!store.exists(late.path()).await.unwrap());
    assert!(
        !store.exists(&dir).await.unwrap(),
        "the artifact directory goes once it is empty"
    );
}

/// A pass that ends `Pending` must not drop write-cache entries of the parts it
/// never judged.
#[tokio::test]
async fn test_narthex_pending_keeps_unjudged_parts_in_write_cache() {
    let mut env = TestEnv::new().await;
    let path = env.data_home().to_str().unwrap().to_string();
    let config = MitoConfig {
        gc: GcConfig {
            enable: true,
            lingering_time: Some(std::time::Duration::from_secs(60 * 60)),
            ..Default::default()
        },
        ..Default::default()
    }
    .enable_write_cache(path, ReadableSize::mb(64), None);
    let engine = env.create_engine(config).await;
    let region_id = RegionId::new(1, 1);
    engine
        .handle_request(
            region_id,
            RegionRequest::Create(CreateRequestBuilder::new().build()),
        )
        .await
        .unwrap();
    let region = engine.get_region(region_id).unwrap();
    let worker = create_gc_worker(
        &engine,
        BTreeMap::from([(region_id, Some(region.clone()))]),
        &FileRefsManifest::default(),
        true,
    )
    .await;
    let store = region.access_layer.object_store();
    let id = FileId::random();
    let dir =
        location::narthex_series_index_dir(&region.access_layer.build_region_dir(region_id), id);
    let judged = write_and_list_entry(store, &location::narthex_part_path(&dir, 0, "series")).await;
    // Appended after the pass took its listing, so this pass never judges it.
    write_and_list_entry(store, &location::narthex_part_path(&dir, 1, "series")).await;
    let removed = RemovedFile::Narthex(id);
    let removed_files = BTreeMap::from([(
        Timestamp::new_millisecond(0),
        HashSet::from([removed.clone()]),
    )]);
    let DeletableFiles {
        files,
        narthex_parts,
        ..
    } = worker
        .list_to_be_deleted_files(
            region_id,
            &HashMap::new(),
            &HashSet::new(),
            removed_files,
            vec![judged],
        )
        .await
        .unwrap();
    assert_eq!(files, vec![removed]);

    let write_cache = engine.cache_manager().write_cache().cloned().unwrap();
    let unjudged_key = IndexKey::new(region_id, id, FileType::Series(1));
    for part in [0, 1] {
        write_cache
            .file_cache()
            .put(
                IndexKey::new(region_id, id, FileType::Series(part)),
                IndexValue { file_size: 1 },
            )
            .await;
    }

    let (pending, _) = worker
        .delete_files(region_id, &files, &narthex_parts, false, false)
        .await
        .unwrap();

    assert!(
        pending,
        "the part this pass never judged keeps the artifact directory"
    );
    // Nothing on the narthex delete path reads or clears the write cache, so the
    // entry of an unjudged part is left for the pass that finishes the cleanup.
    assert!(
        write_cache.file_cache().contains_key(&unjudged_key),
        "a Pending cleanup must not drop the write-cache entry of an unjudged part"
    );
}

/// An object under a subdirectory of a live artifact — `<live_id>/<uuid>/part-x`,
/// where nothing references `<uuid>` — is not an object of the artifact `<uuid>`.
/// Judging it as one would delete it out of the live artifact `<live_id>`, so the
/// canonical-directory check must leave the whole entry alone: it is never queued,
/// and the unreferenced `<uuid>` never becomes a deletable artifact, even when the
/// object is old enough to be deleted.
#[tokio::test]
async fn test_narthex_artifact_gc_keeps_unreferenced_subdirectory_of_live_artifact() {
    let env = IndexGcTestEnv::new(true).await;
    let region_id = env.meta.region_id;
    let layer = &env.region.access_layer;
    let store = layer.object_store();
    let region_dir = layer.build_region_dir(region_id);
    let live_id = FileId::random();
    // A UUID directory nothing references: not an artifact of its own.
    let nested_id = FileId::random();
    let live_dir = location::narthex_samples_dir(&region_dir, live_id);
    let live_objects = [
        location::narthex_part_path(&live_dir, 0, "samples"),
        location::narthex_part_path(&live_dir, 1, "samples"),
    ];
    let nested_part = format!("{live_dir}{nested_id}/part-0");
    for path in live_objects.iter().chain(std::iter::once(&nested_part)) {
        store.write(path, b"narthex".as_slice()).await.unwrap();
    }
    // The owner parser takes the direct parent directory, so without the
    // canonical-directory check this object looks like one of `<nested_id>`.
    assert_eq!(
        crate::sst::location::parse_narthex_file_id(&nested_part),
        Some(nested_id)
    );
    let entries: Vec<_> = env
        .worker
        .list_from_object_store(region_id, 4)
        .await
        .unwrap()
        .into_iter()
        .filter(|entry| entry.path().starts_with(&live_dir))
        .collect();
    assert_eq!(
        entries.len(),
        3,
        "the pass lists the live artifact's objects and the nested one"
    );
    // Old enough to pass the young-object rule, so only the path check can keep it.
    let threshold = chrono::Utc::now() + chrono::Duration::days(1);

    // `<live_id>` is a live artifact, i.e. it is still in the manifest.
    let DeletableFiles {
        files,
        narthex_parts,
        deferred_unknown,
    } = env.worker.filter_deletable_files(
        region_id,
        entries.clone(),
        &HashMap::from([(live_id, None)]),
        &HashSet::new(),
        &HashSet::new(),
        &HashSet::new(),
        threshold,
    );
    assert!(
        narthex_parts.is_empty(),
        "no object of a live artifact is queued as a deletable part: {narthex_parts:?}"
    );
    assert!(
        files.is_empty(),
        "neither the live artifact nor the unreferenced directory is deletable: {files:?}"
    );
    assert!(
        !deferred_unknown,
        "the nested object is withheld by the path check, not by the young-object rule"
    );

    // Nothing is referenced now, so the live artifact's own objects are deletable
    // and the nested object above is the only one the path check withholds.
    let DeletableFiles {
        files,
        narthex_parts,
        ..
    } = env.worker.filter_deletable_files(
        region_id,
        entries,
        &HashMap::new(),
        &HashSet::new(),
        &HashSet::new(),
        &HashSet::new(),
        threshold,
    );
    assert!(
        files.contains(&RemovedFile::Narthex(live_id)),
        "the live artifact's own objects stay deletable: {files:?}"
    );
    assert!(
        !narthex_parts.contains_key(&nested_id),
        "an unreferenced subdirectory of a live artifact is never a deletable artifact"
    );
    let mut judged = narthex_parts[&live_id][live_dir.trim_start_matches('/')].clone();
    judged.sort();
    let mut expected = live_objects.to_vec();
    expected.sort();
    assert_eq!(
        judged, expected,
        "only the artifact's own canonical objects are judged"
    );
    assert!(
        !narthex_parts
            .values()
            .flat_map(HashMap::values)
            .flatten()
            .any(|part| *part == nested_part),
        "the nested object is never queued for deletion"
    );
}

#[tokio::test]
async fn test_narthex_artifact_gc_requires_age_for_every_object() {
    let env = IndexGcTestEnv::new(true).await;
    let layer = &env.region.access_layer;
    let id = FileId::random();
    let prefix = crate::sst::location::narthex_series_index_dir(
        &layer.build_region_dir(env.meta.region_id),
        id,
    );
    let first = location::narthex_part_path(&prefix, 0, "series");
    let second = location::narthex_part_path(&prefix, 1, "series");
    let old = write_and_list_entry(layer.object_store(), &first).await;
    // A missing timestamp must withhold the entire artifact even if another
    // part has a known, sufficiently old timestamp.
    let memory = ObjectStore::new(services::Memory::default()).unwrap();
    let unknown = write_and_list_entry(&memory, &second).await;
    let threshold = chrono::Utc::now() + chrono::Duration::days(1);
    assert!(should_delete_file(
        false, false, false, false, &old, threshold
    ));
    let DeletableFiles { files: delete, .. } = env.worker.filter_deletable_files(
        env.meta.region_id,
        vec![old, unknown],
        &HashMap::new(),
        &HashSet::new(),
        &HashSet::new(),
        &HashSet::new(),
        threshold,
    );
    assert!(delete.is_empty());
}

#[tokio::test]
async fn test_narthex_shared_samples_and_pinned_index_gc_after_owner_drop() {
    use crate::series_index::format::{FormatReader, SamplesFormatReader};
    use crate::test_util::sst_util::sst_region_metadata_with_encoding;
    use common_recordbatch::RecordBatches;
    use store_api::codec::PrimaryKeyEncoding;
    use store_api::region_request::RegionDropRequest;
    use store_api::storage::ScanRequest;

    let mut env = TestEnv::new().await;
    env = env.with_file_ref_manager(Arc::new(
        crate::sst::file_ref::FileReferenceManager::with_gc_enabled(None, true),
    ));
    let engine = env
        .create_engine(MitoConfig {
            gc: GcConfig {
                enable: true,
                lingering_time: None,
                unknown_file_lingering_time: std::time::Duration::ZERO,
                ..Default::default()
            },
            ..Default::default()
        })
        .await;
    let owner = RegionId::new(1024, 1);
    let destination = RegionId::new(1024, 2);
    let mut request = CreateRequestBuilder::new()
        .tag_num(1)
        .field_num(1)
        .insert_option("primary_key_encoding", "sparse")
        .insert_option("sst_format", "narthex")
        .insert_option("append_mode", "true")
        .insert_option("preserve_row_sequence", "true")
        .build();
    let reserved = sst_region_metadata_with_encoding(PrimaryKeyEncoding::Sparse);
    request
        .column_metadatas
        .extend(reserved.column_metadatas.into_iter().take(2));
    request
        .primary_key
        .splice(0..0, reserved.primary_key.into_iter().take(2));
    for region in [owner, destination] {
        engine
            .handle_request(region, RegionRequest::Create(request.clone()))
            .await
            .unwrap();
    }
    for (label, tsid, time) in [("api", 7, 1000), ("worker", 8, 2000)] {
        let key = crate::test_util::sst_util::new_sparse_primary_key(
            &[label],
            &engine.get_region(owner).unwrap().metadata(),
            42,
            tsid,
        );
        engine
            .handle_request(
                owner,
                crate::test_util::sparse_metric_put(key, time, Some(1.0)),
            )
            .await
            .unwrap();
        flush_region(&engine, owner, None).await;
    }
    let region = engine.get_region(owner).unwrap();
    let layer = region.access_layer.clone();
    let sources: Vec<_> = region
        .version()
        .ssts
        .levels()
        .iter()
        .flat_map(|level| level.files.values().cloned())
        .collect();
    assert_eq!(sources.len(), 2);
    engine
        .handle_request(owner, crate::test_util::build_series_index_request())
        .await
        .unwrap();
    let index = region
        .version()
        .ssts
        .series_indexes()
        .values()
        .next()
        .unwrap()
        .meta_ref()
        .clone();
    // ID-only samples and their label owners must be shared together.
    let indexes = region
        .version()
        .ssts
        .series_indexes()
        .values()
        .map(|file| (file.file_id(), file.meta_ref().clone()))
        .collect::<Vec<_>>();
    let sample_metas: Vec<_> = sources.iter().map(|file| file.meta_ref().clone()).collect();
    engine
        .edit_region(
            destination,
            RegionEdit {
                series_indexes_to_add: indexes
                    .iter()
                    .map(|(_, file)| file.clone().into())
                    .collect(),
                files_to_add: sample_metas.iter().cloned().map(Into::into).collect(),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let shared = engine
        .scan_to_stream(destination, ScanRequest::default())
        .await
        .unwrap();
    assert_eq!(
        RecordBatches::try_collect(shared)
            .await
            .unwrap()
            .iter()
            .map(|batch| batch.num_rows())
            .sum::<usize>(),
        2
    );
    let mut sample_reader = Some(
        crate::series_index::samples::reader::SamplesReader::open(
            layer.object_store().clone(),
            sources[0].clone(),
            &layer.build_region_dir(owner),
        )
        .await
        .unwrap(),
    );
    let mut index_reader = Some(
        crate::series_index::columnar::reader::ColumnarReader::open(
            layer.object_store().clone(),
            region.version().ssts.series_indexes()[&index.file_id].clone(),
            &layer.build_region_dir(owner),
        )
        .await
        .unwrap(),
    );
    let inventories: Vec<Vec<String>> = sample_metas
        .iter()
        .chain(std::iter::once(&index))
        .map(|file| {
            file.narthex_objects(&layer.build_region_dir(file.region_id))
                .unwrap()
                .into_iter()
                .map(|(path, _)| path)
                .collect()
        })
        .collect();
    drop(sources);
    drop(region);
    engine
        .handle_request(
            owner,
            RegionRequest::Drop(RegionDropRequest {
                partial_drop: true,
                fast_path: false,
                force: false,
            }),
        )
        .await
        .unwrap();
    assert!(engine.find_region(owner).is_none());

    for paths in &inventories {
        for path in paths {
            assert!(
                layer.object_store().exists(path).await.unwrap(),
                "after drop: {path}"
            );
        }
    }
    for phase in 0..4 {
        match phase {
            1 => engine
                .edit_region(
                    destination,
                    RegionEdit {
                        series_indexes_to_remove: indexes.iter().map(|(id, _)| *id).collect(),
                        files_to_remove: sample_metas.clone(),
                        ..Default::default()
                    },
                )
                .await
                .unwrap(),
            2 => drop(sample_reader.take()),
            3 => drop(index_reader.take()),
            _ => {}
        }
        let refs = engine
            .get_snapshot_of_file_refs(
                [owner],
                HashMap::from([(owner, HashSet::from([destination]))]),
            )
            .await
            .unwrap();
        let worker = LocalGcWorker::try_new(
            layer.clone(),
            Some(engine.cache_manager()),
            BTreeMap::from([(owner, None)]),
            engine.mito_config().gc.clone(),
            refs,
            &engine.gc_limiter(),
            true,
            engine.region_hook(),
        )
        .await
        .unwrap();
        worker.run().await.unwrap();
        let expected = match phase {
            0 => [true, true, true],
            1 => [true, false, true], // Series coverage does not own the unpinned samples.
            2 => [false, false, true],
            _ => [false, false, false],
        };
        for (paths, exists) in inventories.iter().zip(expected) {
            for path in paths {
                assert_eq!(
                    layer.object_store().exists(path).await.unwrap(),
                    exists,
                    "phase {phase}: {path}"
                );
            }
        }
        if phase == 0 {
            let stream = engine
                .scan_to_stream(
                    destination,
                    ScanRequest {
                        memtable_min_sequence: Some(0),
                        memtable_max_sequence: Some(1),
                        exact_sequence_range: true,
                        ..Default::default()
                    },
                )
                .await
                .unwrap();
            let batches = RecordBatches::try_collect(stream).await.unwrap();
            assert_eq!(
                batches.iter().map(|batch| batch.num_rows()).sum::<usize>(),
                2
            );
        }
        if let Some(reader) = &sample_reader {
            assert!(
                reader
                    .read(Default::default())
                    .unwrap()
                    .try_next()
                    .await
                    .unwrap()
                    .is_some()
            );
        }
        if let Some(reader) = &index_reader {
            assert!(
                reader
                    .read(crate::series_index::format::SeriesReadRequest {
                        projection: reader
                            .schema()
                            .fields()
                            .iter()
                            .map(|field| field.name().clone())
                            .collect(),
                        ..Default::default()
                    })
                    .unwrap()
                    .try_next()
                    .await
                    .unwrap()
                    .is_some()
            );
        }
    }
    engine.stop().await.unwrap();
}

/// Helper to write a dummy parquet file to an in-memory object store and
/// retrieve its Entry via listing.
async fn write_and_list_entry(store: &ObjectStore, path: &str) -> Entry {
    store
        .write(path, b"dummy_parquet_content".as_slice())
        .await
        .unwrap();
    // List the parent directory to get the entry.
    let parent = std::path::Path::new(path)
        .parent()
        .filter(|p| !p.as_os_str().is_empty());
    let prefix = match parent {
        Some(p) => format!("{}/", p.to_str().unwrap()),
        None => String::new(), // root
    };
    let lister = store.lister_with(&prefix).await.unwrap();
    let entries: Vec<Entry> = lister.try_collect().await.unwrap();
    let expected_name = std::path::Path::new(path)
        .file_name()
        .unwrap()
        .to_str()
        .unwrap();
    match entries.iter().find(|e| e.name() == expected_name) {
        Some(e) => e.clone(),
        None => {
            panic!(
                "entry '{}' not found when listing prefix '{}'; entries: {:?}",
                expected_name,
                prefix,
                entries.iter().map(|e| e.name()).collect::<Vec<_>>()
            )
        }
    }
}

/// A region hook that records `on_region_gc` calls, for testing the GC hook.
/// `fail_on_call` injects one transient failure on the given 1-based call.
#[derive(Debug, Default)]
struct GcCountingHook {
    gc_calls: AtomicUsize,
    last_is_region_dropped: AtomicBool,
    fail_on_call: usize,
}

#[async_trait]
impl RegionHook for GcCountingHook {
    async fn on_region_gc(
        &self,
        _region_id: RegionId,
        _region_metadata: Option<&RegionMetadataRef>,
        _access_layer: &AccessLayerRef,
        info: &RegionGcInfo<'_>,
    ) -> Result<(), crate::error::Error> {
        let call = self.gc_calls.fetch_add(1, Ordering::Relaxed) + 1;
        self.last_is_region_dropped
            .store(info.is_region_dropped, Ordering::Relaxed);
        if self.fail_on_call == call {
            return UnexpectedSnafu {
                reason: "simulated extension cleanup failure".to_string(),
            }
            .fail();
        }
        Ok(())
    }
}

#[tokio::test]
async fn test_gc_removes_dropped_region_dir_after_last_sst() {
    use store_api::region_request::RegionDropRequest;

    let mut env = TestEnv::new()
        .await
        .with_mock_layer(aged_mock_layer(|_| true))
        .with_file_ref_manager(Arc::new(
            crate::sst::file_ref::FileReferenceManager::with_gc_enabled(None, true),
        ));
    let engine = env
        .create_engine(MitoConfig {
            gc: GcConfig {
                enable: true,
                lingering_time: None,
                ..Default::default()
            },
            ..Default::default()
        })
        .await;
    let region_id = RegionId::new(1024, 1);
    let request = CreateRequestBuilder::new().build();
    engine
        .handle_request(region_id, RegionRequest::Create(request.clone()))
        .await
        .unwrap();
    put_rows(
        &engine,
        region_id,
        Rows {
            schema: rows_schema(&request),
            rows: build_rows(0, 3),
        },
    )
    .await;
    flush_region(&engine, region_id, None).await;
    let region = engine.get_region(region_id).unwrap();
    let layer = region.access_layer.clone();
    let sst = region.version().ssts.levels()[0]
        .files
        .values()
        .next()
        .unwrap()
        .meta_ref()
        .file_id;
    drop(region);
    engine
        .handle_request(
            region_id,
            RegionRequest::Drop(RegionDropRequest {
                partial_drop: true,
                fast_path: false,
                force: false,
            }),
        )
        .await
        .unwrap();

    let store = layer.object_store();
    let region_dir = layer.build_region_dir(region_id);
    let manifest_dir = crate::manifest::storage::manifest_dir(&region_dir);
    let marker = object_store::util::join_path(&region_dir, DROPPING_MARKER_FILE);
    assert!(store.exists(&manifest_dir).await.unwrap());
    assert!(store.exists(&marker).await.unwrap());

    // A target region still references the SST.
    let referenced = FileRefsManifest {
        file_refs: [(
            region_id,
            HashSet::from([FileRef::new(region_id, sst, None)]),
        )]
        .into(),
        ..Default::default()
    };
    for (refs, dir_kept) in [(referenced, true), (FileRefsManifest::default(), false)] {
        let worker = LocalGcWorker::try_new(
            layer.clone(),
            Some(engine.cache_manager()),
            BTreeMap::from([(region_id, None)]),
            engine.mito_config().gc.clone(),
            refs,
            &engine.gc_limiter(),
            true,
            engine.region_hook(),
        )
        .await
        .unwrap();
        let report = worker.run().await.unwrap();
        assert!(report.need_retry_regions.is_empty());
        assert_eq!(store.exists(&manifest_dir).await.unwrap(), dir_kept);
        assert_eq!(store.exists(&marker).await.unwrap(), dir_kept);
    }
}

type AgePredicate = Arc<dyn Fn(&str) -> bool + Send + Sync>;

/// Reports matching objects' last-modified time as past the unknown-file TTL.
struct AgingLister {
    inner: oio::Lister,
    is_old: AgePredicate,
    old: ObjectTimestamp,
}

impl oio::List for AgingLister {
    async fn next(&mut self) -> MockResult<Option<oio::Entry>> {
        let Some(entry) = self.inner.next().await? else {
            return Ok(None);
        };
        if !entry.metadata().is_file() || !(self.is_old)(entry.path()) {
            return Ok(Some(entry));
        }
        let (path, metadata) = entry.into_parts();
        let mut builder = metadata.into_builder();
        builder.last_modified(self.old);
        Ok(Some(oio::Entry::new(&path, builder.build())))
    }
}

fn aged_timestamp() -> ObjectTimestamp {
    ObjectTimestamp::from_millisecond(
        (chrono::Utc::now() - chrono::Duration::hours(25)).timestamp_millis(),
    )
    .unwrap()
}

fn aged_mock_layer(is_old: impl Fn(&str) -> bool + Send + Sync + 'static) -> MockLayer {
    let is_old: AgePredicate = Arc::new(is_old);
    let old = aged_timestamp();
    MockLayerBuilder::default()
        .lister_factory(Arc::new(move |_, _, inner| -> oio::Lister {
            Box::new(AgingLister {
                inner,
                is_old: is_old.clone(),
                old,
            })
        }))
        .build()
        .unwrap()
}

#[tokio::test]
async fn test_gc_dropped_region_keeps_young_unknown_sst_and_index_until_default_ttl_expires() {
    let expire = Arc::new(AtomicBool::new(false));
    let expire_factory = expire.clone();
    let old_parquet_id = FileId::random();
    let old_parquet_name = location::sst_file_name(old_parquet_id);
    let mock_layer = aged_mock_layer(move |path| {
        path.ends_with(&old_parquet_name) || expire_factory.load(Ordering::Relaxed)
    });
    let mut env = TestEnv::new().await.with_mock_layer(mock_layer);
    let engine = env
        .create_engine(MitoConfig {
            gc: GcConfig {
                enable: true,
                lingering_time: None,
                ..Default::default()
            },
            ..Default::default()
        })
        .await;
    let region_id = RegionId::new(1024, 1);
    engine
        .handle_request(
            region_id,
            RegionRequest::Create(CreateRequestBuilder::new().build()),
        )
        .await
        .unwrap();
    let layer = engine.get_region(region_id).unwrap().access_layer.clone();
    let store = layer.object_store();
    let region_dir = layer.build_region_dir(region_id);
    let young_sst = FileId::random();
    let young_sst_path = location::sst_file_path(
        layer.table_dir(),
        RegionFileId::new(region_id, young_sst),
        layer.path_type(),
    );
    let orphan_index = FileId::random();
    let orphan_index_path = location::index_file_path(
        layer.table_dir(),
        RegionIndexId::new(RegionFileId::new(region_id, orphan_index), 0),
        layer.path_type(),
    );
    let old_parquet_path = location::sst_file_path(
        layer.table_dir(),
        RegionFileId::new(region_id, old_parquet_id),
        layer.path_type(),
    );
    let young_index_path = location::index_file_path(
        layer.table_dir(),
        RegionIndexId::new(RegionFileId::new(region_id, old_parquet_id), 0),
        layer.path_type(),
    );
    for path in [
        &young_sst_path,
        &orphan_index_path,
        &old_parquet_path,
        &young_index_path,
    ] {
        store
            .write(path, Bytes::from_static(b"object"))
            .await
            .unwrap();
    }

    let worker = LocalGcWorker::try_new(
        layer.clone(),
        Some(engine.cache_manager()),
        BTreeMap::from([(region_id, None)]),
        engine.mito_config().gc.clone(),
        FileRefsManifest::default(),
        &engine.gc_limiter(),
        true,
        engine.region_hook(),
    )
    .await
    .unwrap();
    let report = worker.run().await.unwrap();
    assert!(report.need_retry_regions.contains(&region_id));
    assert!(!report.processed_regions.contains(&region_id));
    assert!(report.deleted_files.is_empty());
    assert!(report.deleted_indexes.is_empty());
    assert!(!store.exists(&old_parquet_path).await.unwrap());
    assert!(store.exists(&young_sst_path).await.unwrap());
    assert!(store.exists(&orphan_index_path).await.unwrap());
    assert!(store.exists(&young_index_path).await.unwrap());
    assert!(store.exists(&region_dir).await.unwrap());

    expire.store(true, Ordering::Relaxed);
    let worker = LocalGcWorker::try_new(
        layer.clone(),
        Some(engine.cache_manager()),
        BTreeMap::from([(region_id, None)]),
        engine.mito_config().gc.clone(),
        FileRefsManifest::default(),
        &engine.gc_limiter(),
        true,
        engine.region_hook(),
    )
    .await
    .unwrap();
    let report = worker.run().await.unwrap();
    assert!(!report.need_retry_regions.contains(&region_id));
    assert!(report.processed_regions.contains(&region_id));
    assert_eq!(report.deleted_files[&region_id], vec![young_sst]);
    assert_eq!(
        report.deleted_indexes[&region_id]
            .iter()
            .copied()
            .collect::<HashSet<_>>(),
        HashSet::from([(orphan_index, 0), (old_parquet_id, 0)])
    );
    assert!(!store.exists(&young_sst_path).await.unwrap());
    assert!(!store.exists(&orphan_index_path).await.unwrap());
    assert!(!store.exists(&young_index_path).await.unwrap());
    assert!(!store.exists(&region_dir).await.unwrap());
}

/// Hides one object from the listings it wraps.
struct HidingLister {
    inner: oio::Lister,
    hidden: String,
}

impl oio::List for HidingLister {
    async fn next(&mut self) -> MockResult<Option<oio::Entry>> {
        loop {
            match self.inner.next().await? {
                Some(entry) if entry.path().ends_with(&self.hidden) => continue,
                entry => return Ok(entry),
            }
        }
    }
}

#[rstest::rstest]
#[tokio::test]
async fn test_gc_retries_dropped_region_with_sst_written_after_listing(
    #[values(false, true)] canonical_puffin: bool,
) {
    let file_id = FileId::random();
    let name = if canonical_puffin {
        location::index_file_name(file_id, 0)
    } else {
        location::sst_file_name(file_id)
    };
    let hide = Arc::new(AtomicBool::new(true));
    let (hidden, hide_factory) = (name.clone(), hide.clone());
    let old = aged_timestamp();
    let is_old: AgePredicate = Arc::new(|_| true);
    // The full listing lists the region root non-recursively; removing the directory lists recursively.
    let mock_layer = MockLayerBuilder::default()
        .lister_factory(Arc::new(move |_, args, inner| -> oio::Lister {
            let inner: oio::Lister = if hide_factory.load(Ordering::Relaxed) && !args.recursive() {
                Box::new(HidingLister {
                    inner,
                    hidden: hidden.clone(),
                })
            } else {
                inner
            };
            Box::new(AgingLister {
                inner,
                is_old: is_old.clone(),
                old,
            })
        }))
        .build()
        .unwrap();
    let mut env = TestEnv::new().await.with_mock_layer(mock_layer);
    let engine = env
        .create_engine(MitoConfig {
            gc: GcConfig {
                enable: true,
                lingering_time: None,
                ..Default::default()
            },
            ..Default::default()
        })
        .await;
    let region_id = RegionId::new(1024, 1);
    engine
        .handle_request(
            region_id,
            RegionRequest::Create(CreateRequestBuilder::new().build()),
        )
        .await
        .unwrap();
    let layer = engine.get_region(region_id).unwrap().access_layer.clone();
    let store = layer.object_store();
    let region_dir = layer.build_region_dir(region_id);
    let path = if canonical_puffin {
        location::index_file_path(
            layer.table_dir(),
            RegionIndexId::new(RegionFileId::new(region_id, file_id), 0),
            layer.path_type(),
        )
    } else {
        location::sst_file_path(
            layer.table_dir(),
            RegionFileId::new(region_id, file_id),
            layer.path_type(),
        )
    };
    store
        .write(&path, Bytes::from_static(b"object"))
        .await
        .unwrap();

    for (hidden_from_listing, retry) in [(true, true), (false, false)] {
        hide.store(hidden_from_listing, Ordering::Relaxed);
        let worker = LocalGcWorker::try_new(
            layer.clone(),
            Some(engine.cache_manager()),
            BTreeMap::from([(region_id, None)]),
            engine.mito_config().gc.clone(),
            FileRefsManifest::default(),
            &engine.gc_limiter(),
            true,
            engine.region_hook(),
        )
        .await
        .unwrap();
        let report = worker.run().await.unwrap();
        assert_eq!(report.need_retry_regions.contains(&region_id), retry);
        assert_eq!(report.processed_regions.contains(&region_id), !retry);
        assert_eq!(store.exists(&path).await.unwrap(), retry);
        assert_eq!(store.exists(&region_dir).await.unwrap(), retry);
    }
}

#[tokio::test]
async fn test_gc_does_not_retry_dropped_region_with_non_canonical_sst_name() {
    let mut env = TestEnv::new()
        .await
        .with_mock_layer(aged_mock_layer(|_| true));
    let engine = env
        .create_engine(MitoConfig {
            gc: GcConfig {
                enable: true,
                lingering_time: None,
                ..Default::default()
            },
            ..Default::default()
        })
        .await;
    let region_id = RegionId::new(1024, 1);
    engine
        .handle_request(
            region_id,
            RegionRequest::Create(CreateRequestBuilder::new().build()),
        )
        .await
        .unwrap();
    let layer = engine.get_region(region_id).unwrap().access_layer.clone();
    let store = layer.object_store();
    let region_dir = layer.build_region_dir(region_id);
    // `FileId` parses the simple UUID form, but GC deletes the hyphenated name.
    let sst = format!("{}.parquet", FileId::random().to_string().replace('-', ""));
    store
        .write(
            &object_store::util::join_path(&region_dir, &sst),
            Bytes::from_static(b"sst"),
        )
        .await
        .unwrap();

    let worker = LocalGcWorker::try_new(
        layer.clone(),
        Some(engine.cache_manager()),
        BTreeMap::from([(region_id, None)]),
        engine.mito_config().gc.clone(),
        FileRefsManifest::default(),
        &engine.gc_limiter(),
        true,
        engine.region_hook(),
    )
    .await
    .unwrap();
    let report = worker.run().await.unwrap();
    assert!(!report.need_retry_regions.contains(&region_id));
    assert!(store.exists(&region_dir).await.unwrap());
}

#[tokio::test]
async fn test_gc_requires_canonical_flat_sst_path_for_deletion() {
    let old_id = FileId::random();
    let young_parquet_id = FileId::random();
    let young_puffin_id = FileId::random();
    let wrong_parent_parquet_id = FileId::random();
    let wrong_parent_puffin_id = FileId::random();
    let young_alias_id = FileId::random();

    let old_aliases = [
        format!("{}.parquet", young_parquet_id.to_string().replace('-', "")),
        format!("index/{young_puffin_id}.0.puffin"),
        format!("index/{}", location::sst_file_name(wrong_parent_parquet_id)),
        location::index_file_name(wrong_parent_puffin_id, 0),
    ];
    let young_canonicals = [
        location::sst_file_name(young_parquet_id),
        format!("index/{}", location::index_file_name(young_puffin_id, 0)),
        location::sst_file_name(wrong_parent_parquet_id),
        format!(
            "index/{}",
            location::index_file_name(wrong_parent_puffin_id, 0)
        ),
    ];
    let old_canonicals = [
        location::sst_file_name(old_id),
        format!("index/{}", location::index_file_name(old_id, 0)),
    ];
    let old_entries: Vec<(bool, String)> = old_aliases
        .iter()
        .chain(&old_canonicals)
        .map(|relative| match relative.rsplit_once('/') {
            Some(("index", name)) => (true, name.to_string()),
            Some((_, name)) => (false, name.to_string()),
            None => (false, relative.clone()),
        })
        .collect();
    let mock_layer = aged_mock_layer(move |path| {
        let mut parts = path.rsplit('/');
        let Some(name) = parts.next() else {
            return false;
        };
        let in_index = parts.next() == Some("index");
        old_entries
            .iter()
            .any(|(is_index, old_name)| *is_index == in_index && old_name == name)
    });
    let mut env = TestEnv::new().await.with_mock_layer(mock_layer);
    let engine = env
        .create_engine(MitoConfig {
            gc: GcConfig {
                enable: true,
                lingering_time: None,
                ..Default::default()
            },
            ..Default::default()
        })
        .await;
    let region_id = RegionId::new(1024, 1);
    engine
        .handle_request(
            region_id,
            RegionRequest::Create(CreateRequestBuilder::new().build()),
        )
        .await
        .unwrap();
    let region = engine.get_region(region_id).unwrap();
    let layer = region.access_layer.clone();
    let store = layer.object_store();
    let region_dir = layer.build_region_dir(region_id);

    async fn write_entries(
        store: &ObjectStore,
        region_dir: &str,
        relatives: &[String],
    ) -> Vec<Entry> {
        let mut entries = Vec::with_capacity(relatives.len());
        for relative in relatives {
            let path = object_store::util::join_path(region_dir, relative);
            entries.push(write_and_list_entry(store, &path).await);
        }
        entries
    }

    let old_alias_entries = write_entries(store, &region_dir, &old_aliases).await;
    let old_canonical_entries = write_entries(store, &region_dir, &old_canonicals).await;
    let young_canonical_entries = write_entries(store, &region_dir, &young_canonicals).await;
    let young_alias_rel = format!("index/{young_alias_id}.0.puffin");
    let young_alias_entries = write_entries(store, &region_dir, &[young_alias_rel]).await;

    let unknown_file_ttl = GcConfig::default().unknown_file_lingering_time;
    let unknown_cutoff_ms = (chrono::Utc::now()
        - chrono::Duration::from_std(unknown_file_ttl).unwrap())
    .timestamp_millis();
    let assert_age = |entries: &[Entry], old: bool| {
        for entry in entries {
            let last_modified_ms = entry
                .metadata()
                .last_modified()
                .expect("entry must carry last_modified metadata")
                .into_inner()
                .as_millisecond();
            if old {
                assert!(
                    last_modified_ms < unknown_cutoff_ms,
                    "{} should be older than the default unknown-file TTL",
                    entry.path()
                );
            } else {
                assert!(
                    last_modified_ms > unknown_cutoff_ms,
                    "{} should be younger than the default unknown-file TTL",
                    entry.path()
                );
            }
        }
    };
    assert_age(&old_alias_entries, true);
    assert_age(&old_canonical_entries, true);
    assert_age(&young_canonical_entries, false);
    assert_age(&young_alias_entries, false);

    let worker = create_gc_worker(
        &engine,
        BTreeMap::from([(region_id, Some(region))]),
        &FileRefsManifest::default(),
        true,
    )
    .await;
    let expected_old = HashSet::from([
        RemovedFile::File(old_id, None),
        RemovedFile::Index(old_id, 0),
    ]);
    let entries = old_alias_entries
        .iter()
        .chain(&young_canonical_entries)
        .chain(&old_canonical_entries)
        .cloned()
        .collect();
    let DeletableFiles {
        files,
        narthex_parts,
        deferred_unknown,
    } = worker
        .list_to_be_deleted_files(
            region_id,
            &HashMap::new(),
            &HashSet::new(),
            BTreeMap::new(),
            entries,
        )
        .await
        .unwrap();
    assert!(narthex_parts.is_empty());
    assert_eq!(files.into_iter().collect::<HashSet<_>>(), expected_old);
    assert!(deferred_unknown);

    let entries = old_alias_entries
        .into_iter()
        .chain(young_alias_entries)
        .collect();
    let DeletableFiles {
        files,
        deferred_unknown,
        ..
    } = worker
        .list_to_be_deleted_files(
            region_id,
            &HashMap::new(),
            &HashSet::new(),
            BTreeMap::new(),
            entries,
        )
        .await
        .unwrap();
    assert!(files.is_empty());
    assert!(!deferred_unknown);
}

#[tokio::test]
async fn test_partial_drop_after_gc_removes_dropped_region_dir() {
    use store_api::region_request::RegionDropRequest;

    use crate::engine::listener::DropListener;

    let mut env = TestEnv::new()
        .await
        .with_mock_layer(aged_mock_layer(|_| true))
        .with_file_ref_manager(Arc::new(
            crate::sst::file_ref::FileReferenceManager::with_gc_enabled(None, true),
        ));
    let listener = Arc::new(DropListener::new(std::time::Duration::from_millis(100)));
    let engine = env
        .create_engine_with(
            MitoConfig {
                gc: GcConfig {
                    enable: true,
                    lingering_time: None,
                    ..Default::default()
                },
                ..Default::default()
            },
            None,
            Some(listener.clone()),
            None,
        )
        .await;
    let region_id = RegionId::new(1024, 1);
    let request = CreateRequestBuilder::new().build();
    engine
        .handle_request(region_id, RegionRequest::Create(request.clone()))
        .await
        .unwrap();
    put_rows(
        &engine,
        region_id,
        Rows {
            schema: rows_schema(&request),
            rows: build_rows(0, 3),
        },
    )
    .await;
    flush_region(&engine, region_id, None).await;
    let layer = engine.get_region(region_id).unwrap().access_layer.clone();
    let store = layer.object_store();
    let region_dir = layer.build_region_dir(region_id);

    // GC on another datanode reclaims the retired region before its former leader drops it.
    let worker = LocalGcWorker::try_new(
        layer.clone(),
        Some(engine.cache_manager()),
        BTreeMap::from([(region_id, None)]),
        engine.mito_config().gc.clone(),
        FileRefsManifest::default(),
        &engine.gc_limiter(),
        true,
        engine.region_hook(),
    )
    .await
    .unwrap();
    let report = worker.run().await.unwrap();
    assert!(report.need_retry_regions.is_empty());
    assert!(!store.exists(&region_dir).await.unwrap());

    engine
        .handle_request(
            region_id,
            RegionRequest::Drop(RegionDropRequest {
                partial_drop: true,
                fast_path: false,
                force: false,
            }),
        )
        .await
        .unwrap();
    listener.wait().await;
    let marker = object_store::util::join_path(&region_dir, DROPPING_MARKER_FILE);
    assert!(!store.exists(&marker).await.unwrap());
}

#[tokio::test]
async fn test_gc_keeps_tombstone_of_retired_region_until_closed() {
    use store_api::region_request::RegionCloseRequest;

    let mut env = TestEnv::new().await;
    let engine = env
        .create_engine(MitoConfig {
            gc: GcConfig {
                enable: true,
                lingering_time: None,
                ..Default::default()
            },
            ..Default::default()
        })
        .await;
    let region_id = RegionId::new(1024, 1);
    engine
        .handle_request(
            region_id,
            RegionRequest::Create(CreateRequestBuilder::new().build()),
        )
        .await
        .unwrap();
    let region = engine.get_region(region_id).unwrap();
    let layer = region.access_layer.clone();
    let manifest_dir = crate::manifest::storage::manifest_dir(&layer.build_region_dir(region_id));

    // Its drop failed, so the region is still open while metasrv treats it as dropped and
    // collects no manifest version for it.
    for open in [true, false] {
        if !open {
            engine
                .handle_request(
                    region_id,
                    RegionRequest::Close(RegionCloseRequest::default()),
                )
                .await
                .unwrap();
        }
        let worker = LocalGcWorker::try_new(
            layer.clone(),
            Some(engine.cache_manager()),
            BTreeMap::from([(region_id, open.then(|| region.clone()))]),
            engine.mito_config().gc.clone(),
            FileRefsManifest::default(),
            &engine.gc_limiter(),
            true,
            engine.region_hook(),
        )
        .await
        .unwrap();
        let report = worker.run().await.unwrap();
        assert_eq!(report.need_retry_regions.contains(&region_id), open);
        assert_eq!(
            layer.object_store().exists(&manifest_dir).await.unwrap(),
            open
        );
    }
}
