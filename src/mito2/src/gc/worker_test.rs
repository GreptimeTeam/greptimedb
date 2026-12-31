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
    Buffer, Error as MockError, ErrorKind, Metadata, MockDeleterFactory, MockLayer,
    MockLayerBuilder, MockWriterFactory, OpDelete, Result as MockResult,
    Timestamp as ObjectTimestamp, oio,
};
use object_store::{Entry, ObjectStore, services};
use store_api::metadata::RegionMetadataRef;
use store_api::region_engine::{RegionEngine as _, RegionRole};
use store_api::region_request::{RegionCloseRequest, RegionRequest};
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
use crate::region::{LeaderState, MitoRegionRef, RegionState};
use crate::sst::file::{
    ColumnIndexMetadata, FileHandle, FileMeta, IndexType, NarthexFileKind, RegionFileId,
    RegionIndexId, UncommittedSsts,
};
use crate::sst::location;
use crate::sst::parquet::writer::SstWriteGuard as _;
use crate::test_util::sst_util::new_sparse_primary_key;
use crate::test_util::{
    CreateRequestBuilder, DeltaFaults, Gate, TestEnv, build_rows, flush_region, put_rows,
    rows_schema, sparse_metric_create_request, sparse_metric_put, tail,
};
use crate::worker::DROPPING_MARKER_FILE;

fn gc_config() -> GcConfig {
    GcConfig {
        enable: true,
        lingering_time: None,
        ..Default::default()
    }
}

fn gc_test_config() -> MitoConfig {
    MitoConfig {
        schedule_compaction_after_edit: false,
        gc: gc_config(),
        ..Default::default()
    }
}

fn file_refs_manifest(region_id: RegionId, version: u64) -> FileRefsManifest {
    FileRefsManifest {
        manifest_version: [(region_id, version)].into(),
        ..Default::default()
    }
}

async fn create_test_region(engine: &MitoEngine, region_id: RegionId) -> MitoRegionRef {
    engine
        .handle_request(
            region_id,
            RegionRequest::Create(CreateRequestBuilder::new().build()),
        )
        .await
        .unwrap();
    engine.get_region(region_id).unwrap()
}

/// Writes an SST, then adds and removes it from the manifest so the next GC pass
/// sees it as a removed-file candidate.
async fn write_and_remove_sst(
    engine: &MitoEngine,
    region: &MitoRegionRef,
    data: &'static [u8],
) -> (FileMeta, String) {
    let region_id = region.region_id();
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
        .write(&path, Bytes::from_static(data))
        .await
        .unwrap();
    for edit in [
        RegionEdit {
            files_to_add: vec![file.clone().into()],
            ..Default::default()
        },
        RegionEdit {
            files_to_remove: vec![file.clone()],
            ..Default::default()
        },
    ] {
        engine.edit_region(region_id, edit).await.unwrap();
    }
    (file, path)
}

/// Blocks the first non-manifest listing under the region directory so a test
/// can change the manifest while GC is listing objects.
fn blocking_region_lister_layer(
    region_id: RegionId,
    entered: Arc<tokio::sync::Notify>,
    release: Arc<tokio::sync::Notify>,
) -> MockLayer {
    let region_dir_marker = format!(
        "{}_{:010}",
        region_id.table_id(),
        region_id.region_sequence()
    );
    let first_block = Arc::new(AtomicBool::new(true));
    MockLayerBuilder::default()
        .lister_factory(Arc::new(move |path, _, inner| {
            let blocks = path.contains(&region_dir_marker)
                && !path.contains("/manifest")
                && first_block.swap(false, Ordering::Relaxed);
            if blocks {
                Box::new(BlockingLister {
                    inner,
                    entered: entered.clone(),
                    release: release.clone(),
                    blocked: false,
                })
            } else {
                inner
            }
        }))
        .build()
        .unwrap()
}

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
            .region_ctx
            .update_committed(
                LeaderState::NORMAL,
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
    let manifest = region.region_ctx.manifest().await;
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
    let file_ref_manifest = file_refs_manifest(region_id, manifest.manifest_version);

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
    let version = region.region_ctx.manifest().await.manifest_version;
    let regions = BTreeMap::from([(region_id, Some(region.clone()))]);
    let file_ref_manifest = file_refs_manifest(region_id, version);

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
    let version = region.region_ctx.manifest().await.manifest_version;
    let regions = BTreeMap::from([(region_id, Some(region.clone()))]);
    let file_ref_manifest = file_refs_manifest(region_id, version);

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
        let mut file_ref_manifest =
            file_refs_manifest(region_id, region.region_ctx.manifest_version().await);
        if mismatch {
            let version = region.region_ctx.manifest_version().await;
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
            let store = region
                .region_ctx
                .manifest_lock_for_test()
                .read()
                .await
                .store();
            let version = region.region_ctx.manifest_version().await;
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

/// Fast GC uses installed-manifest removals rather than object-store listings,
/// so a lost response to an unrelated manifest update does not defer its work.
#[tokio::test]
async fn test_fast_gc_ignores_uncertain_manifest_response() {
    let faults = DeltaFaults::default();
    let mut env = TestEnv::new().await.with_mock_layer(faults.layer());
    let engine = env.create_engine(gc_test_config()).await;
    let region_id = RegionId::new(1, 1);
    let region = create_test_region(&engine, region_id).await;
    let (file, path) = write_and_remove_sst(&engine, &region, b"admitted SST").await;
    faults.lose_next_response();
    region
        .region_ctx
        .update_committed(LeaderState::NORMAL, crate::test_util::nop_action())
        .await
        .unwrap_err();
    assert!(
        region
            .region_ctx
            .manifest_lock_for_test()
            .read()
            .await
            .committed_manifest_if_certain()
            .is_none()
    );

    let version = region.region_ctx.manifest_version().await;
    let file_ref_manifest = file_refs_manifest(region_id, version);
    for pass in 0..2 {
        let worker = create_gc_worker(
            &engine,
            BTreeMap::from([(region_id, Some(region.clone()))]),
            &file_ref_manifest,
            false,
        )
        .await;
        let report = worker.run().await.unwrap();
        assert!(report.processed_regions.contains(&region_id));
        assert!(
            !report.need_retry_regions.contains(&region_id),
            "fast GC must not keep retrying after an uncertain response"
        );
        if pass == 0 {
            assert_eq!(
                report.deleted_files.get(&region_id),
                Some(&vec![file.file_id])
            );
        } else {
            assert!(
                report
                    .deleted_files
                    .get(&region_id)
                    .is_none_or(|files| !files.contains(&file.file_id)),
                "the acknowledged removal is not retried on the next pass: {:?}",
                report.deleted_files
            );
        }
        assert!(
            region
                .access_layer
                .object_store()
                .read(&path)
                .await
                .is_err()
        );
    }

    // A later committed manifest update still leaves the uncertainty flag set,
    // and fast GC must keep draining acknowledged removals instead of retrying.
    region
        .region_ctx
        .update_committed(LeaderState::NORMAL, crate::test_util::nop_action())
        .await
        .unwrap();
    assert!(
        region
            .region_ctx
            .manifest_lock_for_test()
            .read()
            .await
            .committed_manifest_if_certain()
            .is_none(),
        "may_have_unapplied_manifest_update survives later committed writes"
    );
    let (file2, path2) = write_and_remove_sst(&engine, &region, b"second admitted SST").await;
    let version = region.region_ctx.manifest_version().await;
    let file_ref_manifest = file_refs_manifest(region_id, version);
    for pass in 0..2 {
        let worker = create_gc_worker(
            &engine,
            BTreeMap::from([(region_id, Some(region.clone()))]),
            &file_ref_manifest,
            false,
        )
        .await;
        let report = worker.run().await.unwrap();
        assert!(report.processed_regions.contains(&region_id));
        assert!(!report.need_retry_regions.contains(&region_id));
        if pass == 0 {
            assert_eq!(
                report.deleted_files.get(&region_id),
                Some(&vec![file2.file_id])
            );
        } else {
            assert!(
                report
                    .deleted_files
                    .get(&region_id)
                    .is_none_or(|files| !files.contains(&file2.file_id)),
                "the acknowledged removal is not retried on the next pass: {:?}",
                report.deleted_files
            );
        }
    }
    assert!(
        region
            .access_layer
            .object_store()
            .read(&path2)
            .await
            .is_err()
    );
    engine.stop().await.unwrap();
}

/// Removing a region stops its manifest manager before removing it from the
/// worker map without changing `region.state()`. Fast GC holding an `Arc` to the
/// old region instance must still defer rather than delete from its stale view.
#[tokio::test]
async fn test_fast_gc_defers_when_manifest_manager_is_stopped() {
    let mut env = TestEnv::new().await;
    let engine = env.create_engine(gc_test_config()).await;
    let region_id = RegionId::new(1, 1);
    let region = create_test_region(&engine, region_id).await;
    let (_file, path) = write_and_remove_sst(&engine, &region, b"removed SST").await;
    let version = region.region_ctx.manifest_version().await;
    let file_ref_manifest = file_refs_manifest(region_id, version);

    region
        .region_ctx
        .manifest_lock_for_test()
        .write()
        .await
        .stop()
        .await;
    assert!(matches!(region.state(), RegionState::Leader(_)));
    assert!(
        region
            .region_ctx
            .manifest_lock_for_test()
            .read()
            .await
            .is_stopped()
    );
    assert_eq!(
        version,
        region.region_ctx.manifest_version().await,
        "stopping the manager must not change the installed manifest version"
    );

    let worker = create_gc_worker(
        &engine,
        BTreeMap::from([(region_id, Some(region.clone()))]),
        &file_ref_manifest,
        false,
    )
    .await;
    let report = worker.run().await.unwrap();
    assert!(
        report.need_retry_regions.contains(&region_id),
        "a stopped manifest manager must defer fast GC for retry: {report:?}"
    );
    assert!(!report.processed_regions.contains(&region_id));
    assert!(
        region
            .access_layer
            .object_store()
            .exists(&path)
            .await
            .unwrap(),
        "an SST removed from the stale installed snapshot must survive"
    );
    engine.stop().await.unwrap();
}

/// A manifest edit committed while GC is listing objects (for example an
/// ordinary `/v1/sst/ingest` admission) must make GC skip the deletion batch
/// and retry later, instead of deleting the just-admitted file as an orphan.
#[tokio::test]
async fn test_gc_defers_deletion_when_manifest_changes_during_listing() {
    let entered = Arc::new(tokio::sync::Notify::new());
    let release = Arc::new(tokio::sync::Notify::new());
    let region_id = RegionId::new(1, 1);
    let mock_layer = blocking_region_lister_layer(region_id, entered.clone(), release.clone());
    let mut env = TestEnv::new().await.with_mock_layer(mock_layer);
    let engine = env.create_engine(gc_test_config()).await;
    let region = create_test_region(&engine, region_id).await;
    // Make the file a recently removed candidate so the pass would delete it.
    let (file, path) = write_and_remove_sst(&engine, &region, b"admitted SST").await;

    let version = region.region_ctx.manifest_version().await;
    let file_ref_manifest = file_refs_manifest(region_id, version);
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

/// A lost manifest response leaves the installed manifest uncertain while storage
/// may already hold the next version. Full-listing GC must not list or delete
/// based on that snapshot, nor acknowledge the region as fully listed.
#[tokio::test]
async fn test_full_listing_gc_defers_when_manifest_is_uncertain() {
    init_default_ut_logging();
    let faults = DeltaFaults::default();
    let mut env = TestEnv::new().await.with_mock_layer(faults.layer());
    let engine = env
        .create_engine(MitoConfig {
            gc: GcConfig {
                unknown_file_lingering_time: std::time::Duration::ZERO,
                ..gc_config()
            },
            ..gc_test_config()
        })
        .await;
    let region_id = RegionId::new(1, 1);
    let EncodedNarthexFlushSetup {
        region,
        sample_paths,
        ..
    } = prepare_encoded_narthex_flush(&engine, region_id).await;
    let version = region.region_ctx.manifest_version().await;
    let file_ref_manifest = file_refs_manifest(region_id, version);

    faults.lose_next_response();
    assert!(
        engine
            .handle_request(region_id, RegionRequest::Flush(Default::default()))
            .await
            .is_err(),
        "the flush must fail after its manifest delta lands"
    );
    assert_eq!(version, region.region_ctx.manifest_version().await);
    {
        let manager = region.region_ctx.manifest_lock_for_test().read().await;
        assert!(
            manager.committed_manifest_if_certain().is_none(),
            "the lost manifest response must leave the installed manifest uncertain"
        );
        assert!(
            !manager.has_update().await.unwrap(),
            "a lost response may advance last_version so has_update misses the delta"
        );
    }
    let layer = &region.access_layer;
    let store = layer.object_store();
    let region_dir = layer.build_region_dir(region_id);
    let mut lister = store
        .lister_with(&region_dir)
        .recursive(true)
        .await
        .unwrap();
    let mut artifact_paths = Vec::new();
    while let Some(entry) = lister.try_next().await.unwrap() {
        if entry.metadata().is_file()
            && (entry.name().ends_with(".samples") || entry.name().ends_with(".series"))
        {
            artifact_paths.push(entry.path().to_string());
        }
    }
    assert!(
        !artifact_paths.is_empty(),
        "the flush must have written Narthex artifact parts"
    );
    // The lost response disarmed cleanup. The shared encoded samples artifact
    // keeps its guard until its owner drops, while the independently built
    // series index releases the registration with the failed attempt.
    let mut unguarded = 0usize;
    for path in &artifact_paths {
        let file_id = location::parse_narthex_file_id(path).unwrap();
        let registered = region
            .region_ctx
            .write_guard_registry
            .is_registered(file_id);
        assert_eq!(path.ends_with(".samples"), registered, "{path}");
        if !registered {
            unguarded += 1;
        }
    }
    assert!(
        unguarded > 0,
        "the failed flush must leave an unguarded Narthex artifact"
    );

    // Read and decode the persisted manifest delta that storage accepted even
    // though its response was lost, proving it references these samples parts.
    let persisted_narthex_paths = {
        let manager = region.region_ctx.manifest_lock_for_test().read().await;
        let store = manager.store();
        let deltas = store
            .delta_storage()
            .fetch_manifests_strict_from(version + 1, version + 2, region_id)
            .await
            .unwrap();
        assert!(
            deltas.iter().any(|(v, _)| *v == version + 1),
            "storage must hold the persisted delta version {}",
            version + 1
        );
        let mut paths = HashSet::new();
        for (delta_version, bytes) in &deltas {
            if *delta_version != version + 1 {
                continue;
            }
            let action_list = RegionMetaActionList::decode(bytes).unwrap();
            for action in &action_list.actions {
                if let RegionMetaAction::Edit(edit) = action {
                    for file in &edit.files_to_add {
                        for (path, _) in file.narthex_objects(&region_dir).unwrap_or_default() {
                            paths.insert(path);
                        }
                    }
                }
            }
        }
        paths
    };
    assert!(
        !persisted_narthex_paths.is_empty(),
        "the persisted delta must add Narthex objects"
    );
    for path in &sample_paths {
        assert!(
            persisted_narthex_paths.contains(path),
            "persisted delta must reference samples part {path}: {persisted_narthex_paths:?}"
        );
    }

    let errors = GC_ERRORS_TOTAL
        .with_label_values(&["uncertain_manifest"])
        .get();

    let worker = create_gc_worker(
        &engine,
        BTreeMap::from([(region_id, Some(region.clone()))]),
        &file_ref_manifest,
        true,
    )
    .await;
    let report = worker.run().await.unwrap();

    assert!(
        !report.processed_regions.contains(&region_id),
        "an uncertain manifest must not acknowledge the region as fully listed"
    );
    assert!(
        report
            .deleted_files
            .get(&region_id)
            .is_none_or(Vec::is_empty),
        "an uncertain manifest must not report deleted files"
    );
    assert!(!report.need_retry_regions.contains(&region_id));
    assert!(
        GC_ERRORS_TOTAL
            .with_label_values(&["uncertain_manifest"])
            .get()
            > errors,
        "the uncertain-manifest skip must be counted"
    );
    for path in artifact_paths.iter().chain(&persisted_narthex_paths) {
        assert!(
            store.exists(path).await.unwrap(),
            "persisted referenced Narthex object {path} must survive GC"
        );
    }
    engine.stop().await.unwrap();
}

/// A manifest update that loses its response while GC is listing leaves the
/// installed manifest uncertain. The final recheck must defer deletion instead
/// of deleting files the newer manifest may reference.
#[tokio::test]
async fn test_gc_defers_deletion_when_manifest_becomes_uncertain_during_listing() {
    init_default_ut_logging();
    use object_store::config::FileConfig;
    use object_store::factory::new_fs_object_store;
    use object_store::manager::ObjectStoreManager;

    let faults = DeltaFaults::default();
    let entered = Arc::new(tokio::sync::Notify::new());
    let release = Arc::new(tokio::sync::Notify::new());
    let region_id = RegionId::new(1, 1);
    let lister_layer = blocking_region_lister_layer(region_id, entered.clone(), release.clone());
    let mut env = TestEnv::new().await;
    let data_home = env.data_home().join("data");
    let store = new_fs_object_store(data_home.to_str().unwrap(), &FileConfig::default())
        .unwrap()
        .layer(lister_layer)
        .layer(faults.layer());
    env.object_store_manager = Some(Arc::new(ObjectStoreManager::new("default", store)));
    env.log_store = Some(env.create_log_store().await);
    let engine = env
        .new_mito_engine(MitoConfig {
            gc: GcConfig {
                unknown_file_lingering_time: std::time::Duration::ZERO,
                ..gc_config()
            },
            ..gc_test_config()
        })
        .await;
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
            schema,
            rows: build_rows(0, 3),
        },
    )
    .await;
    let region = engine.get_region(region_id).unwrap();
    let unknown_file = FileMeta {
        region_id,
        file_id: FileId::random(),
        ..Default::default()
    };
    let unknown_path = location::sst_file_path(
        region.access_layer.table_dir(),
        unknown_file.file_id(),
        region.access_layer.path_type(),
    );
    let store = region.access_layer.object_store();
    store
        .write(&unknown_path, Bytes::from_static(b"orphan SST"))
        .await
        .unwrap();
    let version = region.region_ctx.manifest_version().await;
    let file_ref_manifest = file_refs_manifest(region_id, version);
    let worker = create_gc_worker(
        &engine,
        BTreeMap::from([(region_id, Some(region.clone()))]),
        &file_ref_manifest,
        true,
    )
    .await;

    let (report, ()) = tokio::join!(worker.run(), async {
        entered.notified().await;
        faults.lose_next_response();
        assert!(
            engine
                .handle_request(region_id, RegionRequest::Flush(Default::default()))
                .await
                .is_err(),
            "the flush must fail after its manifest delta lands"
        );
        assert!(
            region
                .region_ctx
                .manifest_lock_for_test()
                .read()
                .await
                .committed_manifest_if_certain()
                .is_none(),
            "the lost manifest response must leave the installed manifest uncertain"
        );
        release.notify_one();
    });
    let report = report.unwrap();

    assert!(
        report.need_retry_regions.contains(&region_id),
        "the uncertain manifest must defer the deletion to a later pass"
    );
    assert!(
        !report.processed_regions.contains(&region_id),
        "the uncertain manifest must not acknowledge the region as fully listed"
    );
    assert!(!report.deleted_files.contains_key(&region_id));
    assert!(
        store.exists(&unknown_path).await.unwrap(),
        "the listed SST must survive while the manifest is uncertain"
    );
    engine.stop().await.unwrap();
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
        .delete_files(region_id, &files, &narthex_parts, false)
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
        .delete_files(region_id, &files, &narthex_parts, false)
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
    let mut manager = region.region_ctx.manifest_lock_for_test().write().await;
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
    let mut manager = region.region_ctx.manifest_lock_for_test().write().await;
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
                    .region_ctx
                    .update_committed(
                        LeaderState::NORMAL,
                        RegionMetaActionList::with_action(RegionMetaAction::Edit(RegionEdit {
                            series_indexes_to_add: vec![file.into()],
                            ..Default::default()
                        })),
                    )
                    .await?;
            }
            BetweenBatches::StepDown => {
                self.region.set_role(RegionRole::Follower);
            }
            BetweenBatches::Stop => {
                self.region
                    .region_ctx
                    .manifest_lock_for_test()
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
    let version = region.region_ctx.manifest_version().await;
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
    let current = region.region_ctx.manifest().await;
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
    let version = region.region_ctx.manifest_version().await;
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
    let current = region.region_ctx.manifest().await;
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
    let current = region.region_ctx.manifest().await;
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
    let version = region.region_ctx.manifest_version().await;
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

    let current = run.region.region_ctx.manifest().await;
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

    let version = run.region.region_ctx.manifest_version().await;
    let refs = file_refs_manifest(run.region_id, version);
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
    let current = run.region.region_ctx.manifest().await;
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
        .delete_files(region_id, &files, &narthex_parts, false)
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
        .delete_files(region_id, &files, &narthex_parts, false)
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
                IndexValue::new(1),
            )
            .await;
    }

    let (pending, _) = worker
        .delete_files(region_id, &files, &narthex_parts, false)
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
    assert_eq!(
        report.deleted_files.get(&region_id),
        Some(&vec![old_parquet_id]),
        "the deleted old Parquet file must be reported even though the region retries"
    );
    assert!(
        report
            .deleted_indexes
            .get(&region_id)
            .is_none_or(|indexes| indexes.is_empty())
    );
    assert!(!store.exists(&old_parquet_path).await.unwrap());
    // Deleting the Parquet file also reclaims its Puffin index versions.
    assert!(!store.exists(&young_index_path).await.unwrap());
    assert!(store.exists(&young_sst_path).await.unwrap());
    assert!(store.exists(&orphan_index_path).await.unwrap());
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
    assert!(
        !report.deleted_files[&region_id].contains(&old_parquet_id),
        "the old Parquet file reported last pass must not be reported again"
    );
    assert_eq!(
        report.deleted_indexes[&region_id]
            .iter()
            .copied()
            .collect::<HashSet<_>>(),
        HashSet::from([(orphan_index, 0)])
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
#[case::parquet(false)]
#[case::narthex(true)]
#[tokio::test]
async fn test_gc_retries_dropped_region_with_sst_written_after_listing(#[case] narthex: bool) {
    let file_id = FileId::random();
    let artifact_id = FileId::random();
    let name = if narthex {
        location::narthex_part_path("", 1, "samples")
    } else {
        location::sst_file_name(file_id)
    };
    let hide = Arc::new(AtomicBool::new(true));
    let (hidden, hide_factory) = (name.clone(), hide.clone());
    let old = aged_timestamp();
    let is_old: AgePredicate = Arc::new(|_| true);
    // Hide the late object only from the inventory, not the cleanup check.
    let mock_layer = MockLayerBuilder::default()
        .lister_factory(Arc::new(move |path, args, inner| -> oio::Lister {
            let hide_object = if narthex {
                args.recursive()
                    && path.contains(&artifact_id.to_string())
                    && hide_factory.swap(false, Ordering::Relaxed)
            } else {
                hide_factory.load(Ordering::Relaxed) && !args.recursive()
            };
            let inner: oio::Lister = if hide_object {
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
    let path = location::sst_file_path(
        layer.table_dir(),
        RegionFileId::new(region_id, file_id),
        layer.path_type(),
    );
    store
        .write(&path, Bytes::from_static(b"object"))
        .await
        .unwrap();

    let path = if narthex {
        let dir = location::narthex_samples_dir(&region_dir, artifact_id);
        for i in 0..2 {
            store
                .write(
                    &location::narthex_part_path(&dir, i, "samples"),
                    Bytes::from_static(b"part"),
                )
                .await
                .unwrap();
        }
        location::narthex_part_path(&dir, 1, "samples")
    } else {
        path
    };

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
        if narthex {
            let deleted = if retry { file_id } else { artifact_id };
            assert_eq!(report.deleted_files[&region_id], vec![deleted]);
        }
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

/// A live region whose full-listing GC worker runs with `gc`.
struct WriteGuardGcEnv {
    engine: MitoEngine,
    region: MitoRegionRef,
    worker: LocalGcWorker,
    region_id: RegionId,
    _env: TestEnv,
}

impl WriteGuardGcEnv {
    async fn new(gc: GcConfig) -> Self {
        Self::with_env(gc, TestEnv::new().await).await
    }

    async fn with_env(gc: GcConfig, mut env: TestEnv) -> Self {
        let engine = env
            .create_engine(MitoConfig {
                gc,
                ..Default::default()
            })
            .await;
        let region_id = RegionId::new(5, 1);
        let region = create_test_region(&engine, region_id).await;
        let version = region.region_ctx.manifest().await.manifest_version;
        let file_ref_manifest = file_refs_manifest(region_id, version);
        let worker = create_gc_worker(
            &engine,
            BTreeMap::from([(region_id, Some(region.clone()))]),
            &file_ref_manifest,
            true,
        )
        .await;
        Self {
            engine,
            region,
            worker,
            region_id,
            _env: env,
        }
    }

    /// Writes the objects of one Narthex artifact, as a flush does before publishing it.
    async fn write_artifact(&self, id: FileId) -> Vec<String> {
        let layer = &self.region.access_layer;
        let prefix = location::narthex_samples_dir(&layer.build_region_dir(self.region_id), id);
        let paths = ["manifest.json", "part-0", "part-1"]
            .into_iter()
            .map(|name| format!("{prefix}{name}"))
            .collect::<Vec<_>>();
        for path in &paths {
            layer
                .object_store()
                .write(path, "narthex".as_bytes())
                .await
                .unwrap();
        }
        paths
    }

    fn uncommitted(&self) -> UncommittedSsts {
        UncommittedSsts::new(
            self.region_id,
            self.region.access_layer.clone(),
            Some(self.engine.cache_manager()),
        )
        .with_write_guard(self.region.region_ctx.write_guard_registry.clone())
    }

    async fn run_gc(&self) -> crate::gc::RegionGcOutcome {
        self.worker
            .do_region_gc(self.region_id, Some(self.region.clone()), &HashSet::new())
            .await
            .unwrap()
    }

    async fn assert_parts_exist(&self, paths: &[String], reason: &str) {
        let store = self.region.access_layer.object_store();
        for path in paths {
            assert!(
                store.exists(path).await.unwrap(),
                "{path} must survive: {reason}"
            );
        }
    }
}

#[tokio::test]
async fn test_gc_keeps_in_flight_narthex_and_same_id_puffin() {
    init_default_ut_logging();
    let env = WriteGuardGcEnv::new(GcConfig {
        unknown_file_lingering_time: std::time::Duration::ZERO,
        ..gc_config()
    })
    .await;
    let in_flight = FileId::random();
    let control = FileId::random();
    let layer = &env.region.access_layer;
    let region_dir = layer.build_region_dir(env.region_id);
    let series_dir = location::narthex_series_index_dir(&region_dir, in_flight);
    let narthex_parts = ["manifest.json", "part-0.series", "part-1.series"]
        .into_iter()
        .map(|name| format!("{series_dir}{name}"))
        .collect::<Vec<_>>();
    let puffin = location::index_file_path(
        layer.table_dir(),
        RegionIndexId::new(RegionFileId::new(env.region_id, in_flight), 0),
        layer.path_type(),
    );
    for path in narthex_parts.iter().chain(std::iter::once(&puffin)) {
        layer
            .object_store()
            .write(path, "artifact".as_bytes())
            .await
            .unwrap();
    }
    let control_paths = env.write_artifact(control).await;
    let uncommitted = env.uncommitted();
    uncommitted
        .before_create_narthex(
            RegionFileId::new(env.region_id, in_flight),
            NarthexFileKind::SeriesIndex,
        )
        .await
        .unwrap();
    tokio::time::sleep(std::time::Duration::from_millis(200)).await;
    assert!(
        env.region
            .region_ctx
            .write_guard_registry
            .is_registered(in_flight),
        "the write has not published its artifact"
    );

    let outcome = env.run_gc().await;

    assert!(
        !outcome
            .removed_files
            .contains(&RemovedFile::Narthex(in_flight)),
        "the in-flight Narthex artifact must not be scheduled: {:?}",
        outcome.removed_files
    );
    assert!(
        !outcome
            .removed_files
            .contains(&RemovedFile::Index(in_flight, 0)),
        "the same-ID Puffin must not be scheduled: {:?}",
        outcome.removed_files
    );
    assert!(
        outcome
            .removed_files
            .contains(&RemovedFile::Narthex(control)),
        "the unrelated control orphan must be reclaimed: {:?}",
        outcome.removed_files
    );
    assert!(!outcome.extension_cleanup_failed);
    env.assert_parts_exist(&narthex_parts, "the write has not published")
        .await;
    let store = layer.object_store();
    assert!(
        store.exists(&puffin).await.unwrap(),
        "the same-ID Puffin must survive while its Narthex artifact is in flight"
    );
    assert!(
        !store.exists(&control_paths[0]).await.unwrap(),
        "the control artifact must be deleted"
    );

    uncommitted.disarm_cleanup();
    assert!(
        !env.region
            .region_ctx
            .write_guard_registry
            .is_registered(in_flight)
    );
    tokio::time::sleep(std::time::Duration::from_millis(200)).await;
    let outcome = env.run_gc().await;
    assert!(
        outcome
            .removed_files
            .contains(&RemovedFile::Narthex(in_flight)),
        "the released Narthex artifact must be reclaimed: {:?}",
        outcome.removed_files
    );
    assert!(
        outcome
            .removed_files
            .contains(&RemovedFile::Index(in_flight, 0)),
        "the released Puffin must be reclaimed: {:?}",
        outcome.removed_files
    );
    assert!(store.read(&puffin).await.is_err());
    for path in &narthex_parts {
        assert!(store.read(path).await.is_err());
    }
}

struct EncodedNarthexFlushSetup {
    region: MitoRegionRef,
    file_id: FileId,
    sample_paths: Vec<String>,
    puffin_path: String,
}

async fn prepare_encoded_narthex_flush(
    engine: &MitoEngine,
    region_id: RegionId,
) -> EncodedNarthexFlushSetup {
    engine
        .handle_request(
            region_id,
            RegionRequest::Create(sparse_metric_create_request("narthex")),
        )
        .await
        .unwrap();
    let region = engine.get_region(region_id).unwrap();
    let key = new_sparse_primary_key(&["api"], &region.metadata(), 42, 7);
    for ts in [1000, 2000] {
        engine
            .handle_request(region_id, sparse_metric_put(key.clone(), ts, Some(1.0)))
            .await
            .unwrap();
    }
    let (file_id, part_count) = {
        let memtables = region.version().memtables.list_memtables();
        let mem = &memtables[0];
        mem.compact(false).unwrap();
        let ranges = mem
            .ranges(None, crate::memtable::RangesOptions::for_flush())
            .unwrap();
        let encoded = ranges.ranges.values().next().unwrap().encoded().unwrap();
        let part_count = match &encoded.data {
            crate::memtable::EncodedData::Narthex(part) => part.parts().len(),
            crate::memtable::EncodedData::Parquet(_) => {
                panic!("a narthex region must encode a samples part")
            }
        };
        (encoded.sst_info.file_id, part_count)
    };
    let region_dir = region.access_layer.build_region_dir(region_id);
    let samples_dir = location::narthex_samples_dir(&region_dir, file_id);
    let sample_paths = (0..part_count)
        .map(|index| location::narthex_part_path(&samples_dir, index, "samples"))
        .collect::<Vec<_>>();
    let puffin_path = location::index_file_path(
        region.access_layer.table_dir(),
        RegionIndexId::new(RegionFileId::new(region_id, file_id), 0),
        region.access_layer.path_type(),
    );
    EncodedNarthexFlushSetup {
        region,
        file_id,
        sample_paths,
        puffin_path,
    }
}

const UNKNOWN_FILE_TTL: std::time::Duration = std::time::Duration::from_millis(10);

fn encoded_narthex_config() -> MitoConfig {
    MitoConfig {
        enable_refill_cache_on_read: false,
        gc: GcConfig {
            unknown_file_lingering_time: UNKNOWN_FILE_TTL,
            ..gc_config()
        },
        ..gc_test_config()
    }
}

/// Rejects the first `.series` write, optionally gating it and recording every
/// series file ID, and optionally gates delta manifest writers.
fn encoded_narthex_writer_factory(
    reject_series: Arc<AtomicBool>,
    series_gate: Option<Arc<Gate>>,
    series_ids: Option<Arc<std::sync::Mutex<Vec<FileId>>>>,
    manifest_gate: Option<Arc<Gate>>,
) -> MockWriterFactory {
    Arc::new(move |path, _, inner| -> oio::Writer {
        if path.ends_with(".series") {
            if let Some(ids) = &series_ids
                && let Some(id) = location::parse_narthex_file_id(path)
            {
                ids.lock().unwrap().push(id);
            }
            if reject_series.swap(false, Ordering::SeqCst) {
                return Box::new(RejectSeriesWriter {
                    gate: series_gate.clone(),
                });
            }
        }
        if let Some(gate) = &manifest_gate {
            let file_name = path.rsplit('/').next().unwrap_or(path);
            if crate::manifest::storage::is_delta_file(file_name) {
                return Box::new(Gated {
                    inner,
                    gate: gate.clone(),
                });
            }
        }
        inner
    })
}

fn gated_deleter_factory(gate: Arc<Gate>) -> MockDeleterFactory {
    Arc::new(move |inner| -> oio::Deleter {
        Box::new(Gated {
            inner,
            gate: gate.clone(),
        })
    })
}

struct RejectSeriesWriter {
    gate: Option<Arc<Gate>>,
}

impl oio::Write for RejectSeriesWriter {
    async fn write(&mut self, _: Buffer) -> MockResult<()> {
        if let Some(gate) = &self.gate {
            gate.pass().await;
        }
        Err(MockError::new(
            ErrorKind::Unsupported,
            "rejected Narthex series write",
        ))
    }

    async fn close(&mut self) -> MockResult<Metadata> {
        if let Some(gate) = &self.gate {
            gate.pass().await;
        }
        Err(MockError::new(
            ErrorKind::Unsupported,
            "rejected Narthex series write",
        ))
    }

    async fn abort(&mut self) -> MockResult<()> {
        Ok(())
    }
}

/// Waits on a test gate before a writer or deleter operation, or before a lister
/// reports its end.
struct Gated<T> {
    inner: T,
    gate: Arc<Gate>,
}

impl<T: oio::Write> oio::Write for Gated<T> {
    async fn write(&mut self, bs: Buffer) -> MockResult<()> {
        self.gate.pass().await;
        self.inner.write(bs).await
    }

    async fn close(&mut self) -> MockResult<Metadata> {
        self.gate.pass().await;
        self.inner.close().await
    }

    async fn abort(&mut self) -> MockResult<()> {
        self.inner.abort().await
    }
}

impl<T: oio::List> oio::List for Gated<T> {
    async fn next(&mut self) -> MockResult<Option<oio::Entry>> {
        let entry = self.inner.next().await?;
        if entry.is_none() {
            self.gate.pass().await;
        }
        Ok(entry)
    }
}

impl<T: oio::Delete> oio::Delete for Gated<T> {
    async fn delete(&mut self, path: &str, args: OpDelete) -> MockResult<()> {
        self.gate.pass().await;
        self.inner.delete(path, args).await
    }

    async fn close(&mut self) -> MockResult<()> {
        self.inner.close().await
    }
}

/// A failed encoded flush cleans up its uploaded samples while its encoded file ID
/// stays registered for reuse. Full-listing GC lists before the retry uploads,
/// then deletes after the retry re-uploads the same ID but before publication.
///
/// The short TTL stands in for objects older than the configured retention
/// (24h by default). The write guard must keep GC from deleting the retry's
/// newly uploaded samples parts, while unrelated old orphans are still collected.
#[tokio::test]
async fn test_encoded_flush_retry_gap_keeps_reused_samples_alive() {
    use common_recordbatch::RecordBatches;
    use store_api::storage::ScanRequest;

    init_default_ut_logging();
    let a_series = Arc::new(Gate::default());
    let b_manifest = Arc::new(Gate::default());
    let listing = Arc::new(Gate::default());
    let deletion = Arc::new(Gate::default());
    let reject_series = Arc::new(AtomicBool::new(true));
    let series_ids = Arc::new(std::sync::Mutex::new(Vec::<FileId>::new()));
    let samples_dir = Arc::new(std::sync::Mutex::new(String::new()));
    let lister_gate = listing.clone();
    let lister_samples_dir = samples_dir.clone();
    let layer = MockLayerBuilder::default()
        .writer_factory(encoded_narthex_writer_factory(
            reject_series,
            Some(a_series.clone()),
            Some(series_ids.clone()),
            Some(b_manifest.clone()),
        ))
        .lister_factory(Arc::new(move |path, _, inner| {
            let target = lister_samples_dir.lock().unwrap();
            let normalized = path.trim_matches('/').trim_end_matches('/');
            if !target.is_empty() && normalized == target.as_str() {
                Box::new(Gated {
                    inner,
                    gate: lister_gate.clone(),
                })
            } else {
                inner
            }
        }))
        .deleter_factory(gated_deleter_factory(deletion.clone()))
        .build()
        .unwrap();
    let mut env = TestEnv::new().await.with_mock_layer(layer);
    let engine = env.create_engine(encoded_narthex_config()).await;
    let region_id = RegionId::new(1024, 0);
    let EncodedNarthexFlushSetup {
        region,
        file_id,
        sample_paths,
        ..
    } = prepare_encoded_narthex_flush(&engine, region_id).await;
    let registry = region.region_ctx.write_guard_registry.clone();
    let manifest_version = region.region_ctx.manifest_version().await;
    let file_ref_manifest = file_refs_manifest(region_id, manifest_version);
    let region_dir = region.access_layer.build_region_dir(region_id);
    *samples_dir.lock().unwrap() = location::narthex_samples_dir(&region_dir, file_id)
        .trim_matches('/')
        .trim_end_matches('/')
        .to_string();
    let store = region.access_layer.object_store().clone();
    let control = FileId::random();
    let control_path = location::narthex_part_path(
        &location::narthex_samples_dir(&region_dir, control),
        0,
        "samples",
    );
    store
        .write(&control_path, Bytes::from_static(b"control"))
        .await
        .unwrap();

    a_series.arm();
    let engine_a = engine.clone();
    let flush_a = tokio::spawn(async move {
        engine_a
            .handle_request(region_id, RegionRequest::Flush(Default::default()))
            .await
    });
    a_series.wait_entered().await;
    for path in &sample_paths {
        assert!(
            store.exists(path).await.unwrap(),
            "the failed attempt must have uploaded {path}"
        );
    }
    // GC only treats unknown objects as deletable once last-modified milliseconds are strictly
    // older than now minus the lingering time.
    tokio::time::sleep(UNKNOWN_FILE_TTL + std::time::Duration::from_millis(10)).await;

    let worker = create_gc_worker(
        &engine,
        BTreeMap::from([(region_id, Some(region.clone()))]),
        &file_ref_manifest,
        true,
    )
    .await;
    listing.arm();
    let gc_region = region.clone();
    let gc_task = tokio::spawn(async move {
        worker
            .do_region_gc(region_id, Some(gc_region), &HashSet::new())
            .await
    });
    listing.wait_entered().await;

    a_series.release();
    tokio::time::timeout(std::time::Duration::from_secs(30), flush_a)
        .await
        .unwrap()
        .unwrap()
        .unwrap_err();
    assert!(
        !store.exists(&sample_paths[0]).await.unwrap(),
        "the failed attempt cleanup must remove its uploaded part"
    );
    {
        let manager = region.region_ctx.manifest_lock_for_test().read().await;
        assert_eq!(manifest_version, manager.manifest().manifest_version);
        assert!(
            manager.committed_manifest_if_certain().is_some(),
            "the upload failure must leave the manifest certain"
        );
    }
    assert!(
        registry.is_registered(file_id),
        "the encoded artifact must keep its guard after the failed attempt cleans up"
    );
    let attempt_series: HashSet<FileId> = series_ids.lock().unwrap().drain(..).collect();
    assert!(!attempt_series.is_empty());

    deletion.arm();
    listing.release();
    deletion.wait_entered().await;

    b_manifest.arm();
    let engine_b = engine.clone();
    let flush_b = tokio::spawn(async move {
        engine_b
            .handle_request(region_id, RegionRequest::Flush(Default::default()))
            .await
    });
    b_manifest.wait_entered().await;
    for path in &sample_paths {
        assert!(
            store.exists(path).await.unwrap(),
            "the retry must have reuploaded the same-ID part {path}"
        );
    }
    assert!(
        region.version().ssts.levels()[0].files.is_empty(),
        "the retry must still be unpublished"
    );
    let retry_series: HashSet<FileId> = series_ids.lock().unwrap().drain(..).collect();
    assert!(!retry_series.is_empty());
    assert!(
        retry_series.is_disjoint(&attempt_series),
        "a definitive retry must build fresh series outputs"
    );
    assert!(registry.is_registered(file_id));

    // Release publication and deletion together: GC's deletion overlaps the
    // retry's manifest commit, after the retry has re-uploaded every part.
    deletion.release();
    b_manifest.release();
    let outcome = tokio::time::timeout(std::time::Duration::from_secs(60), gc_task)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(60), flush_b)
        .await
        .unwrap()
        .unwrap()
        .unwrap();

    assert!(
        !outcome
            .removed_files
            .contains(&RemovedFile::Narthex(file_id)),
        "GC must not schedule the retry's Narthex artifact: {:?}",
        outcome.removed_files
    );
    assert!(
        outcome
            .removed_files
            .contains(&RemovedFile::Narthex(control)),
        "GC must still schedule the unrelated control: {:?}",
        outcome.removed_files
    );
    for path in &sample_paths {
        assert!(
            store.exists(path).await.unwrap(),
            "the retry's uploaded part {path} must survive GC"
        );
    }
    assert!(
        !store.exists(&control_path).await.unwrap(),
        "GC must delete the unrelated unknown control"
    );
    assert!(
        region.version().ssts.levels()[0]
            .files
            .contains_key(&file_id),
        "the retry must publish the original encoded file ID"
    );
    let committed_narthex_paths: Vec<String> = {
        let manager = region.region_ctx.manifest_lock_for_test().read().await;
        let file = manager.manifest().files.get(&file_id).cloned().unwrap();
        file.narthex_objects(&region_dir)
            .unwrap()
            .into_iter()
            .map(|(path, _)| path)
            .collect()
    };
    for path in &sample_paths {
        assert!(
            committed_narthex_paths.contains(path),
            "committed manifest must reference {path}: {committed_narthex_paths:?}"
        );
        assert!(store.exists(path).await.unwrap(), "{path} must exist");
    }
    let stream = engine
        .scan_to_stream(region_id, ScanRequest::default())
        .await
        .unwrap();
    let batches = RecordBatches::try_collect(stream).await.unwrap();
    assert_eq!(
        batches.iter().map(|batch| batch.num_rows()).sum::<usize>(),
        2,
        "the published rows must be readable"
    );
    assert!(
        !registry.is_registered(file_id),
        "the last owner must release the published artifact's guard"
    );
    engine.stop().await.unwrap();
}

#[tokio::test]
async fn test_encoded_flush_guard_releases_for_reclamation_after_owner_drops() {
    init_default_ut_logging();
    let reject_series = Arc::new(AtomicBool::new(true));
    let layer = MockLayerBuilder::default()
        .writer_factory(encoded_narthex_writer_factory(
            reject_series.clone(),
            None,
            None,
            None,
        ))
        .build()
        .unwrap();
    let mut env = TestEnv::new().await.with_mock_layer(layer);
    let engine = env.create_engine(encoded_narthex_config()).await;
    let region_id = RegionId::new(1024, 0);
    let EncodedNarthexFlushSetup {
        region,
        file_id,
        sample_paths,
        puffin_path,
    } = prepare_encoded_narthex_flush(&engine, region_id).await;
    let registry = region.region_ctx.write_guard_registry.clone();
    let access_layer = region.access_layer.clone();

    assert!(
        engine
            .handle_request(region_id, RegionRequest::Flush(Default::default()))
            .await
            .is_err()
    );
    assert!(!reject_series.load(Ordering::SeqCst));
    assert!(
        registry.is_registered(file_id),
        "the shared encoded artifact must keep its guard after its attempt fails"
    );

    let store = access_layer.object_store();
    for path in &sample_paths {
        store
            .write(path, Bytes::from_static(b"orphan"))
            .await
            .unwrap();
    }
    store
        .write(&puffin_path, Bytes::from_static(b"orphan-puffin"))
        .await
        .unwrap();
    let parquet_path = location::sst_file_path(
        access_layer.table_dir(),
        RegionFileId::new(region_id, file_id),
        access_layer.path_type(),
    );
    store
        .write(&parquet_path, Bytes::from_static(b"orphan-parquet"))
        .await
        .unwrap();
    let control_id = FileId::random();
    let control_parquet_path = location::sst_file_path(
        access_layer.table_dir(),
        RegionFileId::new(region_id, control_id),
        access_layer.path_type(),
    );
    store
        .write(
            &control_parquet_path,
            Bytes::from_static(b"unguarded-parquet"),
        )
        .await
        .unwrap();
    // Age all listed objects past `unknown_file_lingering_time` so the unguarded
    // control object is deleted in this pass while guarded objects survive.
    tokio::time::sleep(UNKNOWN_FILE_TTL + std::time::Duration::from_millis(10)).await;
    let manifest_version = region.region_ctx.manifest_version().await;
    let file_ref_manifest = file_refs_manifest(region_id, manifest_version);
    let protected_worker = LocalGcWorker::try_new(
        access_layer.clone(),
        Some(engine.cache_manager()),
        BTreeMap::from([(region_id, Some(region.clone()))]),
        engine.mito_config().gc.clone(),
        file_ref_manifest,
        &engine.gc_limiter(),
        true,
        engine.region_hook(),
    )
    .await
    .unwrap();
    let outcome = protected_worker
        .do_region_gc(region_id, Some(region.clone()), &HashSet::new())
        .await
        .unwrap();
    assert!(
        outcome
            .removed_files
            .contains(&RemovedFile::File(control_id, None)),
        "listing and deletion must run in this pass and reclaim the unguarded control file: {:?}",
        outcome.removed_files
    );
    assert!(
        !store.exists(&control_parquet_path).await.unwrap(),
        "the unguarded control Parquet must be deleted"
    );
    for removed in [
        RemovedFile::Narthex(file_id),
        RemovedFile::File(file_id, None),
        RemovedFile::Index(file_id, 0),
    ] {
        assert!(
            !outcome.removed_files.contains(&removed),
            "a registered file ID protects every output format: {removed:?}"
        );
    }
    for path in sample_paths.iter().chain([&puffin_path, &parquet_path]) {
        assert!(store.exists(path).await.unwrap(), "{path} must survive");
    }
    drop(protected_worker);

    let releases_before_drop = registry.final_releases();
    drop(region);
    engine
        .handle_request(
            region_id,
            RegionRequest::Close(RegionCloseRequest::default()),
        )
        .await
        .unwrap();
    // The close reply is sent before the worker drops its region reference, so a
    // second round-trip through the worker waits until that drop has happened.
    engine
        .handle_request(
            region_id,
            RegionRequest::Close(RegionCloseRequest::default()),
        )
        .await
        .unwrap();
    assert!(
        !registry.is_registered(file_id),
        "dropping the abandoned artifact's last owner must release its guard"
    );
    assert_eq!(releases_before_drop + 1, registry.final_releases());

    let worker = LocalGcWorker::try_new(
        access_layer.clone(),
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
    let outcome = worker
        .do_region_gc(region_id, None, &HashSet::new())
        .await
        .unwrap();
    assert!(
        outcome
            .removed_files
            .contains(&RemovedFile::Narthex(file_id)),
        "the released Narthex artifact must be reclaimed: {:?}",
        outcome.removed_files
    );
    assert!(
        outcome
            .removed_files
            .contains(&RemovedFile::Index(file_id, 0)),
        "the released same-ID Puffin must be reclaimed: {:?}",
        outcome.removed_files
    );
    assert!(
        outcome
            .removed_files
            .contains(&RemovedFile::File(file_id, None)),
        "the released same-ID Parquet must be reclaimed: {:?}",
        outcome.removed_files
    );
    for path in &sample_paths {
        assert!(store.read(path).await.is_err());
    }
    assert!(
        !outcome
            .removed_files
            .contains(&RemovedFile::File(control_id, None)),
        "the already deleted control file is not listed again"
    );
    assert!(store.read(&puffin_path).await.is_err());
    assert!(store.read(&parquet_path).await.is_err());
    engine.stop().await.unwrap();
}
