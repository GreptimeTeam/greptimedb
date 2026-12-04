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

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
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
    Error as MockError, ErrorKind, MockLayerBuilder, Result as MockResult, oio,
};
use object_store::{Entry, ObjectStore, services};
use store_api::metadata::RegionMetadataRef;
use store_api::region_engine::{RegionEngine as _, RegionManifestInfo, RegionRole};
use store_api::region_request::{RegionCompactRequest, RegionRequest};
use store_api::storage::{FileId, FileRef, FileRefsManifest, IndexVersion, RegionId};

use crate::access_layer::AccessLayerRef;
use crate::cache::file_cache::{FileType, IndexKey, IndexValue};
use crate::config::MitoConfig;
use crate::engine::MitoEngine;
use crate::engine::compaction_test::{delete_and_flush, put_and_flush};
use crate::engine::pending_tail_test::set_pending_tails;
use crate::engine::region_hook::{RegionGcInfo, RegionHook, RegionHookRef};
use crate::error::UnexpectedSnafu;
use crate::gc::{DeletableFiles, GcConfig, LocalGcWorker, should_delete_file};
use crate::manifest::action::{RegionEdit, RegionMetaAction, RegionMetaActionList, RemovedFile};
use crate::manifest::storage::{delta_file, gen_path};
use crate::metrics::GC_SKIPPED_UNPARSABLE_FILES;
use crate::region::{MitoRegionRef, RegionLeaderState};
use crate::sst::file::{ColumnIndexMetadata, FileHandle, FileMeta, IndexType, RegionIndexId};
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
                    files_to_add: vec![meta],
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

/// Test insert/flush then truncate can allow gc worker to delete files
#[tokio::test]
async fn test_gc_worker_basic_truncate() {
    init_default_ut_logging();

    let mut env = TestEnv::new().await;
    env.log_store = Some(env.create_log_store().await);
    // use in memory object store for gc test, so it will use `ObjectStoreFilePurger`
    env.object_store_manager = Some(Arc::new(env.create_in_memory_object_store_manager()));

    let engine = env
        .new_mito_engine(MitoConfig {
            gc: GcConfig {
                enable: true,
                // for faster delete file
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

    let column_schemas = rows_schema(&request);
    engine
        .handle_request(region_id, RegionRequest::Create(request.clone()))
        .await
        .unwrap();

    let rows = Rows {
        schema: column_schemas.clone(),
        rows: build_rows(0, 3),
    };
    put_rows(&engine, region_id, rows).await;

    flush_region(&engine, region_id, None).await;

    let region = engine.get_region(region_id).unwrap();
    let manifest = region.manifest_ctx.manifest().await;

    let to_be_deleted_file_id = *manifest.files.iter().next().unwrap().0;

    assert_eq!(manifest.files.len(), 1);

    engine
        .handle_request(
            region.region_id,
            RegionRequest::Truncate(store_api::region_request::RegionTruncateRequest::All),
        )
        .await
        .unwrap();

    let manifest = region.manifest_ctx.manifest().await;
    assert!(
        manifest.removed_files.removed_files[0]
            .files
            .contains(&RemovedFile::File(to_be_deleted_file_id, None))
            && manifest.removed_files.removed_files[0].files.len() == 1
            && manifest.files.is_empty(),
        "Manifest after truncate: {:?}",
        manifest
    );
    // Truncate committed the files it removed, so the reported count is not zero yet.
    let RegionManifestInfo::Mito {
        file_removed_cnt, ..
    } = region.region_statistic().manifest
    else {
        unreachable!("mito region reports a mito manifest");
    };
    assert!(file_removed_cnt > 0, "manifest: {manifest:?}");
    let version = manifest.manifest_version;

    let regions = BTreeMap::from([(region_id, Some(region.clone()))]);
    let file_ref_manifest = FileRefsManifest {
        file_refs: Default::default(),
        manifest_version: [(region_id, version)].into(),
        cross_region_refs: HashMap::new(),
    };
    let gc_worker = create_gc_worker(&engine, regions, &file_ref_manifest, true).await;
    let report = gc_worker.run().await.unwrap();
    assert_eq!(
        report.deleted_files.get(&region_id).unwrap(),
        &vec![to_be_deleted_file_id],
    );
    assert!(report.need_retry_regions.is_empty());

    let manifest = region.manifest_ctx.manifest().await;
    assert!(manifest.removed_files.removed_files.is_empty() && manifest.files.is_empty());

    // GC cleared the records without any new write, flush or manifest commit for this region, so
    // the reported count must follow the manifest.
    let RegionManifestInfo::Mito {
        file_removed_cnt, ..
    } = region.region_statistic().manifest
    else {
        unreachable!("mito region reports a mito manifest");
    };
    assert_eq!(0, file_removed_cnt, "manifest: {manifest:?}");
}

/// Truncate with file refs should not delete files
#[tokio::test]
async fn test_gc_worker_truncate_with_ref() {
    init_default_ut_logging();

    let mut env = TestEnv::new().await;
    env.log_store = Some(env.create_log_store().await);
    // use in memory object store for gc test, so it will use `ObjectStoreFilePurger`
    env.object_store_manager = Some(Arc::new(env.create_in_memory_object_store_manager()));

    let engine = env
        .new_mito_engine(MitoConfig {
            gc: GcConfig {
                enable: true,
                // for faster delete file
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

    let column_schemas = rows_schema(&request);
    engine
        .handle_request(region_id, RegionRequest::Create(request.clone()))
        .await
        .unwrap();

    let rows = Rows {
        schema: column_schemas.clone(),
        rows: build_rows(0, 3),
    };
    put_rows(&engine, region_id, rows).await;

    flush_region(&engine, region_id, None).await;

    let region = engine.get_region(region_id).unwrap();
    let manifest = region.manifest_ctx.manifest().await;

    assert_eq!(manifest.files.len(), 1);

    let to_be_deleted_file_id = *manifest.files.iter().next().unwrap().0;

    engine
        .handle_request(
            region.region_id,
            RegionRequest::Truncate(store_api::region_request::RegionTruncateRequest::All),
        )
        .await
        .unwrap();

    let manifest = region.manifest_ctx.manifest().await;
    assert!(
        manifest.removed_files.removed_files[0]
            .files
            .contains(&RemovedFile::File(to_be_deleted_file_id, None))
            && manifest.removed_files.removed_files[0].files.len() == 1
            && manifest.files.is_empty(),
        "Manifest after truncate: {:?}",
        manifest
    );
    let version = manifest.manifest_version;

    let regions = BTreeMap::from([(region_id, Some(region.clone()))]);
    let file_ref_manifest = FileRefsManifest {
        file_refs: [(
            region_id,
            HashSet::from([FileRef::new(region_id, to_be_deleted_file_id, None)]),
        )]
        .into(),
        manifest_version: [(region_id, version)].into(),
        cross_region_refs: HashMap::new(),
    };
    let gc_worker = create_gc_worker(&engine, regions, &file_ref_manifest, true).await;
    let report = gc_worker.run().await.unwrap();
    assert!(report.deleted_files.get(&region_id).unwrap().is_empty());
    assert!(report.need_retry_regions.is_empty());

    let manifest = region.manifest_ctx.manifest().await;
    assert!(
        manifest.removed_files.removed_files[0].files.len() == 1 && manifest.files.is_empty(),
        "Manifest: {:?}",
        manifest
    );
}

/// Test insert/flush then compact can allow gc worker to delete files
#[tokio::test]
async fn test_gc_worker_basic_compact() {
    init_default_ut_logging();

    let mut env = TestEnv::new().await;
    env.log_store = Some(env.create_log_store().await);
    // use in memory object store for gc test, so it will use `ObjectStoreFilePurger`
    env.object_store_manager = Some(Arc::new(env.create_in_memory_object_store_manager()));

    let engine = env
        .new_mito_engine(MitoConfig {
            gc: GcConfig {
                enable: true,
                // for faster delete file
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

    let column_schemas = rows_schema(&request);
    engine
        .handle_request(region_id, RegionRequest::Create(request.clone()))
        .await
        .unwrap();

    put_and_flush(&engine, region_id, &column_schemas, 0..10).await;
    put_and_flush(&engine, region_id, &column_schemas, 10..20).await;
    put_and_flush(&engine, region_id, &column_schemas, 20..30).await;
    delete_and_flush(&engine, region_id, &column_schemas, 15..30).await;
    put_and_flush(&engine, region_id, &column_schemas, 15..25).await;

    let result = engine
        .handle_request(
            region_id,
            RegionRequest::Compact(RegionCompactRequest::default()),
        )
        .await
        .unwrap();
    assert_eq!(result.affected_rows, 0);

    let region = engine.get_region(region_id).unwrap();
    let manifest = region.manifest_ctx.manifest().await;
    // A manual compaction may take several rounds, each recording its removals.
    let removed_file_num: usize = manifest
        .removed_files
        .removed_files
        .iter()
        .map(|removed| removed.files.len())
        .sum();
    assert!(removed_file_num > 0);

    let version = manifest.manifest_version;

    let regions = BTreeMap::from([(region_id, Some(region.clone()))]);
    let file_ref_manifest = FileRefsManifest {
        file_refs: Default::default(),
        manifest_version: [(region_id, version)].into(),
        cross_region_refs: HashMap::new(),
    };

    let gc_worker = create_gc_worker(&engine, regions, &file_ref_manifest, true).await;
    let report = gc_worker.run().await.unwrap();

    assert_eq!(
        report.deleted_files.get(&region_id).unwrap().len(),
        removed_file_num
    );
    assert!(report.need_retry_regions.is_empty());
}

/// Compact with file refs should not delete files
#[tokio::test]
async fn test_gc_worker_compact_with_ref() {
    init_default_ut_logging();

    let mut env = TestEnv::new().await;
    env.log_store = Some(env.create_log_store().await);
    // use in memory object store for gc test, so it will use `ObjectStoreFilePurger`
    env.object_store_manager = Some(Arc::new(env.create_in_memory_object_store_manager()));

    let engine = env
        .new_mito_engine(MitoConfig {
            gc: GcConfig {
                enable: true,
                // for faster delete file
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

    let column_schemas = rows_schema(&request);
    engine
        .handle_request(region_id, RegionRequest::Create(request.clone()))
        .await
        .unwrap();

    put_and_flush(&engine, region_id, &column_schemas, 0..10).await;
    put_and_flush(&engine, region_id, &column_schemas, 10..20).await;
    put_and_flush(&engine, region_id, &column_schemas, 20..30).await;
    delete_and_flush(&engine, region_id, &column_schemas, 15..30).await;
    put_and_flush(&engine, region_id, &column_schemas, 15..25).await;

    let result = engine
        .handle_request(
            region_id,
            RegionRequest::Compact(RegionCompactRequest::default()),
        )
        .await
        .unwrap();
    assert_eq!(result.affected_rows, 0);

    let region = engine.get_region(region_id).unwrap();
    let manifest = region.manifest_ctx.manifest().await;
    assert!(!manifest.removed_files.removed_files[0].files.is_empty());

    let version = manifest.manifest_version;

    let regions = BTreeMap::from([(region_id, Some(region.clone()))]);
    let file_ref_manifest = FileRefsManifest {
        file_refs: HashMap::from([(
            region_id,
            manifest
                .removed_files
                .removed_files
                .iter()
                .flat_map(|removed| removed.files.iter())
                .map(|removed_file| match removed_file {
                    RemovedFile::Narthex(file_id) => FileRef::new(region_id, *file_id, None),
                    RemovedFile::File(file_id, v) => FileRef::new(region_id, *file_id, *v),
                    RemovedFile::Index(file_id, v) => FileRef::new(region_id, *file_id, Some(*v)),
                })
                .collect(),
        )]),
        manifest_version: [(region_id, version)].into(),
        cross_region_refs: HashMap::new(),
    };

    let gc_worker = create_gc_worker(&engine, regions, &file_ref_manifest, true).await;
    let report = gc_worker.run().await.unwrap();

    assert_eq!(report.deleted_files.get(&region_id).unwrap().len(), 0);
    assert!(report.need_retry_regions.is_empty());
}

// --- Tests for unknown_file_lingering_time TTL logic ---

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

/// Unknown file with a missing `last_modified`: keep it (conservative).
#[tokio::test]
async fn test_unknown_file_within_ttl_not_deleted() {
    let store = ObjectStore::new(services::Memory::default()).unwrap();
    let entry = write_and_list_entry(&store, "test/1.parquet").await;
    assert!(entry.metadata().last_modified().is_none());

    let threshold = chrono::DateTime::from_timestamp(0, 0).unwrap();
    assert!(!should_delete_file(
        false, false, false, false, &entry, threshold
    ));
}

/// Unknown file older than the lingering window: reclaim it.
#[tokio::test]
async fn test_unknown_file_exceeded_ttl_deleted() {
    let tmp_dir = common_test_util::temp_dir::create_temp_dir("gc_unknown_ttl");
    let root = tmp_dir.path().to_string_lossy().to_string();
    let store = ObjectStore::new(services::Fs::default().root(&root)).unwrap();
    let entry = write_and_list_entry(&store, "2.parquet").await;

    let threshold = chrono::Utc::now() + chrono::Duration::days(1);
    assert!(should_delete_file(
        false, false, false, false, &entry, threshold
    ));
}

/// Without a region manifest (dropped, or not hosted here) an unknown file must
/// still pass `unknown_file_lingering_time` instead of being deleted immediately,
/// because a young object may still belong to an unpublished table-compaction
/// attempt.
#[tokio::test]
async fn test_unknown_file_without_region_manifest_lingers() {
    let tmp_dir = common_test_util::temp_dir::create_temp_dir("gc_no_manifest");
    let root = tmp_dir.path().to_string_lossy().to_string();
    let store = ObjectStore::new(services::Fs::default().root(&root)).unwrap();
    let entry = write_and_list_entry(&store, "no_manifest.parquet").await;

    let young_cutoff = chrono::DateTime::from_timestamp(0, 0).unwrap();
    assert!(
        !should_delete_file(false, false, false, false, &entry, young_cutoff),
        "a young unknown file must be kept even without a region manifest"
    );

    let old_cutoff = chrono::Utc::now() + chrono::Duration::days(1);
    assert!(
        should_delete_file(false, false, false, false, &entry, old_cutoff),
        "an unknown file older than the lingering window is reclaimed"
    );
}

/// A live or referenced file is never deleted, even when its object is old.
#[tokio::test]
async fn test_referenced_file_kept_with_old_mtime() {
    let tmp_dir = common_test_util::temp_dir::create_temp_dir("gc_referenced_old");
    let root = tmp_dir.path().to_string_lossy().to_string();
    let store = ObjectStore::new(services::Fs::default().root(&root)).unwrap();
    let entry = write_and_list_entry(&store, "referenced.parquet").await;
    let threshold = chrono::Utc::now() + chrono::Duration::days(1);

    assert!(
        !should_delete_file(true, false, false, false, &entry, threshold),
        "a file in the manifest must be kept"
    );
    assert!(
        !should_delete_file(false, true, false, false, &entry, threshold),
        "a file referenced by a temporary reader must be kept"
    );
}

/// A known removed file is only deleted once its lingering period elapsed.
#[tokio::test]
async fn test_known_removed_file_respects_linger() {
    let store = ObjectStore::new(services::Memory::default()).unwrap();
    let entry = write_and_list_entry(&store, "test/6.parquet").await;
    let threshold = chrono::Utc::now() + chrono::Duration::days(1);

    assert!(
        !should_delete_file(false, false, true, false, &entry, threshold),
        "a removed file that is still lingering must be kept"
    );
    assert!(
        should_delete_file(false, false, true, true, &entry, threshold),
        "a removed file past its lingering period is reclaimed"
    );
}

/// Files at or after the cutoff are kept (`strict <` comparison).
#[tokio::test]
async fn test_unknown_file_at_cutoff_kept() {
    let tmp_dir = common_test_util::temp_dir::create_temp_dir("gc_cutoff");
    let root = tmp_dir.path().to_string_lossy().to_string();
    let store = ObjectStore::new(services::Fs::default().root(&root)).unwrap();
    let entry = write_and_list_entry(&store, "cutoff.parquet").await;
    let last_modified = entry.metadata().last_modified().unwrap();
    let threshold =
        chrono::DateTime::from_timestamp_millis(last_modified.into_inner().as_millisecond())
            .unwrap();

    assert!(
        !should_delete_file(false, false, false, false, &entry, threshold),
        "a file at the exact cutoff is kept"
    );
}

/// A region hook that records `on_region_gc` calls, for testing the GC hook.
/// `fail_remaining` simulates a transient extension-cleanup failure: while it
/// is greater than zero, `on_region_gc` returns `Err` (after decrementing), so
/// the GC retry path can be exercised.
#[derive(Debug, Default)]
struct GcCountingHook {
    gc_calls: AtomicUsize,
    last_is_region_dropped: AtomicBool,
    fail_remaining: AtomicUsize,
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
        self.gc_calls.fetch_add(1, Ordering::Relaxed);
        self.last_is_region_dropped
            .store(info.is_region_dropped, Ordering::Relaxed);
        // Atomically decrement-and-return the previous value; fail while > 0.
        let prev = self.fail_remaining.fetch_sub(1, Ordering::Relaxed);
        if prev > 0 {
            return UnexpectedSnafu {
                reason: "simulated extension cleanup failure".to_string(),
            }
            .fail();
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Copy)]
enum ProtectionOutcome {
    Protected,
    Unavailable,
    PublishedDuringLookup,
    Unprotected,
}

#[derive(Debug)]
struct BlockingProtectionHook {
    outcome: ProtectionOutcome,
    entered: tokio::sync::Notify,
    resume: tokio::sync::Notify,
}

#[async_trait]
impl RegionHook for BlockingProtectionHook {
    async fn protected_sst_files(
        &self,
        _access: &crate::access_layer::AccessLayer,
        files: &[crate::sst::file::RegionFileId],
    ) -> crate::error::Result<HashSet<crate::sst::file::RegionFileId>> {
        self.entered.notify_one();
        self.resume.notified().await;
        match self.outcome {
            ProtectionOutcome::Protected => Ok(files.iter().copied().collect()),
            ProtectionOutcome::Unavailable => UnexpectedSnafu {
                reason: "protection service unavailable",
            }
            .fail(),
            _ => Ok(HashSet::new()),
        }
    }
}

#[rstest::rstest]
#[case::protected(ProtectionOutcome::Protected)]
#[case::unavailable(ProtectionOutcome::Unavailable)]
#[case::published(ProtectionOutcome::PublishedDuringLookup)]
#[case::unprotected(ProtectionOutcome::Unprotected)]
#[tokio::test]
async fn test_gc_protection_and_manifest_recheck(#[case] outcome: ProtectionOutcome) {
    let mut env = TestEnv::new().await;
    let hook = Arc::new(BlockingProtectionHook {
        outcome,
        entered: Default::default(),
        resume: Default::default(),
    });
    let plugins = Plugins::new();
    plugins.insert(hook.clone() as RegionHookRef);
    let engine = env
        .create_engine_with_plugins(
            MitoConfig {
                schedule_compaction_after_edit: false,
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
    let file = crate::sst::file::FileMeta {
        region_id,
        file_id: store_api::storage::FileId::random(),
        ..Default::default()
    };
    let path = crate::sst::location::sst_file_path(
        region.access_layer.table_dir(),
        file.file_id(),
        region.access_layer.path_type(),
    );
    region
        .access_layer
        .object_store()
        .write(&path, Bytes::from_static(b"unreferenced SST"))
        .await
        .unwrap();
    engine
        .edit_region(
            region_id,
            crate::manifest::action::RegionEdit {
                files_to_add: vec![file.clone()],
                ..Default::default()
            },
        )
        .await
        .unwrap();
    engine
        .edit_region(
            region_id,
            crate::manifest::action::RegionEdit {
                files_to_remove: vec![file.clone()],
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let refs = FileRefsManifest {
        manifest_version: [(region_id, region.manifest_ctx.manifest_version().await)].into(),
        file_refs: Default::default(),
        cross_region_refs: Default::default(),
    };
    let worker = create_gc_worker(
        &engine,
        [(region_id, Some(region.clone()))].into(),
        &refs,
        false,
    )
    .await;
    let temporary_refs = HashSet::new();
    let (gc, ()) = tokio::join!(
        worker.do_region_gc(region_id, Some(region.clone()), &temporary_refs),
        async {
            hook.entered.notified().await;
            if matches!(outcome, ProtectionOutcome::PublishedDuringLookup) {
                engine
                    .edit_region(
                        region_id,
                        crate::manifest::action::RegionEdit {
                            files_to_add: vec![file],
                            ..Default::default()
                        },
                    )
                    .await
                    .unwrap();
            }
            hook.resume.notify_one();
        }
    );
    if matches!(outcome, ProtectionOutcome::Unavailable) {
        assert!(gc.is_err());
    } else {
        let gc = gc.unwrap();
        assert_eq!(
            usize::from(matches!(outcome, ProtectionOutcome::Unprotected)),
            gc.removed_files.len()
        );
    }
    assert_eq!(
        !matches!(outcome, ProtectionOutcome::Unprotected),
        region
            .access_layer
            .object_store()
            .exists(&path)
            .await
            .unwrap()
    );
}

/// `on_region_gc` is **skipped** for a live region in **fast mode** (no full
/// listing) when the GC pass deleted no files — the common case for a periodic
/// pass — to avoid unnecessary hook overhead/I/O. A freshly-flushed region has
/// no deletable files. (A full-listing pass instead always fires the hook; see
/// `test_on_region_gc_fires_on_full_listing_without_deleted_files`.)
#[tokio::test]
async fn test_on_region_gc_skipped_when_no_files_deleted() {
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
    let version = region.manifest_ctx.manifest().await.manifest_version;
    let regions = BTreeMap::from([(region_id, Some(region.clone()))]);
    let file_ref_manifest = FileRefsManifest {
        file_refs: Default::default(),
        manifest_version: [(region_id, version)].into(),
        cross_region_refs: HashMap::new(),
    };

    let gc_worker = create_gc_worker(&engine, regions, &file_ref_manifest, false).await;
    gc_worker.run().await.unwrap();

    assert_eq!(
        hook.gc_calls.load(Ordering::Relaxed),
        0,
        "on_region_gc must be skipped when a live region's fast-mode GC pass deleted no files"
    );
}

/// `on_region_gc` **fires** (with `is_region_dropped = false`) for a live region
/// when the GC pass actually deleted files. Truncating makes the flushed SST
/// deletable, so the pass reclaims it.
#[tokio::test]
async fn test_on_region_gc_fires_when_live_region_has_deleted_files() {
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

    let region_id = RegionId::new(1, 2);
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

    // Truncate so the flushed SST becomes a removed file the next GC pass reclaims
    // (`lingering_time` is None -> immediately deletable).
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
        report
            .deleted_files
            .get(&region_id)
            .map(|v| !v.is_empty())
            .unwrap_or(false),
        "precondition: the GC pass should have deleted the truncated SST"
    );

    assert!(
        hook.gc_calls.load(Ordering::Relaxed) >= 1,
        "on_region_gc should fire when a live region's GC pass deleted files"
    );
    assert!(
        !hook.last_is_region_dropped.load(Ordering::Relaxed),
        "a live region's GC pass must report is_region_dropped=false"
    );
}

/// `on_region_gc` fires with `is_region_dropped = true` on the global-GC
/// reclamation path for a dropped/absent region — e.g. a repartitioned-away
/// source region whose mito2 files global GC reclaims. Mirrors
/// [`test_on_region_gc_fires_on_gc_pass`] but drives GC with the region absent
/// (`region: None`), the state `do_region_gc` reports as dropped. This is the
/// path extensions rely on to clean up a deallocated region's sidecar files.
#[tokio::test]
async fn test_on_region_gc_fires_for_dropped_region() {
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

    let region_id = RegionId::new(2, 1);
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

    // Grab the access layer + manifest version while the region is live, then
    // treat the region as dropped (absent) for GC — the global reclamation path
    // where `do_region_gc` sees `region: None` and sets `is_region_dropped`.
    let region = engine.get_region(region_id).unwrap();
    let access_layer = region.access_layer.clone();
    let version = region.manifest_ctx.manifest().await.manifest_version;
    let regions = BTreeMap::from([(region_id, None)]); // dropped/absent
    let file_ref_manifest = FileRefsManifest {
        file_refs: Default::default(),
        manifest_version: [(region_id, version)].into(),
        cross_region_refs: HashMap::new(),
    };

    let gc_worker = LocalGcWorker::try_new(
        access_layer,
        Some(engine.cache_manager()),
        regions,
        engine.mito_config().gc.clone(),
        file_ref_manifest,
        &engine.gc_limiter(),
        true, // full_file_listing is required when the region is absent
        engine.region_hook(),
    )
    .await
    .unwrap();
    gc_worker.run().await.unwrap();

    assert!(
        hook.gc_calls.load(Ordering::Relaxed) >= 1,
        "on_region_gc should fire after a GC pass for a dropped region"
    );
    assert!(
        hook.last_is_region_dropped.load(Ordering::Relaxed),
        "a dropped region's GC pass must report is_region_dropped=true"
    );
}

/// Protects every candidate it is asked about; used to exercise deferrals on
/// the dropped-region reclamation path.
#[derive(Debug)]
struct ProtectAllHook;

#[async_trait]
impl RegionHook for ProtectAllHook {
    async fn protected_sst_files(
        &self,
        _access: &crate::access_layer::AccessLayer,
        files: &[crate::sst::file::RegionFileId],
    ) -> crate::error::Result<HashSet<crate::sst::file::RegionFileId>> {
        Ok(files.iter().copied().collect())
    }
}

/// Shared setup: create a region with one flushed SST, then hand its access
/// layer to a dropped-region GC worker (region absent) built from `config` and
/// `hook`. Returns the worker and the region's SST/index object paths.
async fn dropped_region_gc_env(
    config: GcConfig,
    hook: Option<RegionHookRef>,
) -> (TestEnv, MitoEngine, LocalGcWorker, RegionId, Vec<String>) {
    let mut env = TestEnv::new().await;
    let engine = env
        .create_engine(MitoConfig {
            schedule_compaction_after_edit: false,
            gc: config,
            ..Default::default()
        })
        .await;
    let region_id = RegionId::new(3, 1);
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

    let region = engine.get_region(region_id).unwrap();
    let access_layer = region.access_layer.clone();
    let manifest = region.manifest_ctx.manifest().await;
    let version = manifest.manifest_version;
    let store = access_layer.object_store();
    let mut paths = Vec::new();
    for meta in manifest.files.values() {
        for path in [
            location::sst_file_path(
                access_layer.table_dir(),
                crate::sst::file::RegionFileId::new(meta.region_id, meta.file_id),
                access_layer.path_type(),
            ),
            location::index_file_path(
                access_layer.table_dir(),
                meta.index_id(),
                access_layer.path_type(),
            ),
        ] {
            if store.exists(&path).await.unwrap() {
                paths.push(path);
            }
        }
    }
    assert!(!paths.is_empty(), "the flushed SST objects must be listed");
    let file_ref_manifest = FileRefsManifest {
        file_refs: Default::default(),
        manifest_version: [(region_id, version)].into(),
        cross_region_refs: HashMap::new(),
    };
    let worker = LocalGcWorker::try_new(
        access_layer,
        Some(engine.cache_manager()),
        BTreeMap::from([(region_id, None)]),
        engine.mito_config().gc.clone(),
        file_ref_manifest,
        &engine.gc_limiter(),
        true,
        hook,
    )
    .await
    .unwrap();
    // Keep the env (and its data-home TempDir) alive for the caller: dropping
    // it removes the on-disk objects that the dropped-region pass must list.
    (env, engine, worker, region_id, paths)
}

/// A dropped region's young unknown objects are deferred by
/// `unknown_file_lingering_time`; the pass must report `needs_retry` so the
/// meta tombstone survives and a later pass can reclaim them.
#[tokio::test]
async fn test_dropped_region_young_unknown_files_need_retry() {
    init_default_ut_logging();
    let (_env, _engine, worker, region_id, paths) = dropped_region_gc_env(
        GcConfig {
            enable: true,
            ..Default::default()
        },
        None,
    )
    .await;

    let outcome = worker
        .do_region_gc(region_id, None, &HashSet::new())
        .await
        .unwrap();

    assert!(outcome.removed_files.is_empty());
    assert!(
        outcome.needs_retry,
        "deferred young unknown objects must keep the dropped-region tombstone"
    );
    let store = worker.access_layer.object_store();
    for path in &paths {
        assert!(store.exists(path).await.unwrap(), "{path} must survive");
    }
}

/// Hook-protected candidates on a dropped region must also keep the tombstone;
/// once nothing defers the pass any longer the report clears so the procedure
/// can drop the tombstone.
#[tokio::test]
async fn test_dropped_region_hook_deferral_needs_retry_until_reclaimed() {
    init_default_ut_logging();
    let config = GcConfig {
        enable: true,
        lingering_time: None,
        unknown_file_lingering_time: std::time::Duration::ZERO,
        ..Default::default()
    };
    let (_env, _engine, worker, region_id, paths) =
        dropped_region_gc_env(config.clone(), Some(Arc::new(ProtectAllHook))).await;

    let store = worker.access_layer.object_store();
    let protected = worker
        .do_region_gc(region_id, None, &HashSet::new())
        .await
        .unwrap();
    assert!(protected.removed_files.is_empty());
    assert!(
        protected.needs_retry,
        "hook-deferred candidates must keep the dropped-region tombstone"
    );
    for path in &paths {
        assert!(store.exists(path).await.unwrap(), "{path} must survive");
    }

    // Nothing defers any more: objects are old enough and no hook retains them,
    // so this pass reclaims them and clears the retry flag.
    let (_env, _engine, worker, region_id, paths) = dropped_region_gc_env(config, None).await;
    let store = worker.access_layer.object_store();
    let reclaimed = worker
        .do_region_gc(region_id, None, &HashSet::new())
        .await
        .unwrap();
    assert!(
        !reclaimed.needs_retry,
        "nothing defers any more, so the tombstone can be dropped"
    );
    assert!(!reclaimed.removed_files.is_empty());
    for path in &paths {
        assert!(!store.exists(path).await.unwrap(), "{path} must be gone");
    }
}

/// Appends a narthex part to the artifact `file_id` when a pass reaches its
/// protection lookup — after that pass took its listing, before it deletes. That
/// is the deterministic stand-in for a writer appending a part the pass never
/// listed.
#[derive(Debug)]
struct LateNarthexPartHook {
    region_id: RegionId,
    file_id: FileId,
}

#[async_trait]
impl RegionHook for LateNarthexPartHook {
    async fn protected_sst_files(
        &self,
        access: &crate::access_layer::AccessLayer,
        _files: &[crate::sst::file::RegionFileId],
    ) -> crate::error::Result<HashSet<crate::sst::file::RegionFileId>> {
        let dir =
            location::narthex_file_dir(&access.build_region_dir(self.region_id), self.file_id);
        access
            .object_store()
            .write(&format!("{dir}part-late"), b"narthex".as_slice())
            .await
            .unwrap();
        Ok(HashSet::new())
    }
}

/// A dropped region whose only narthex artifact still holds a part the pass never
/// listed must not be acknowledged: `need_retry_regions` keeps the meta-srv
/// tombstone, so a later pass finishes the cleanup instead of leaking the part.
#[tokio::test]
async fn test_dropped_region_narthex_part_written_after_listing_needs_retry() {
    init_default_ut_logging();
    let expected_region_id = RegionId::new(3, 1);
    let file_id = FileId::random();
    let (_env, _engine, worker, region_id, _paths) = dropped_region_gc_env(
        GcConfig {
            enable: true,
            lingering_time: None,
            unknown_file_lingering_time: std::time::Duration::ZERO,
            ..Default::default()
        },
        Some(Arc::new(LateNarthexPartHook {
            region_id: expected_region_id,
            file_id,
        })),
    )
    .await;
    assert_eq!(expected_region_id, region_id);

    let store = worker.access_layer.object_store().clone();
    let dir = location::narthex_file_dir(&worker.access_layer.build_region_dir(region_id), file_id);
    let listed = [format!("{dir}manifest.json"), format!("{dir}part-0")];
    for path in &listed {
        store.write(path, b"narthex".as_slice()).await.unwrap();
    }
    // The pass deletes only objects older than `unknown_file_lingering_time`
    // (zero here), so let these objects' mtime fall behind the pass's `now`.
    tokio::time::sleep(std::time::Duration::from_millis(20)).await;

    let report = worker.run().await.unwrap();

    assert!(
        report.need_retry_regions.contains(&region_id),
        "an artifact directory that still holds an unjudged part must keep the tombstone"
    );
    assert!(
        !report.processed_regions.contains(&region_id),
        "an unfinished region is not reported as processed"
    );
    assert!(
        !report.deleted_files.contains_key(&region_id),
        "an unfinished region is not reported as fully deleted"
    );
    for path in &listed {
        assert!(
            !store.exists(path).await.unwrap(),
            "the judged object {path} is reclaimed"
        );
    }
    assert!(
        store.exists(&format!("{dir}part-late")).await.unwrap(),
        "the part this pass never listed survives"
    );
    assert!(
        store.exists(&dir).await.unwrap(),
        "the artifact directory stays while it is not empty"
    );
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
        fail_remaining: AtomicUsize::new(1),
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

#[rstest::rstest]
#[case::pending_tails("pending_tails")]
#[case::newer_manifest("newer_manifest")]
#[case::manifest_list_failure("manifest_list_failure")]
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
    let run_gc = async || {
        let file_ref_manifest = FileRefsManifest {
            file_refs: Default::default(),
            manifest_version: [(region_id, region.manifest_ctx.manifest_version().await)].into(),
            cross_region_refs: HashMap::new(),
        };
        let regions = BTreeMap::from([(region_id, Some(region.clone()))]);
        let gc_worker = create_gc_worker(&engine, regions, &file_ref_manifest, true).await;
        gc_worker.run().await.unwrap();
    };
    run_gc().await;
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
        _ => fail_manifest_lists.store(true, Ordering::Relaxed),
    }
    run_gc().await;

    assert_eq!(1, hook.gc_calls.load(Ordering::Relaxed));
}

#[tokio::test]
async fn test_narthex_artifact_gc_inventory_and_references() {
    let env = IndexGcTestEnv::new(true).await;
    let region_id = env.meta.region_id;
    let layer = &env.region.access_layer;
    let id = FileId::random();
    let region_dir = layer.build_region_dir(region_id);
    let prefix = location::narthex_file_dir(&region_dir, id);
    let paths = [
        format!("{prefix}manifest.json"),
        format!("{prefix}part-0"),
        format!("{prefix}part-1"),
    ];
    for path in &paths {
        layer
            .object_store()
            .write(path, "narthex".as_bytes())
            .await
            .unwrap();
    }
    let entries = env
        .worker
        .list_from_object_store(region_id, 3)
        .await
        .unwrap();
    let entries: Vec<_> = entries
        .into_iter()
        .filter(|entry| crate::sst::location::parse_narthex_file_id(entry.path()) == Some(id))
        .collect();
    assert_eq!(entries.len(), 3);
    let removed = RemovedFile::Narthex(id);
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
        assert!(delete.is_empty());
    }
    let DeletableFiles { files: delete, .. } = env.worker.filter_deletable_files(
        region_id,
        entries,
        &HashMap::new(),
        &HashSet::new(),
        &HashSet::new(),
        &HashSet::from([&removed]),
        threshold,
    );
    assert_eq!(delete, vec![removed]);
    env.worker
        .delete_files(region_id, &delete, &HashMap::new())
        .await
        .unwrap();
    assert!(!layer.object_store().exists(&prefix).await.unwrap());
    for path in paths {
        assert!(!layer.object_store().exists(&path).await.unwrap());
    }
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
    let dir = location::narthex_file_dir(&env.region.access_layer.build_region_dir(region_id), id);
    let listed = [
        write_and_list_entry(store, &format!("{dir}manifest.json")).await,
        write_and_list_entry(store, &format!("{dir}part-0")).await,
    ];
    // Appended by a concurrent writer after the pass took its listing snapshot.
    let late = write_and_list_entry(store, &format!("{dir}part-1")).await;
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
        narthex_parts.get(&id).map(Vec::len),
        Some(listed.len()),
        "every part this pass judged is reclaimed"
    );
    env.worker
        .delete_files(region_id, &files, &narthex_parts)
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
        .delete_files(region_id, &files, &narthex_parts)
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
    let dir = location::narthex_file_dir(&region.access_layer.build_region_dir(region_id), id);
    let judged = write_and_list_entry(store, &format!("{dir}part-0")).await;
    // Appended after the pass took its listing, so this pass never judges it.
    write_and_list_entry(store, &format!("{dir}part-1")).await;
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
    let unjudged_key = IndexKey::new(region_id, id, FileType::Series(Some(1)));
    for part in [Some(0), Some(1)] {
        write_cache
            .file_cache()
            .put(
                IndexKey::new(region_id, id, FileType::Series(part)),
                IndexValue { file_size: 1 },
            )
            .await;
    }

    let pending = worker
        .delete_files(region_id, &files, &narthex_parts)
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
    let live_dir = location::narthex_file_dir(&region_dir, live_id);
    let live_objects = [
        format!("{live_dir}manifest.json"),
        format!("{live_dir}part-0"),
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
    let mut judged = narthex_parts[&live_id].clone();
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
    let prefix =
        crate::sst::location::narthex_file_dir(&layer.build_region_dir(env.meta.region_id), id);
    let old = write_and_list_entry(layer.object_store(), &format!("{prefix}part-0")).await;
    // A missing timestamp must withhold the entire artifact even if another
    // part has a known, sufficiently old timestamp.
    let memory = ObjectStore::new(services::Memory::default()).unwrap();
    let unknown = write_and_list_entry(&memory, &format!("{prefix}manifest.json")).await;
    let threshold = chrono::Utc::now() + chrono::Duration::days(1);
    assert!(should_delete_file(
        false, false, false, false, &old, threshold
    ));
    let DeletableFiles {
        files: delete,
        deferred_unknown: deferred,
        ..
    } = env.worker.filter_deletable_files(
        env.meta.region_id,
        vec![old, unknown],
        &HashMap::new(),
        &HashSet::new(),
        &HashSet::new(),
        &HashSet::new(),
        threshold,
    );
    assert!(delete.is_empty());
    assert!(deferred);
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
            experimental_enable_series_index: true,
            experimental_series_index_min_files: 1,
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
    let sample_metas: Vec<_> = sources.iter().map(|file| file.meta_ref().clone()).collect();
    engine
        .edit_region(
            destination,
            RegionEdit {
                files_to_add: sample_metas.clone(),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let samples_only = engine
        .scan_to_stream(destination, ScanRequest::default())
        .await
        .unwrap();
    assert_eq!(
        RecordBatches::try_collect(samples_only)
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
                .iter()
                .map(|object| object.path.clone())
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
        let report = worker.run().await.unwrap();
        if phase == 0 {
            assert!(
                report.need_retry_regions.contains(&owner),
                "the pass cannot inspect the importing region, so it defers: {report:?}"
            );
        }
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

// ---- GC closure regression sequences --------------------------------------
//
// Sequence 1: `gc.rs:511-532` (full-listing skip) returns `needs_retry = false`
// while the region's tracked `removed_files` stay unswept, so the meta-srv
// tombstone replay at `src/meta-srv/src/gc/procedure.rs:542-556` removes the
// mapping and nothing revisits the region.
// Sequence 2: a shared artifact lives in its owner's region dir. A snapshot taken
// while the owner was still open carries no `file_refs[owner]`, so a later pass on
// the dropped owner must protect the artifact from its cross-region references.
// Sequence 3: an uncommitted artifact that GC sweeps can still be admitted under
// the same FileId; admission validates metadata (`handle_manifest.rs:1200-1212`),
// never object existence.

/// Replays the meta-srv tombstone reconciliation
/// (`src/meta-srv/src/gc/procedure.rs:542-556`) for one region and reports
/// whether its `src_to_dst` entry survives the pass.
fn replay_tombstone_cleanup(
    file_refs: &FileRefsManifest,
    needs_retry: bool,
    region_id: RegionId,
) -> bool {
    let batch_src_regions: HashSet<RegionId> = HashSet::from([region_id]);
    let cross_refs = &file_refs.cross_region_refs;
    // `procedure.rs:477-487` only tracks regions whose tmp ref set is non-empty.
    let tmp_refs: HashSet<RegionId> = file_refs
        .file_refs
        .iter()
        .filter(|(_, refs)| !refs.is_empty())
        .map(|(id, _)| *id)
        .collect();
    let need_retry: HashSet<RegionId> = if needs_retry {
        HashSet::from([region_id])
    } else {
        HashSet::new()
    };
    // The region is only reachable through an existing tombstone entry.
    let mut src_to_dst: BTreeMap<RegionId, BTreeSet<RegionId>> =
        BTreeMap::from([(region_id, BTreeSet::new())]);
    for src_region in &batch_src_regions {
        let cross_dst = cross_refs.get(src_region);
        let has_tmp_ref = tmp_refs.contains(src_region);
        if let Some(dst_regions) = cross_dst {
            let mut set = BTreeSet::new();
            set.extend(dst_regions.iter().copied());
            src_to_dst.insert(*src_region, set);
        } else if has_tmp_ref || need_retry.contains(src_region) {
            src_to_dst.insert(*src_region, BTreeSet::new());
        } else {
            src_to_dst.remove(src_region);
        }
    }
    src_to_dst.contains_key(&region_id)
}

/// Runs one full-listing pass over `region` with a fresh snapshot and returns
/// the outcome together with that snapshot.
async fn full_round_for_region(
    engine: &MitoEngine,
    region: &MitoRegionRef,
) -> (crate::gc::RegionGcOutcome, FileRefsManifest) {
    let region_id = region.region_id();
    let snapshot = FileRefsManifest {
        file_refs: Default::default(),
        manifest_version: [(region_id, region.manifest_ctx.manifest_version().await)].into(),
        cross_region_refs: HashMap::new(),
    };
    let worker = create_gc_worker(
        engine,
        BTreeMap::from([(region_id, Some(region.clone()))]),
        &snapshot,
        true,
    )
    .await;
    let outcome = worker
        .do_region_gc(region_id, Some(region.clone()), &HashSet::new())
        .await
        .unwrap();
    assert_eq!(
        Some(region.manifest_ctx.manifest_version().await),
        snapshot.manifest_version.get(&region_id).copied(),
        "snapshot must match the region version, or gc.rs:492-514 skips instead"
    );
    (outcome, snapshot)
}

/// Sequence 1 setup (`gc.rs:511-532`): a live region tracking one removed
/// Parquet file whose object is still in the store.
struct RemovedFileGcEnv {
    engine: MitoEngine,
    region: MitoRegionRef,
    object_path: String,
    fail_manifest_lists: Arc<AtomicBool>,
    _env: TestEnv,
}

async fn removed_file_gc_env() -> RemovedFileGcEnv {
    use crate::sst::file::RegionFileId;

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
    let engine = env
        .create_engine(MitoConfig {
            schedule_compaction_after_edit: false,
            gc: GcConfig {
                enable: true,
                lingering_time: None,
                unknown_file_lingering_time: std::time::Duration::ZERO,
                ..Default::default()
            },
            ..Default::default()
        })
        .await;
    let region_id = RegionId::new(4, 1);
    engine
        .handle_request(
            region_id,
            RegionRequest::Create(CreateRequestBuilder::new().build()),
        )
        .await
        .unwrap();
    let region = engine.get_region(region_id).unwrap();
    let layer = region.access_layer.clone();
    let file_id = FileId::random();
    let object_path = location::sst_file_path(
        layer.table_dir(),
        RegionFileId::new(region_id, file_id),
        layer.path_type(),
    );
    let body = b"removed-parquet";
    layer
        .object_store()
        .write(&object_path, body.as_slice())
        .await
        .unwrap();
    let meta = FileMeta {
        region_id,
        file_id,
        level: 0,
        file_size: body.len() as u64,
        num_rows: 1,
        ..Default::default()
    };
    engine
        .edit_region(
            region_id,
            RegionEdit {
                files_to_add: vec![meta.clone()],
                ..Default::default()
            },
        )
        .await
        .unwrap();
    engine
        .edit_region(
            region_id,
            RegionEdit {
                files_to_remove: vec![meta],
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert!(
        !region
            .manifest_ctx
            .manifest()
            .await
            .removed_files
            .removed_files
            .is_empty(),
        "the removal must be tracked in removed_files"
    );
    RemovedFileGcEnv {
        engine,
        region,
        object_path,
        fail_manifest_lists,
        _env: env,
    }
}

/// Asserts that one skipped full-listing pass is not settled: it sweeps
/// nothing, reports `needs_retry` so the tombstone survives, and the metasrv
/// replay keeps the region's last tombstone entry.
async fn assert_skipped_and_unswept(env: &RemovedFileGcEnv) {
    let region_id = env.region.region_id();
    let store = env.region.access_layer.object_store().clone();
    let (outcome, snapshot) = full_round_for_region(&env.engine, &env.region).await;

    assert!(outcome.removed_files.is_empty(), "the skip deletes nothing");
    assert!(
        outcome.needs_retry,
        "a skipped pass is not settled and must keep the tombstone"
    );
    assert!(
        store.exists(&env.object_path).await.unwrap(),
        "{} must survive the skipped pass",
        env.object_path
    );
    assert!(
        !env.region
            .manifest_ctx
            .manifest()
            .await
            .removed_files
            .removed_files
            .is_empty(),
        "the skip never reaches update_manifest_removed_files"
    );
    let tombstone_kept = replay_tombstone_cleanup(&snapshot, outcome.needs_retry, region_id);
    assert!(
        tombstone_kept,
        "needs_retry keeps the region's last tombstone entry"
    );
}

/// A second pass with the skip cause gone proves the object was already eligible.
async fn assert_swept_once_cause_is_gone(env: &RemovedFileGcEnv) {
    let store = env.region.access_layer.object_store().clone();
    let (swept, _) = full_round_for_region(&env.engine, &env.region).await;
    assert!(
        !swept.removed_files.is_empty(),
        "the removed file was eligible all along"
    );
    assert!(!store.exists(&env.object_path).await.unwrap());
}

/// Sequence 1 / skip cause A: non-empty `pending_tails` (`gc.rs:517-518`).
#[tokio::test]
async fn test_gc_closure_seq1_skip_pending_tails_leaves_removed_file_unswept() {
    init_default_ut_logging();
    let env = removed_file_gc_env().await;
    let region_id = env.region.region_id();
    set_pending_tails(&env.engine, region_id, vec![tail(1, 0, 1)]).await;
    assert!(
        !env.region
            .manifest_ctx
            .manifest()
            .await
            .pending_tails
            .is_empty(),
        "the skip needs a non-empty pending tails list"
    );

    assert_skipped_and_unswept(&env).await;

    set_pending_tails(&env.engine, region_id, vec![]).await;
    assert_swept_once_cause_is_gone(&env).await;
}

/// Sequence 1 / skip cause B: the manifest probe fails, so `gc.rs:519-522`
/// conservatively takes `has_update() == true`.
#[tokio::test]
async fn test_gc_closure_seq1_skip_manifest_probe_error_leaves_removed_file_unswept() {
    init_default_ut_logging();
    let env = removed_file_gc_env().await;
    env.fail_manifest_lists.store(true, Ordering::Relaxed);

    assert_skipped_and_unswept(&env).await;

    env.fail_manifest_lists.store(false, Ordering::Relaxed);
    assert_swept_once_cause_is_gone(&env).await;
}

/// Sequence 2: a shared artifact of a dropped source region.
#[cfg(feature = "enterprise")]
#[tokio::test]
async fn test_gc_closure_seq2_shared_artifact_after_source_region_drop() {
    use common_recordbatch::RecordBatches;
    use store_api::codec::PrimaryKeyEncoding;
    use store_api::region_request::RegionDropRequest;
    use store_api::storage::ScanRequest;

    use crate::sst::file::LEVEL_SHARED;
    use crate::test_util::sst_util::sst_region_metadata_with_encoding;

    let mut env = TestEnv::new().await;
    env = env.with_file_ref_manager(Arc::new(
        crate::sst::file_ref::FileReferenceManager::with_gc_enabled(None, true),
    ));
    let engine = env
        .create_engine(MitoConfig {
            schedule_compaction_after_edit: false,
            gc: GcConfig {
                enable: true,
                lingering_time: None,
                unknown_file_lingering_time: std::time::Duration::ZERO,
                ..Default::default()
            },
            ..Default::default()
        })
        .await;
    let src = RegionId::new(5, 1);
    let dst = RegionId::new(5, 2);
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
    for region_id in [src, dst] {
        engine
            .handle_request(region_id, RegionRequest::Create(request.clone()))
            .await
            .unwrap();
    }
    let key = crate::test_util::sst_util::new_sparse_primary_key(
        &["api"],
        &engine.get_region(src).unwrap().metadata(),
        src.table_id(),
        7,
    );
    engine
        .handle_request(
            src,
            crate::test_util::sparse_metric_put(key, 1000, Some(1.0)),
        )
        .await
        .unwrap();
    flush_region(&engine, src, None).await;

    let src_region = engine.get_region(src).unwrap();
    let source = src_region
        .version()
        .ssts
        .levels()
        .iter()
        .flat_map(|level| level.files.values())
        .next()
        .expect("the flush must produce one SST")
        .meta_ref()
        .clone();
    let shared = FileMeta {
        level: LEVEL_SHARED,
        ..source.clone()
    };
    engine
        .edit_region(
            dst,
            RegionEdit {
                files_to_add: vec![shared.clone()],
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let dst_region = engine.get_region(dst).unwrap();
    assert!(
        dst_region
            .version()
            .ssts
            .levels()
            .iter()
            .any(|level| level.files.contains_key(&shared.file_id)),
        "the shared import must be visible in dst"
    );
    let src_dir = src_region.access_layer.build_region_dir(src);
    let inventory: Vec<String> = source
        .narthex_objects(&src_dir)
        .expect("a Narthex source owns artifact objects")
        .iter()
        .map(|object| object.path.clone())
        .collect();
    let store = src_region.access_layer.object_store().clone();
    assert!(!inventory.is_empty());
    for path in &inventory {
        assert!(
            store.exists(path).await.unwrap(),
            "{path} exists before the drop"
        );
    }

    // Control: dst reads the shared artifact while its objects exist.
    let before = RecordBatches::try_collect(
        engine
            .scan_to_stream(dst, ScanRequest::default())
            .await
            .unwrap(),
    )
    .await
    .unwrap();
    let before_rows: usize = before.iter().map(|batch| batch.num_rows()).sum();
    assert_eq!(1, before_rows, "dst reads the shared artifact");

    // (a) the snapshot both regions report, with src -> dst related.
    let snapshot = engine
        .get_snapshot_of_file_refs([src, dst], HashMap::from([(src, HashSet::from([dst]))]))
        .await
        .unwrap();

    // (b) drop the source region for real.
    engine
        .handle_request(
            src,
            RegionRequest::Drop(RegionDropRequest {
                partial_drop: true,
                fast_path: false,
                force: false,
            }),
        )
        .await
        .unwrap();
    assert!(engine.find_region(src).is_none());
    for path in &inventory {
        assert!(
            store.exists(path).await.unwrap(),
            "{path} survives the drop"
        );
    }

    // (c) one real full-listing round: dst still hosts the file, src is dropped.
    tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    let worker = LocalGcWorker::try_new(
        dst_region.access_layer.clone(),
        Some(engine.cache_manager()),
        BTreeMap::from([(src, None), (dst, Some(dst_region.clone()))]),
        engine.mito_config().gc.clone(),
        snapshot,
        &engine.gc_limiter(),
        true,
        engine.region_hook(),
    )
    .await
    .unwrap();
    let report = worker.run().await.unwrap();

    // (d) the dropped owner keeps every object dst still imports.
    for path in &inventory {
        assert!(
            store.exists(path).await.unwrap(),
            "{path} survives the dropped owner's pass: {report:?}"
        );
    }
    assert!(
        !report.need_retry_regions.contains(&src),
        "the pass verified dst's manifest, so it settled the region: {report:?}"
    );
    let read: Result<usize, String> = match engine.scan_to_stream(dst, ScanRequest::default()).await
    {
        Ok(stream) => RecordBatches::try_collect(stream)
            .await
            .map(|batches| batches.iter().map(|batch| batch.num_rows()).sum())
            .map_err(|err| err.to_string()),
        Err(err) => Err(err.to_string()),
    };
    assert_eq!(read.ok(), Some(1), "dst still reads the shared artifact");
    let open = match dst_region
        .version()
        .ssts
        .levels()
        .iter()
        .find_map(|level| level.files.get(&shared.file_id))
        .cloned()
    {
        Some(handle) => crate::series_index::samples::reader::SamplesReader::open(
            store.clone(),
            handle,
            &dst_region.access_layer.build_region_dir(src),
        )
        .await
        .map(|_| ())
        .map_err(|err| err.to_string()),
        None => Ok(()),
    };
    assert!(
        open.is_ok(),
        "dst's shared artifact stays openable: {open:?}"
    );

    // (e) once dst releases the shared artifact, the same round reclaims it.
    engine
        .handle_request(
            dst,
            RegionRequest::Drop(RegionDropRequest {
                partial_drop: true,
                fast_path: false,
                force: false,
            }),
        )
        .await
        .unwrap();
    assert!(engine.find_region(dst).is_none());
    let released = engine
        .get_snapshot_of_file_refs([src, dst], HashMap::new())
        .await
        .unwrap();
    assert!(
        released.cross_region_refs.is_empty(),
        "no region imports files from src anymore: {released:?}"
    );
    let worker = LocalGcWorker::try_new(
        src_region.access_layer.clone(),
        Some(engine.cache_manager()),
        BTreeMap::from([(src, None)]),
        engine.mito_config().gc.clone(),
        released,
        &engine.gc_limiter(),
        true,
        engine.region_hook(),
    )
    .await
    .unwrap();
    let report = worker.run().await.unwrap();
    for path in &inventory {
        assert!(
            !store.exists(path).await.unwrap(),
            "{path} is reclaimed once dst releases it: {report:?}"
        );
    }
    assert!(
        report
            .deleted_files
            .get(&src)
            .is_some_and(|files| files.contains(&shared.file_id)),
        "the released artifact is reported as reclaimed: {report:?}"
    );
}

/// Sequence 3: an uncommitted Narthex artifact is swept, then committed under the
/// same FileId.
#[tokio::test]
async fn test_gc_closure_seq3_uncommitted_artifact_swept_then_same_file_id_commit() {
    use common_recordbatch::RecordBatches;
    use smallvec::smallvec;
    use store_api::codec::PrimaryKeyEncoding;
    use store_api::storage::ScanRequest;

    use crate::sst::file::{FileFormat, NarthexSamplePartMeta, NarthexSamplesMeta};
    use crate::test_util::sst_util::sst_region_metadata_with_encoding;

    let mut env = TestEnv::new().await;
    let engine = env
        .create_engine(MitoConfig {
            schedule_compaction_after_edit: false,
            gc: GcConfig {
                enable: true,
                lingering_time: None,
                unknown_file_lingering_time: std::time::Duration::ZERO,
                ..Default::default()
            },
            ..Default::default()
        })
        .await;
    let region_id = RegionId::new(6, 1);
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
    engine
        .handle_request(region_id, RegionRequest::Create(request))
        .await
        .unwrap();
    let region = engine.get_region(region_id).unwrap();
    let layer = region.access_layer.clone();
    let file_id = FileId::random();
    let dir = location::narthex_file_dir(&layer.build_region_dir(region_id), file_id);
    let manifest_path = location::narthex_manifest_path(&dir);
    let part_path = location::narthex_part_path(&dir, 0, "samples");
    let store = layer.object_store().clone();
    let part_body = b"partbody";
    store
        .write(&manifest_path, b"uncommitted".as_slice())
        .await
        .unwrap();
    store.write(&part_path, part_body.as_slice()).await.unwrap();
    // The pass deletes only objects older than `unknown_file_lingering_time`
    // (zero here), so let these objects' mtime fall behind the pass' `now`.
    tokio::time::sleep(std::time::Duration::from_millis(20)).await;

    // (a) a real full-listing round sweeps the uncommitted artifact.
    let (outcome, _snapshot) = full_round_for_region(&engine, &region).await;
    assert!(
        outcome
            .removed_files
            .contains(&RemovedFile::Narthex(file_id)),
        "gc.rs:1144-1181 judges the whole artifact: {:?}",
        outcome.removed_files
    );
    assert!(!outcome.needs_retry);
    assert!(!store.exists(&part_path).await.unwrap(), "part is swept");
    assert!(
        !store.exists(&manifest_path).await.unwrap(),
        "manifest is swept"
    );
    assert!(
        !store.exists(&dir).await.unwrap(),
        "the artifact dir is gone"
    );

    // (b) commit the same FileId through the real edit path: admission lists the
    // artifact and refuses the edit instead of publishing deleted objects.
    let meta = FileMeta {
        region_id,
        file_id,
        level: 0,
        file_size: part_body.len() as u64,
        num_rows: 1,
        format: FileFormat::NarthexSamples(Box::new(NarthexSamplesMeta {
            parts: smallvec![NarthexSamplePartMeta {
                file_size: part_body.len() as u64,
                tail_size: 4,
            }],
        })),
        ..Default::default()
    };
    let commit = engine
        .edit_region(
            region_id,
            RegionEdit {
                files_to_add: vec![meta],
                ..Default::default()
            },
        )
        .await;
    let swept = commit.expect_err("a swept artifact must not be published");
    assert!(
        matches!(
            swept,
            crate::error::Error::EditRegion { ref source, .. }
                if matches!(**source, crate::error::Error::InvalidRequest { .. })
        ),
        "admission rejects the edit that would publish swept objects: {swept:?}"
    );
    assert!(
        !region
            .version()
            .ssts
            .levels()
            .iter()
            .any(|level| level.files.contains_key(&file_id)),
        "the rejected edit publishes no file"
    );

    // (c) the region keeps no reference to the swept artifact, so it stays readable.
    let read: Result<usize, String> = match engine
        .scan_to_stream(region_id, ScanRequest::default())
        .await
    {
        Ok(stream) => RecordBatches::try_collect(stream)
            .await
            .map(|batches| batches.iter().map(|batch| batch.num_rows()).sum())
            .map_err(|err| err.to_string()),
        Err(err) => Err(err.to_string()),
    };
    assert_eq!(
        read.ok(),
        Some(0),
        "a scan finds nothing after the rejection, and no dangling artifact"
    );
}
