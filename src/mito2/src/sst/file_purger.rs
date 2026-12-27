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

use std::fmt;
use std::sync::Arc;

use common_telemetry::error;
use store_api::region_request::PathType;

use crate::access_layer::AccessLayerRef;
use crate::cache::CacheManagerRef;
use crate::error::Result;
use crate::schedule::scheduler::SchedulerRef;
use crate::sst::file::{FileMeta, delete_files, delete_narthex_artifact};
use crate::sst::file_ref::FileReferenceManagerRef;

/// A worker to delete files in background.
pub trait FilePurger: Send + Sync + fmt::Debug {
    /// Purges a retired SST and its indexes after all metadata views release their readers.
    /// Each metadata view has already released its reader reference.
    fn purge_file(&self, file_meta: FileMeta);

    /// Retire cached scan results immediately, without waiting for physical deletion.
    fn invalidate_file(&self, _: &FileMeta) {}

    /// Returns the reference manager used by SST metadata views.
    /// Purgers without a manager do not track GC references.
    fn file_ref_manager(&self) -> Option<FileReferenceManagerRef> {
        None
    }
}

pub type FilePurgerRef = Arc<dyn FilePurger>;

/// A no-op file purger can be used in combination with reading SST files outside of this region.
#[derive(Debug)]
pub struct NoopFilePurger;

impl FilePurger for NoopFilePurger {
    fn purge_file(&self, _file_meta: FileMeta) {}
}

/// Purger that purges file for current region.
pub struct LocalFilePurger {
    scheduler: SchedulerRef,
    sst_layer: AccessLayerRef,
    cache_manager: Option<CacheManagerRef>,
    file_ref_manager: Option<FileReferenceManagerRef>,
}

impl fmt::Debug for LocalFilePurger {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("LocalFilePurger")
            .field("sst_layer", &self.sst_layer)
            .finish()
    }
}

#[cfg(not(any(debug_assertions, test)))]
/// Whether to enable GC for the file purger.
pub fn should_enable_gc(global_gc_enabled: bool, object_store_scheme: &'static str) -> bool {
    global_gc_enabled && object_store_scheme != object_store::services::FS_SCHEME
}

#[cfg(any(debug_assertions, test))]
/// Debug builds and unit tests use Fs to exercise object-store GC, including
/// unit tests compiled with the release profile.
pub fn should_enable_gc(global_gc_enabled: bool, _object_store_scheme: &'static str) -> bool {
    global_gc_enabled
}

/// Creates a file purger based on the storage type of the access layer.
/// Should be use in combination with Gc Worker.
///
/// If the storage is local file system, a `LocalFilePurger` is created, which deletes
/// the files from both the storage and the cache.
///
/// If the storage is an object store, an `ObjectStoreFilePurger` is created, which
/// only manages SST file references.
/// Shared SSTs and their indexes are retained for global GC.
///
pub fn create_file_purger(
    gc_enabled: bool,
    path_type: PathType,
    scheduler: SchedulerRef,
    sst_layer: AccessLayerRef,
    cache_manager: Option<CacheManagerRef>,
    file_ref_manager: FileReferenceManagerRef,
) -> FilePurgerRef {
    // Only enable GC for:
    // - object store based storage
    // - data or bare path type (metadata region doesn't need to be GCed)
    if should_enable_gc(gc_enabled, sst_layer.object_store().info().scheme())
        && matches!(path_type, PathType::Data | PathType::Bare)
    {
        Arc::new(ObjectStoreFilePurger {
            cache_manager,
            file_ref_manager,
        })
    } else {
        Arc::new(
            LocalFilePurger::new(scheduler, sst_layer, cache_manager)
                .with_file_ref_manager(file_ref_manager),
        )
    }
}

/// Creates a local file purger that deletes files from both the storage and the cache.
pub fn create_local_file_purger(
    scheduler: SchedulerRef,
    sst_layer: AccessLayerRef,
    cache_manager: Option<CacheManagerRef>,
    file_ref_manager: FileReferenceManagerRef,
) -> FilePurgerRef {
    Arc::new(
        LocalFilePurger::new(scheduler, sst_layer, cache_manager)
            .with_file_ref_manager(file_ref_manager),
    )
}

impl LocalFilePurger {
    /// Creates a new purger.
    pub fn new(
        scheduler: SchedulerRef,
        sst_layer: AccessLayerRef,
        cache_manager: Option<CacheManagerRef>,
    ) -> Self {
        Self {
            scheduler,
            sst_layer,
            cache_manager,
            file_ref_manager: None,
        }
    }

    fn with_file_ref_manager(mut self, manager: FileReferenceManagerRef) -> Self {
        self.file_ref_manager = Some(manager);
        self
    }

    /// Stop the scheduler of the file purger.
    pub async fn stop_scheduler(&self) -> Result<()> {
        self.scheduler.stop(true).await
    }

    /// Deletes the file(and it's index, if any) from cache and storage.
    fn delete_file(&self, file_meta: FileMeta) {
        let sst_layer = self.sst_layer.clone();
        let cache_manager = self.cache_manager.clone();
        if let Err(e) = self.scheduler.schedule(Box::pin(async move {
            if let Some((kind, parts)) = file_meta.narthex_kind_and_parts() {
                if let Some(cache) = &cache_manager {
                    cache.remove_narthex_meta_data(file_meta.file_id).await;
                }
                if let Err(error) = delete_narthex_artifact(
                    file_meta.region_id,
                    file_meta.file_id,
                    kind,
                    Some(parts),
                    &sst_layer,
                    &cache_manager,
                )
                .await
                {
                    error!(error; "Failed to delete Narthex artifact {}", file_meta.file_id());
                }
                if file_meta.exists_index()
                    && let Err(error) = sst_layer.delete_index(file_meta.index_id()).await
                {
                    error!(error; "Failed to delete Narthex index {}", file_meta.file_id());
                }
                return;
            }
            if let Err(e) = delete_files(
                file_meta.region_id,
                &[(file_meta.file_id, file_meta.index_id().version)],
                file_meta.exists_index(),
                &sst_layer,
                &cache_manager,
            )
            .await
            {
                error!(e; "Failed to delete file {:?} from storage", file_meta);
            }
        })) {
            error!(e; "Failed to schedule the file purge request");
        }
    }
}

impl FilePurger for LocalFilePurger {
    fn invalidate_file(&self, file_meta: &FileMeta) {
        if let Some(cache) = &self.cache_manager {
            cache.invalidate_range_results(file_meta.file_id);
        }
    }

    fn purge_file(&self, file_meta: FileMeta) {
        self.delete_file(file_meta);
    }

    fn file_ref_manager(&self) -> Option<FileReferenceManagerRef> {
        self.file_ref_manager.clone()
    }
}

pub struct ObjectStoreFilePurger {
    cache_manager: Option<CacheManagerRef>,
    file_ref_manager: FileReferenceManagerRef,
}

impl fmt::Debug for ObjectStoreFilePurger {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ObjectStoreFilePurger")
            .field("file_ref_manager", &self.file_ref_manager)
            .finish_non_exhaustive()
    }
}

impl FilePurger for ObjectStoreFilePurger {
    fn invalidate_file(&self, file_meta: &FileMeta) {
        if let Some(cache) = &self.cache_manager {
            cache.invalidate_range_results(file_meta.file_id);
        }
    }

    // Manifest GC owns reclamation for this object store, possibly on another node. The metadata
    // in this node's memory is useless once the last reader releases the file.
    fn purge_file(&self, file_meta: FileMeta) {
        let Some(cache) = self.cache_manager.clone() else {
            return;
        };
        common_runtime::spawn_global(async move {
            if file_meta.format.is_parquet() {
                cache.remove_parquet_meta_data(file_meta.file_id()).await;
            } else {
                cache.remove_narthex_meta_data(file_meta.file_id).await;
            }
        });
    }

    fn file_ref_manager(&self) -> Option<FileReferenceManagerRef> {
        Some(self.file_ref_manager.clone())
    }
}

#[cfg(test)]
mod tests {
    use std::num::NonZeroU64;
    use std::sync::Barrier;
    use std::thread;

    use common_test_util::temp_dir::{TempDir, create_temp_dir};
    use object_store::ObjectStore;
    use object_store::services::Fs;
    use smallvec::SmallVec;
    use store_api::region_request::PathType;
    use store_api::storage::{FileId, RegionId};

    use super::*;
    use crate::access_layer::AccessLayer;
    use crate::schedule::scheduler::{LocalScheduler, Scheduler};
    use crate::sst::file::{
        ColumnIndexMetadata, FileHandle, FileMeta, FileTimeRange, IndexType, RegionFileId,
        RegionIndexId,
    };
    use crate::sst::index::intermediate::IntermediateManager;
    use crate::sst::index::puffin_manager::PuffinManagerFactory;
    use crate::sst::location;

    struct PurgeTestEnv {
        layer: AccessLayerRef,
        scheduler: Arc<LocalScheduler>,
        file_id: RegionFileId,
        _dir: TempDir,
    }

    impl PurgeTestEnv {
        async fn new() -> Self {
            common_telemetry::init_default_ut_logging();
            let dir = create_temp_dir("file-purge");
            let index_aux_path = dir.path().join("index_aux");
            let puffin_mgr = PuffinManagerFactory::new(&index_aux_path, 4096, None, None)
                .await
                .unwrap();
            let intm_mgr = IntermediateManager::init_fs(index_aux_path.to_str().unwrap())
                .await
                .unwrap();
            let store =
                ObjectStore::new(Fs::default().root(&dir.path().display().to_string())).unwrap();
            let env = Self {
                layer: Arc::new(AccessLayer::new(
                    "table1",
                    PathType::Bare,
                    store,
                    puffin_mgr,
                    intm_mgr,
                )),
                scheduler: Arc::new(LocalScheduler::new(1)),
                file_id: RegionFileId::new(RegionId::new(0, 0), FileId::random()),
                _dir: dir,
            };
            env.layer
                .object_store()
                .write(&env.sst_path(), vec![0; 4096])
                .await
                .unwrap();
            env
        }

        fn sst_path(&self) -> String {
            location::sst_file_path(self.layer.table_dir(), self.file_id, self.layer.path_type())
        }

        fn index_path(&self, version: u64) -> String {
            location::index_file_path(
                self.layer.table_dir(),
                RegionIndexId::new(self.file_id, version),
                self.layer.path_type(),
            )
        }

        async fn wait_for_purges(&self) {
            // The single worker finishes all earlier purge jobs before this barrier.
            let (tx, rx) = tokio::sync::oneshot::channel();
            self.scheduler
                .schedule(Box::pin(async move {
                    tx.send(()).unwrap();
                }))
                .unwrap();
            rx.await.unwrap();
        }
    }

    #[tokio::test]
    async fn test_narthex_reader_pins_are_independent() {
        use crate::manifest::action::RegionMetaActionList;
        let env = PurgeTestEnv::new().await;
        let purger = Arc::new(LocalFilePurger::new(
            env.scheduler.clone(),
            env.layer.clone(),
            None,
        ));
        let (_, _, edit) = RegionMetaActionList::decode(include_bytes!(
            "../../../../tests/compatibility/manifest/narthex/delta.json"
        ))
        .unwrap()
        .split_region_change_and_edit();
        let mut files = Vec::new();
        for file in edit
            .files_to_add
            .into_iter()
            .chain(edit.series_indexes_to_add)
        {
            let paths: Vec<_> = file
                .narthex_objects(&env.layer.build_region_dir(file.region_id))
                .unwrap()
                .into_iter()
                .map(|(path, _)| path)
                .collect();
            for path in &paths {
                env.layer
                    .object_store()
                    .write(path, "pinned")
                    .await
                    .unwrap();
            }
            let handle = FileHandle::new(file, purger.clone());
            handle.mark_deleted();
            files.push((Some(handle), paths));
        }
        // Release one covered sample, then the index, then the other sample.
        for released in [1, 2, 0] {
            drop(files[released].0.take());
            env.wait_for_purges().await;
            for (reader, paths) in &files {
                for path in paths {
                    assert_eq!(
                        env.layer.object_store().exists(path).await.unwrap(),
                        reader.is_some()
                    );
                    if reader.is_some() {
                        assert_eq!(
                            env.layer
                                .object_store()
                                .read(path)
                                .await
                                .unwrap()
                                .to_bytes()
                                .as_ref(),
                            b"pinned"
                        );
                    }
                }
            }
        }
        env.scheduler.stop(true).await.unwrap();
    }

    #[rstest::rstest]
    #[tokio::test]
    async fn test_narthex_metadata_leaves_the_cache_with_the_last_reader(
        #[values(false, true)] gc_enabled: bool,
    ) {
        use crate::cache::test_util::{has_narthex_meta, put_narthex_meta};
        use crate::manifest::action::RegionMetaActionList;

        let env = PurgeTestEnv::new().await;
        let cache = Arc::new(
            crate::cache::CacheManager::builder()
                .sst_meta_cache_size(1024 * 1024)
                .build(),
        );
        let purger = create_file_purger(
            gc_enabled,
            PathType::Bare,
            env.scheduler.clone(),
            env.layer.clone(),
            Some(cache.clone()),
            Arc::new(crate::sst::file_ref::FileReferenceManager::new(None)),
        );
        let (_, _, edit) = RegionMetaActionList::decode(include_bytes!(
            "../../../../tests/compatibility/manifest/narthex/delta.json"
        ))
        .unwrap()
        .split_region_change_and_edit();
        let handles = [&edit.files_to_add[0], &edit.series_indexes_to_add[0]]
            .map(|file| FileHandle::new(file.clone(), purger.clone()));
        for handle in handles {
            let file_id = handle.file_id();
            put_narthex_meta(&cache, file_id).await;
            handle.mark_deleted();
            env.wait_for_purges().await;
            assert!(has_narthex_meta(&cache, file_id).await);

            drop(handle);
            tokio::time::timeout(std::time::Duration::from_secs(10), async {
                while has_narthex_meta(&cache, file_id).await {
                    tokio::time::sleep(std::time::Duration::from_millis(5)).await;
                }
            })
            .await
            .unwrap();
        }
        env.scheduler.stop(true).await.unwrap();
    }

    #[tokio::test]
    async fn test_parquet_metadata_leaves_the_cache_before_gc() {
        use parquet::file::metadata::PageIndexPolicy;

        use crate::cache::test_util::sst_parquet_meta;
        use crate::cache::{SstMetaPreparation, prepare_sst_meta};

        let env = PurgeTestEnv::new().await;
        let cache = Arc::new(
            crate::cache::CacheManager::builder()
                .sst_meta_cache_size(1024 * 1024)
                .build(),
        );
        let purger = create_file_purger(
            true,
            PathType::Bare,
            env.scheduler.clone(),
            env.layer.clone(),
            Some(cache.clone()),
            Arc::new(crate::sst::file_ref::FileReferenceManager::new(None)),
        );
        let meta = FileMeta {
            region_id: env.file_id.region_id(),
            file_id: env.file_id.file_id(),
            ..Default::default()
        };
        let handle = FileHandle::new(meta, purger);
        let metadata = sst_parquet_meta().0;
        cache
            .put_parquet_meta_data(env.file_id, metadata.clone(), None)
            .await;
        let prepared = prepare_sst_meta(
            "test.parquet",
            Arc::unwrap_or_clone(metadata),
            None,
            PageIndexPolicy::Skip,
            &common_runtime::global_runtime(),
        )
        .await
        .unwrap();
        let SstMetaPreparation::Prepared(prepared) = prepared else {
            panic!("expected compact metadata");
        };
        cache.put_compact_sst_meta(env.file_id, prepared.compact);
        let decoded = || cache.get_sst_meta_data_from_mem_cache(env.file_id, PageIndexPolicy::Skip);
        let compact = || cache.get_compact_sst_meta_data(env.file_id, PageIndexPolicy::Skip);
        handle.mark_deleted();
        assert!(decoded().await.is_some());
        assert!(compact().await.is_some());

        drop(handle);
        tokio::time::timeout(std::time::Duration::from_secs(10), async {
            while decoded().await.is_some() || compact().await.is_some() {
                tokio::time::sleep(std::time::Duration::from_millis(5)).await;
            }
        })
        .await
        .unwrap();
        // The file itself is left to GC.
        assert!(
            env.layer
                .object_store()
                .exists(&env.sst_path())
                .await
                .unwrap()
        );
    }

    #[rstest::rstest]
    #[tokio::test]
    async fn test_concurrent_index_view_release_keeps_live_files_and_purges_retired_files(
        #[values(false, true)] retired: bool,
    ) {
        let env = PurgeTestEnv::new().await;
        let store = env.layer.object_store();
        let purger = Arc::new(LocalFilePurger::new(
            env.scheduler.clone(),
            env.layer.clone(),
            None,
        ));
        let meta = FileMeta {
            region_id: env.file_id.region_id(),
            file_id: env.file_id.file_id(),
            ..Default::default()
        };
        let old_reader = FileHandle::new(meta.clone(), purger);
        let mut readers = vec![old_reader];
        for index_version in 1..=2 {
            store
                .write(&env.index_path(index_version), "index")
                .await
                .unwrap();
            readers.push(readers.last().unwrap().with_updated_index(FileMeta {
                index_version,
                available_indexes: smallvec::smallvec![IndexType::InvertedIndex],
                ..meta.clone()
            }));
        }
        if retired {
            readers.last().unwrap().mark_deleted();
        }
        // Dropping one view must not remove files still needed by the other views.
        drop(readers.remove(1));
        env.wait_for_purges().await;
        assert!(store.exists(&env.sst_path()).await.unwrap());
        for version in 1..=2 {
            assert!(store.exists(&env.index_path(version)).await.unwrap());
        }

        // Regression coverage for final releases on different threads. The start barrier
        // encourages overlap; it does not exhaustively control destructor interleavings.
        let barrier = Barrier::new(readers.len());
        thread::scope(|scope| {
            for reader in readers {
                let barrier = &barrier;
                scope.spawn(move || {
                    barrier.wait();
                    drop(reader);
                });
            }
        });
        env.scheduler.stop(true).await.unwrap();
        assert_eq!(store.exists(&env.sst_path()).await.unwrap(), !retired);
        for version in 1..=2 {
            assert_eq!(
                store.exists(&env.index_path(version)).await.unwrap(),
                !retired
            );
        }
    }

    #[rstest::rstest]
    #[case(false)]
    #[case(true)]
    #[tokio::test]
    async fn test_sst_purge_on_handle_release(
        #[case] gc_enabled: bool,
        #[values(false, true)] is_delete: bool,
        #[values(false, true)] update_index: bool,
    ) {
        let level = 0;
        let env = PurgeTestEnv::new().await;
        let object_store = env.layer.object_store();
        let path = env.sst_path();
        let sst_file_id = env.file_id;
        let scheduler = &env.scheduler;

        let cache = Arc::new(
            crate::cache::CacheManager::builder()
                .range_result_cache_size(1024 * 1024)
                .build(),
        );
        let cache_key = crate::cache::test_util::range_cache_key(&[sst_file_id.file_id()]);
        cache.put_range_result(
            cache_key.clone(),
            Arc::new(crate::cache::range_cache::RangeScanCacheValue::empty()),
        );
        let file_purger = create_file_purger(
            gc_enabled,
            PathType::Bare,
            scheduler.clone(),
            env.layer.clone(),
            Some(cache.clone()),
            Arc::new(crate::sst::file_ref::FileReferenceManager::new(None)),
        );

        {
            let meta = FileMeta {
                region_id: sst_file_id.region_id(),
                file_id: sst_file_id.file_id(),
                level,
                file_size: 4096,
                max_row_group_uncompressed_size: 4096,
                ..Default::default()
            };
            let mut version = crate::sst::version::SstVersion::new(
                crate::test_util::memtable_util::metadata_for_test(),
            );
            version.add_files(file_purger, [meta].into_iter());
            let reader = version.levels()[level as usize].files[&sst_file_id.file_id()].clone();
            if update_index {
                for index_version in 1..=2 {
                    let mut meta = reader.meta_ref().clone();
                    meta.index_version = index_version;
                    meta.available_indexes.push(IndexType::InvertedIndex);
                    let path = env.index_path(index_version);
                    object_store.write(&path, "index").await.unwrap();
                    version.add_files(reader.file_purger(), [meta].into_iter());
                }
            }
            if is_delete {
                version.mark_all_deleted();
            }
            // Invalidate before any old index-version reader releases the SST.
            assert_eq!(cache.get_range_result(&cache_key).is_none(), is_delete);
            drop(version);
            env.wait_for_purges().await;
            assert!(object_store.exists(&path).await.unwrap());
            if update_index {
                for index_version in 1..=2 {
                    let path = env.index_path(index_version);
                    assert!(object_store.exists(&path).await.unwrap());
                }
            }
            drop(reader);
        }

        scheduler.stop(true).await.unwrap();

        assert_eq!(
            object_store.exists(&path).await.unwrap(),
            gc_enabled || !is_delete
        );
        if update_index {
            for index_version in 1..=2 {
                let path = env.index_path(index_version);
                assert_eq!(
                    object_store.exists(&path).await.unwrap(),
                    gc_enabled || !is_delete
                );
            }
        }
    }

    #[rstest::rstest]
    #[tokio::test]
    async fn test_file_purge_with_index(#[values(false, true)] sketch_only: bool) {
        let level = 0;
        let env = PurgeTestEnv::new().await;
        let object_store = env.layer.object_store();
        let sst_file_id = env.file_id;
        let path = env.sst_path();
        let index_path = env.index_path(0);
        object_store
            .write(&index_path, vec![0; 4096])
            .await
            .unwrap();

        let scheduler = &env.scheduler;
        let file_purger = Arc::new(LocalFilePurger::new(
            scheduler.clone(),
            env.layer.clone(),
            None,
        ));

        {
            let handle = FileHandle::new(
                FileMeta {
                    region_id: sst_file_id.region_id(),
                    file_id: sst_file_id.file_id(),
                    time_range: FileTimeRange::default(),
                    level,
                    file_size: 4096,
                    max_row_group_uncompressed_size: 4096,
                    available_indexes: if sketch_only {
                        SmallVec::new()
                    } else {
                        SmallVec::from_iter([IndexType::InvertedIndex])
                    },
                    indexes: vec![ColumnIndexMetadata {
                        column_id: 0,
                        created_indexes: SmallVec::from_iter([if sketch_only {
                            IndexType::HllIndex
                        } else {
                            IndexType::InvertedIndex
                        }]),
                        ..Default::default()
                    }],
                    index_file_size: 4096,
                    index_version: 0,
                    num_rows: 1024,
                    num_row_groups: 1,
                    sequence: NonZeroU64::new(4096),
                    partition_expr: None,
                    num_series: 0,
                    ..Default::default()
                },
                file_purger,
            );
            assert!(handle.meta_ref().exists_index());
            assert_eq!(handle.meta_ref().available_indexes.is_empty(), sketch_only);
            assert_eq!(
                handle.meta_ref().indexes[0]
                    .created_indexes
                    .contains(&IndexType::HllIndex),
                sketch_only
            );
            handle.mark_deleted();
        }

        scheduler.stop(true).await.unwrap();

        assert!(!object_store.exists(&path).await.unwrap());
        assert!(!object_store.exists(&index_path).await.unwrap());
    }

    #[tokio::test]
    async fn test_narthex_purge_evicts_write_cache_and_preserves_unmarked() {
        use common_base::readable_size::ReadableSize;

        use crate::cache::CacheManager;
        use crate::cache::file_cache::{IndexKey, IndexValue};
        use crate::manifest::action::RegionMetaActionList;
        use crate::test_util::TestEnv;

        let env = PurgeTestEnv::new().await;
        let cache_dir = create_temp_dir("narthex-purge-write-cache");
        let write_cache = TestEnv::new()
            .await
            .create_write_cache_from_path(cache_dir.path().to_str().unwrap(), ReadableSize::mb(8))
            .await;
        let file_cache = write_cache.file_cache();
        let cache = Arc::new(
            CacheManager::builder()
                .write_cache(Some(write_cache))
                .build(),
        );
        let purger = Arc::new(LocalFilePurger::new(
            env.scheduler.clone(),
            env.layer.clone(),
            Some(cache),
        ));
        let (_, _, edit) = RegionMetaActionList::decode(include_bytes!(
            "../../../../tests/compatibility/manifest/narthex/delta.json"
        ))
        .unwrap()
        .split_region_change_and_edit();

        let store = env.layer.object_store();
        let kept_file = edit.files_to_add[0].clone();
        let abandoned_files = [
            edit.files_to_add[1].clone(),
            edit.series_indexes_to_add[0].clone(),
        ];

        // Populate object storage and write cache for both kept and abandoned artifacts.
        let mut kept_entries = Vec::new();
        for (key, path, _) in
            IndexKey::narthex_objects(&kept_file, &env.layer.build_region_dir(kept_file.region_id))
        {
            store.write(&path, vec![9u8; 16]).await.unwrap();
            file_cache
                .local_store()
                .write(&file_cache.cache_file_path(key), vec![9u8; 16])
                .await
                .unwrap();
            file_cache.put(key, IndexValue::new(16)).await;
            kept_entries.push((key, path));
        }

        let mut abandoned_entries = Vec::new();
        for file in &abandoned_files {
            for (key, path, _) in
                IndexKey::narthex_objects(file, &env.layer.build_region_dir(file.region_id))
            {
                store.write(&path, vec![7u8; 16]).await.unwrap();
                file_cache
                    .local_store()
                    .write(&file_cache.cache_file_path(key), vec![7u8; 16])
                    .await
                    .unwrap();
                file_cache.put(key, IndexValue::new(16)).await;
                abandoned_entries.push((key, path));
            }
        }

        // Dropping a handle that was not marked deleted keeps its files and write-cache entries.
        let kept_handle = FileHandle::new(kept_file, purger.clone());
        drop(kept_handle);

        for file in abandoned_files {
            let handle = FileHandle::new(file, purger.clone());
            handle.mark_deleted();
            drop(handle);
        }

        env.wait_for_purges().await;
        file_cache.run_pending_tasks().await;

        for (key, path) in kept_entries {
            assert!(store.exists(&path).await.unwrap());
            assert!(file_cache.contains_key(&key));
        }
        for (key, path) in abandoned_entries {
            assert!(!store.exists(&path).await.unwrap());
            assert!(!file_cache.contains_key(&key));
        }
        env.scheduler.stop(true).await.unwrap();
    }
}
