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

//! Index build tests for mito engine.
//!
use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use api::v1::region::{StrictWindow, compact_request};
use api::v1::{Rows, SemanticType};
use async_trait::async_trait;
use common_base::Plugins;
use common_base::readable_size::ReadableSize;
use common_error::ext::{BoxedError, ErrorExt, PlainError};
use common_error::status_code::StatusCode;
use common_recordbatch::RecordBatches;
use datafusion_expr::expr::InList;
use datafusion_expr::{Expr, col, lit};
use datatypes::arrow::array::AsArray;
use datatypes::arrow::datatypes::TimestampMillisecondType;
use datatypes::arrow::record_batch::RecordBatch;
use datatypes::prelude::ConcreteDataType;
use datatypes::schema::{ColumnSchema, FulltextOptions, SkippingIndexOptions, SkippingIndexType};
use object_store::layers::mock;
use puffin::puffin_manager::{PuffinManager, PuffinReader, PuffinWriter};
use store_api::metadata::ColumnMetadata;
use store_api::region_engine::{RegionEngine, SetRegionRoleStateResponse, SettableRegionRoleState};
use store_api::region_request::{
    AddColumn, AlterKind, RegionAlterRequest, RegionBuildIndexRequest, RegionCloseRequest,
    RegionCompactRequest, RegionFlushRequest, RegionRequest, RegionTruncateRequest, SetIndexOption,
};
use store_api::storage::{RegionId, ScanRequest};
use tokio::sync::{Notify, Semaphore};

use crate::cache::file_cache::{FileType, IndexKey};
use crate::cache::{CacheManager, CacheStrategy};
use crate::config::{IndexBuildMode, MitoConfig, Mode};
use crate::engine::MitoEngine;
use crate::engine::compaction_test::put_and_flush;
use crate::engine::listener::{EventListener, GateIndexBuildListener, IndexBuildListener};
use crate::manifest::action::RegionEdit;
use crate::read::Batch;
use crate::read::scan_region::{ScanRegion, Scanner};
use crate::sst::file::{FileMeta, IndexType, RegionFileId, RegionIndexId};
use crate::sst::index::handler::{
    BuildContext, IndexCreator, IndexKindHandler, IndexKindProvider, IndexKindProviderRef,
    PlanContext, PlanEntry, PlannedIndex,
};
use crate::sst::index::kind::{ExtensionIndexKind, IndexKind};
use crate::sst::index::puffin_manager::SstPuffinWriter;
use crate::sst::index::{CompletedEntry, IndexBuildType};
use crate::sst::location;
use crate::test_util::batch_util::sort_batches_and_print;
use crate::test_util::{
    CheckpointTaskBlocker, CreateRequestBuilder, TestEnv, build_rows, flush_region, put_rows,
    reopen_region, rows_schema,
};

pub(crate) fn async_build_mode_config(is_create_on_flush: bool) -> MitoConfig {
    let mut config = MitoConfig::default();
    config.index.build_mode = IndexBuildMode::Async;
    if !is_create_on_flush {
        config.inverted_index.create_on_flush = Mode::Disable;
        config.fulltext_index.create_on_flush = Mode::Disable;
        config.bloom_filter_index.create_on_flush = Mode::Disable;
    }
    config
}

/// Get the number of generated index files for existed sst files in the scanner.
async fn num_of_index_files(engine: &MitoEngine, scanner: &Scanner, region_id: RegionId) -> usize {
    let region = engine.get_region(region_id).unwrap();
    let access_layer = region.access_layer.clone();
    // When there is no file, return 0 directly.
    // Because we can't know region file ids here.
    if scanner.file_ids().is_empty() {
        return 0;
    }
    let mut index_files_count: usize = 0;
    for region_index_id in scanner.index_ids() {
        let index_path = location::index_file_path(
            access_layer.table_dir(),
            region_index_id,
            access_layer.path_type(),
        );
        if access_layer
            .object_store()
            .exists(&index_path)
            .await
            .unwrap()
        {
            index_files_count += 1;
        }
    }
    index_files_count
}

fn assert_listener_counts(
    listener: &IndexBuildListener,
    expected_begin_count: usize,
    expected_success_count: usize,
) {
    assert_eq!(listener.begin_count(), expected_begin_count);
    assert_eq!(listener.finish_count(), expected_success_count);
}

fn bloom_filter_test_cache() -> Arc<CacheManager> {
    const CACHE_SIZE: u64 = 64 * 1024;

    Arc::new(
        CacheManager::builder()
            .index_metadata_size(CACHE_SIZE)
            .index_content_size(CACHE_SIZE)
            .index_content_page_size(CACHE_SIZE)
            .puffin_metadata_size(CACHE_SIZE)
            .build(),
    )
}

async fn scan_with_bloom_filter(
    engine: &MitoEngine,
    region_id: RegionId,
    request: ScanRequest,
    cache_manager: Arc<CacheManager>,
    ignore_bloom_filter: bool,
) -> RecordBatches {
    let region = engine.get_region(region_id).unwrap();
    let scanner = ScanRegion::new(
        region.version(),
        region.access_layer.clone(),
        request,
        CacheStrategy::EnableAll(cache_manager),
    )
    .with_ignore_bloom_filter(ignore_bloom_filter)
    .scanner()
    .await
    .unwrap();

    RecordBatches::try_collect(scanner.scan().await.unwrap())
        .await
        .unwrap()
}

#[tokio::test]
async fn bloom_mixed_in_index_on_off_equivalent() {
    let mut env = TestEnv::with_prefix("bloom_mixed_in_index_on_off_equivalent_").await;
    let listener = Arc::new(IndexBuildListener::default());
    let engine = env
        .create_engine_with(
            async_build_mode_config(true),
            None,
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

    let mut request = CreateRequestBuilder::new().build();
    let bloom_options =
        SkippingIndexOptions::new_unchecked(1, 0.0001, SkippingIndexType::BloomFilter);
    request.column_metadatas[0]
        .column_schema
        .set_skipping_options(&bloom_options)
        .unwrap();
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
            rows: build_rows(0, 2),
        },
    )
    .await;
    flush_region(&engine, region_id, None).await;
    listener.wait_finish(1).await;

    let scanner = engine
        .scanner(region_id, ScanRequest::default())
        .await
        .unwrap();
    assert_eq!(scanner.num_files(), 1);
    assert_eq!(num_of_index_files(&engine, &scanner, region_id).await, 1);
    assert!(
        engine
            .all_index_metas()
            .await
            .iter()
            .any(|meta| meta.index_type == "bloom_filter")
    );

    put_rows(
        &engine,
        region_id,
        Rows {
            schema: column_schemas,
            rows: build_rows(2, 4),
        },
    )
    .await;
    let scanner = engine
        .scanner(region_id, ScanRequest::default())
        .await
        .unwrap();
    assert_eq!(scanner.num_files(), 1);
    assert_eq!(scanner.num_memtables(), 1);

    let mixed_in = Expr::InList(InList {
        expr: Box::new(col("tag_0")),
        list: vec![
            lit("definitely_absent_0"),
            lit("definitely_absent_1"),
            lit("definitely_absent_2"),
            lit("definitely_absent_3"),
            col("tag_0"),
        ],
        negated: false,
    });
    let filtered_request = ScanRequest {
        filters: vec![mixed_in],
        ..Default::default()
    };
    let cache_manager = bloom_filter_test_cache();

    let indexed = scan_with_bloom_filter(
        &engine,
        region_id,
        filtered_request.clone(),
        cache_manager.clone(),
        false,
    )
    .await;
    let unindexed = scan_with_bloom_filter(
        &engine,
        region_id,
        filtered_request.clone(),
        cache_manager,
        true,
    )
    .await;
    let memtable_only = RecordBatches::try_collect(
        engine
            .scan_to_stream(
                region_id,
                ScanRequest {
                    skip_sst_files: true,
                    ..filtered_request.clone()
                },
            )
            .await
            .unwrap(),
    )
    .await
    .unwrap();
    let full_scan = RecordBatches::try_collect(
        engine
            .scan_to_stream(region_id, ScanRequest::default())
            .await
            .unwrap(),
    )
    .await
    .unwrap();

    let indexed_rows = sort_batches_and_print(&indexed, &["ts"]);
    let unindexed_rows = sort_batches_and_print(&unindexed, &["ts"]);
    let memtable_rows = sort_batches_and_print(&memtable_only, &["ts"]);
    let full_rows = sort_batches_and_print(&full_scan, &["ts"]);
    assert_eq!(
        memtable_rows,
        "\
+-------+---------+---------------------+
| tag_0 | field_0 | ts                  |
+-------+---------+---------------------+
| 2     | 2.0     | 1970-01-01T00:00:02 |
| 3     | 3.0     | 1970-01-01T00:00:03 |
+-------+---------+---------------------+"
    );
    assert_eq!(
        full_rows,
        "\
+-------+---------+---------------------+
| tag_0 | field_0 | ts                  |
+-------+---------+---------------------+
| 0     | 0.0     | 1970-01-01T00:00:00 |
| 1     | 1.0     | 1970-01-01T00:00:01 |
| 2     | 2.0     | 1970-01-01T00:00:02 |
| 3     | 3.0     | 1970-01-01T00:00:03 |
+-------+---------+---------------------+"
    );
    assert_eq!(
        unindexed_rows, full_rows,
        "disabling the Bloom filter must retain all matching SST rows"
    );
    assert_eq!(
        indexed_rows, unindexed_rows,
        "Bloom filtering must not prune rows matched by a nonliteral IN member"
    );
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum IndexPublicationPhase {
    BeforeManifestCommit,
    AfterManifestCommit,
}

struct IndexPublicationGate {
    phase: IndexPublicationPhase,
    entered: AtomicUsize,
    entered_notify: Notify,
    permits: Semaphore,
    finish_count: AtomicUsize,
    abort_count: AtomicUsize,
    stopped_notify: Notify,
}

impl IndexPublicationGate {
    fn new(phase: IndexPublicationPhase) -> Self {
        Self {
            phase,
            entered: AtomicUsize::new(0),
            entered_notify: Notify::new(),
            permits: Semaphore::new(0),
            finish_count: AtomicUsize::new(0),
            abort_count: AtomicUsize::new(0),
            stopped_notify: Notify::new(),
        }
    }

    async fn enter(&self) {
        self.entered.fetch_add(1, Ordering::Relaxed);
        self.entered_notify.notify_one();
        self.permits
            .acquire()
            .await
            .expect("index publication gate should remain open")
            .forget();
    }

    async fn wait_entered(&self, count: usize) {
        while self.entered.load(Ordering::Relaxed) < count {
            self.entered_notify.notified().await;
        }
    }

    fn release(&self, count: usize) {
        self.permits.add_permits(count);
    }

    async fn wait_stopped(&self, count: usize) {
        while self.finish_count.load(Ordering::Relaxed) + self.abort_count.load(Ordering::Relaxed)
            < count
        {
            self.stopped_notify.notified().await;
        }
    }

    async fn wait_finished(&self, count: usize) {
        while self.finish_count.load(Ordering::Relaxed) < count {
            self.stopped_notify.notified().await;
        }
    }
}

#[async_trait]
impl EventListener for IndexPublicationGate {
    async fn on_index_build_before_manifest_commit(&self, _region_file_id: RegionFileId) {
        if self.phase == IndexPublicationPhase::BeforeManifestCommit {
            self.enter().await;
        }
    }

    async fn on_index_build_manifest_committed(&self, _region_file_id: RegionFileId) {
        if self.phase == IndexPublicationPhase::AfterManifestCommit {
            self.enter().await;
        }
    }

    async fn on_index_build_finish(&self, _region_file_id: RegionFileId) {
        self.finish_count.fetch_add(1, Ordering::Relaxed);
        self.stopped_notify.notify_one();
    }

    async fn on_index_build_abort(&self, _region_file_id: RegionFileId) {
        self.abort_count.fetch_add(1, Ordering::Relaxed);
        self.stopped_notify.notify_one();
    }
}

async fn scan_timestamps(engine: &MitoEngine, region_id: RegionId) -> Vec<i64> {
    let scanner = engine
        .scanner(region_id, ScanRequest::default())
        .await
        .unwrap();
    let batches = RecordBatches::try_collect(scanner.scan().await.unwrap())
        .await
        .unwrap();
    let mut timestamps = Vec::new();
    for batch in batches {
        let column = batch
            .column_by_name("ts")
            .unwrap()
            .as_primitive::<TimestampMillisecondType>();
        timestamps.extend((0..column.len()).map(|index| column.value(index)));
    }
    timestamps
}

async fn current_file_metas(engine: &MitoEngine, region_id: RegionId) -> Vec<FileMeta> {
    engine
        .get_region(region_id)
        .unwrap()
        .version()
        .ssts
        .levels()
        .iter()
        .flat_map(|level| level.files.values())
        .map(|file| file.meta_ref().clone())
        .collect()
}

async fn assert_compacted_state(
    engine: &MitoEngine,
    region_id: RegionId,
    source_files: &[FileMeta],
) {
    let region = engine.get_region(region_id).unwrap();
    let manifest = region.manifest_ctx.manifest().await;
    assert_eq!(manifest.files.len(), 1);
    for source in source_files {
        assert!(!manifest.files.contains_key(&source.file_id));
    }

    let current_files = current_file_metas(engine, region_id).await;
    assert_eq!(current_files.len(), 1);
    assert_eq!(
        manifest.files.keys().copied().collect::<HashSet<_>>(),
        current_files
            .iter()
            .map(|file| file.file_id)
            .collect::<HashSet<_>>()
    );
}

async fn assert_stale_artifact_caches_removed(engine: &MitoEngine, source_files: &[FileMeta]) {
    let cache_manager = engine.cache_manager();
    let write_cache = cache_manager
        .write_cache()
        .expect("race tests enable write cache");
    for source in source_files {
        let index_version = source
            .index_version()
            .map_or(0, |index_version| index_version + 1);
        assert!(
            !write_cache.file_cache().contains_key(&IndexKey::new(
                source.region_id,
                source.file_id,
                FileType::Puffin(index_version),
            )),
            "stale index artifact remains in write cache"
        );
    }
}

async fn assert_index_artifacts_exist(
    engine: &MitoEngine,
    region_id: RegionId,
    source_files: &[FileMeta],
) {
    let region = engine.get_region(region_id).unwrap();
    for source in source_files {
        let index_version = source
            .index_version()
            .map_or(0, |index_version| index_version + 1);
        let index_id = RegionIndexId::new(
            RegionFileId::new(source.region_id, source.file_id),
            index_version,
        );
        let path = location::index_file_path(
            region.access_layer.table_dir(),
            index_id,
            region.access_layer.path_type(),
        );
        assert!(
            region
                .access_layer
                .object_store()
                .exists(&path)
                .await
                .unwrap(),
            "stale index artifact was deleted outside FilePurger/GC: {path}"
        );
    }
}

async fn run_index_publication_compaction_race(phase: IndexPublicationPhase, gc_enabled: bool) {
    let prefix = format!("test_index_publication_{phase:?}_{gc_enabled}_");
    let mut env = TestEnv::with_prefix(&prefix).await;
    let mut config = async_build_mode_config(false);
    config.max_background_index_builds = 4;
    config.gc.enable = gc_enabled;
    config = config.enable_write_cache(
        env.data_home().join("write_cache").display().to_string(),
        ReadableSize::mb(32),
        None,
    );
    let gate = Arc::new(IndexPublicationGate::new(phase));
    let engine = Arc::new(
        env.create_engine_with(config, None, Some(gate.clone()), None)
            .await,
    );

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
        .insert_option("compaction.type", "twcs")
        .insert_option("compaction.twcs.trigger_file_num", "100")
        .build_with_index();
    let table_dir = request.table_dir.clone();
    let column_schemas = rows_schema(&request);
    engine
        .handle_request(region_id, RegionRequest::Create(request))
        .await
        .unwrap();
    let purger = format!("{:?}", engine.get_region(region_id).unwrap().file_purger);
    if gc_enabled {
        assert!(purger.contains("ObjectStoreFilePurger"), "{purger}");
    } else {
        assert!(purger.contains("LocalFilePurger"), "{purger}");
    }

    put_and_flush(&engine, region_id, &column_schemas, 0..10).await;
    put_and_flush(&engine, region_id, &column_schemas, 10..20).await;
    reopen_region(&engine, region_id, table_dir.clone(), true, HashMap::new()).await;
    let old_files = current_file_metas(&engine, region_id).await;
    assert_eq!(old_files.len(), 2);

    let engine_for_build = engine.clone();
    let build = tokio::spawn(async move {
        engine_for_build
            .handle_request(
                region_id,
                RegionRequest::BuildIndex(RegionBuildIndexRequest::default()),
            )
            .await
    });
    tokio::time::timeout(Duration::from_secs(10), gate.wait_entered(old_files.len()))
        .await
        .expect("index builds did not reach the publication gate");

    engine
        .handle_request(
            region_id,
            RegionRequest::Compact(RegionCompactRequest {
                options: compact_request::Options::StrictWindow(StrictWindow {
                    window_seconds: 60,
                }),
                parallelism: None,
                time_range: None,
            }),
        )
        .await
        .unwrap();
    assert_compacted_state(&engine, region_id, &old_files).await;

    gate.release(old_files.len());
    tokio::time::timeout(Duration::from_secs(10), build)
        .await
        .expect("build index request did not finish")
        .expect("build index task panicked")
        .unwrap();
    tokio::time::timeout(Duration::from_secs(10), gate.wait_stopped(old_files.len()))
        .await
        .expect("stale index builds were not consumed");
    assert_eq!(gate.finish_count.load(Ordering::Relaxed), 0);
    assert_eq!(gate.abort_count.load(Ordering::Relaxed), old_files.len());

    assert_compacted_state(&engine, region_id, &old_files).await;
    assert_stale_artifact_caches_removed(&engine, &old_files).await;
    if gc_enabled {
        // ObjectStoreFilePurger leaves remote deletion to reference-aware GC.
        assert_index_artifacts_exist(&engine, region_id, &old_files).await;
    }
    let before_reopen = scan_timestamps(&engine, region_id).await;
    assert_eq!(before_reopen.len(), 20);
    assert_eq!(
        before_reopen.iter().copied().collect::<HashSet<_>>().len(),
        20,
        "scan contains duplicate rows before reopen"
    );

    reopen_region(&engine, region_id, table_dir, true, HashMap::new()).await;
    assert_compacted_state(&engine, region_id, &old_files).await;
    let after_reopen = scan_timestamps(&engine, region_id).await;
    assert_eq!(after_reopen, before_reopen);
}

#[tokio::test]
async fn test_compaction_wins_before_index_manifest_commit() {
    for gc_enabled in [false, true] {
        run_index_publication_compaction_race(
            IndexPublicationPhase::BeforeManifestCommit,
            gc_enabled,
        )
        .await;
    }
}

#[tokio::test]
async fn test_compaction_wins_before_index_worker_apply() {
    for gc_enabled in [false, true] {
        run_index_publication_compaction_race(
            IndexPublicationPhase::AfterManifestCommit,
            gc_enabled,
        )
        .await;
    }
}

#[tokio::test]
async fn test_index_build_uses_physical_file_region_and_logical_manifest_region() {
    let mut env = TestEnv::with_prefix("test_cross_region_index_build_").await;
    let listener = Arc::new(IndexBuildListener::default());
    let config = async_build_mode_config(false).enable_write_cache(
        env.data_home().join("write_cache").display().to_string(),
        ReadableSize::mb(32),
        None,
    );
    let engine = Arc::new(
        env.create_engine_with(config, None, Some(listener.clone()), None)
            .await,
    );

    let source_region_id = RegionId::new(1, 1);
    let target_region_id = RegionId::new(1, 2);
    env.get_schema_metadata_manager()
        .register_region_table_info(
            source_region_id.table_id(),
            "test_table",
            "test_catalog",
            "test_schema",
            None,
            env.get_kv_backend(),
        )
        .await;

    let builder = CreateRequestBuilder::new();
    let source_request = builder.build_with_index();
    let column_schemas = rows_schema(&source_request);
    engine
        .handle_request(source_region_id, RegionRequest::Create(source_request))
        .await
        .unwrap();
    engine
        .handle_request(
            target_region_id,
            RegionRequest::Create(builder.build_with_index()),
        )
        .await
        .unwrap();

    put_and_flush(&engine, source_region_id, &column_schemas, 0..10).await;
    let source_files = current_file_metas(&engine, source_region_id).await;
    assert_eq!(source_files.len(), 1);
    assert_eq!(source_files[0].region_id, source_region_id);

    engine
        .edit_region(
            target_region_id,
            RegionEdit {
                files_to_add: source_files.clone(),
                files_to_remove: Vec::new(),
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
    engine
        .handle_request(
            target_region_id,
            RegionRequest::BuildIndex(RegionBuildIndexRequest::default()),
        )
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(10), listener.wait_finish(1))
        .await
        .expect("cross-region index build did not apply to the logical region");

    let target_files = current_file_metas(&engine, target_region_id).await;
    assert_eq!(target_files.len(), 1);
    assert_eq!(target_files[0].region_id, source_region_id);
    assert!(target_files[0].exists_index());
    let scanner = engine
        .scanner(target_region_id, ScanRequest::default())
        .await
        .unwrap();
    assert_eq!(
        num_of_index_files(&engine, &scanner, target_region_id).await,
        1
    );
    assert_eq!(
        engine
            .get_region(target_region_id)
            .unwrap()
            .manifest_ctx
            .manifest()
            .await
            .files
            .get(&target_files[0].file_id)
            .map(AsRef::as_ref),
        Some(&target_files[0])
    );
    assert!(!current_file_metas(&engine, source_region_id).await[0].exists_index());
}

#[tokio::test]
async fn test_index_build_type_flush() {
    let mut env = TestEnv::with_prefix("test_index_build_type_flush_").await;
    let listener = Arc::new(IndexBuildListener::default());
    let engine = env
        .create_engine_with(
            async_build_mode_config(true),
            None,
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

    let request = CreateRequestBuilder::new().build_with_index();

    let column_schemas = rows_schema(&request);
    engine
        .handle_request(region_id, RegionRequest::Create(request))
        .await
        .unwrap();

    let rows = Rows {
        schema: column_schemas.clone(),
        rows: build_rows(0, 2),
    };
    put_rows(&engine, region_id, rows).await;

    // Before first flush is finished, index file and data file should not exist.
    let scanner = engine
        .scanner(region_id, ScanRequest::default())
        .await
        .unwrap();
    assert_eq!(scanner.num_memtables(), 1);
    assert_eq!(scanner.num_files(), 0);
    assert_eq!(num_of_index_files(&engine, &scanner, region_id).await, 0);

    flush_region(&engine, region_id, None).await;

    // When first flush is just finished, index file should not exist.
    let scanner = engine
        .scanner(region_id, ScanRequest::default())
        .await
        .unwrap();
    assert_eq!(scanner.num_memtables(), 0);
    assert_eq!(scanner.num_files(), 1);
    assert_eq!(num_of_index_files(&engine, &scanner, region_id).await, 0);

    let rows = Rows {
        schema: column_schemas.clone(),
        rows: build_rows(2, 4),
    };
    put_rows(&engine, region_id, rows).await;

    flush_region(&engine, region_id, None).await;

    // After 2 index build task are finished, 2 index files should exist.
    listener.wait_finish(2).await;
    let scanner = engine
        .scanner(region_id, ScanRequest::default())
        .await
        .unwrap();
    assert_eq!(num_of_index_files(&engine, &scanner, region_id).await, 2);
}

#[tokio::test]
async fn test_index_build_type_compact() {
    common_telemetry::init_default_ut_logging();

    let mut env = TestEnv::with_prefix("test_index_build_type_compact_").await;
    let listener = Arc::new(IndexBuildListener::default());
    let engine = env
        .create_engine_with(
            async_build_mode_config(true),
            None,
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

    let request = CreateRequestBuilder::new()
        .insert_option("compaction.type", "twcs")
        .insert_option("compaction.twcs.trigger_file_num", "4")
        .build_with_index();

    let column_schemas = rows_schema(&request);
    engine
        .handle_request(region_id, RegionRequest::Create(request))
        .await
        .unwrap();

    put_and_flush(&engine, region_id, &column_schemas, 10..20).await;
    put_and_flush(&engine, region_id, &column_schemas, 20..30).await;
    put_and_flush(&engine, region_id, &column_schemas, 35..45).await;

    common_telemetry::info!("After flush 3 files");

    // all index build tasks begin means flush tasks are all finished.
    listener.wait_begin(3).await;
    // Before compaction is triggered, files should be 4.
    let scanner = engine
        .scanner(region_id, ScanRequest::default())
        .await
        .unwrap();
    assert_eq!(scanner.num_files(), 3);
    assert!(num_of_index_files(&engine, &scanner, region_id).await <= 3);

    common_telemetry::info!("Checked 3 files, start compact");

    put_and_flush(&engine, region_id, &column_schemas, 45..50).await;

    listener.wait_begin(5).await; // 4 flush + 1 compaction begin

    // Wait a while to make sure index build tasks are finished.
    listener.wait_stop(5).await; // 4 flush + 1 compaction = some abort + some finish

    common_telemetry::info!("All stopped");

    let scanner = engine
        .scanner(region_id, ScanRequest::default())
        .await
        .unwrap();
    assert_eq!(scanner.num_files(), 1);
    // Index files should be built.
    assert_eq!(num_of_index_files(&engine, &scanner, region_id).await, 1);
}

/// This fixture fits in one Parquet footer prefetch. Column chunks begin after PAR1.
struct FooterCountingReader {
    inner: mock::oio::Reader,
    reads: Arc<AtomicUsize>,
}

impl mock::oio::Read for FooterCountingReader {
    async fn open(
        &self,
        range: mock::BytesRange,
    ) -> mock::Result<(mock::RpRead, Box<dyn mock::oio::ReadStreamDyn>)> {
        if range.offset() == 0 {
            self.reads.fetch_add(1, Ordering::Relaxed);
        }
        self.inner.open(range).await
    }

    async fn read(&self, range: mock::BytesRange) -> mock::Result<(mock::RpRead, mock::Buffer)> {
        if range.offset() == 0 {
            self.reads.fetch_add(1, Ordering::Relaxed);
        }
        self.inner.read(range).await
    }
}

#[rstest::rstest]
#[case::manual(true, false)]
#[case::schema_change(false, false)]
#[case::manual_missing_path_index(true, true)]
#[tokio::test]
async fn test_rebuild_preserves_materialized_json_indexes(
    #[case] manual: bool,
    #[case] missing_path_index: bool,
) {
    use crate::sst::index::{bloom_filter, fulltext_index, inverted_index};
    use api::helper::encode_json_value;
    use api::v1::{helper::row, value::ValueData};
    use datatypes::extension::json::{Json2ExtensionType, JsonMetadata};
    use datatypes::json::{JsonSettings, JsonTypeHint, value::JsonValue};
    use datatypes::types::json_type::{JsonNativeType, JsonObjectType};
    use index::inverted_index::format::reader::{InvertedIndexBlobReader, InvertedIndexReader};
    use index::target::IndexTarget;

    let footer_reads = Arc::new(AtomicUsize::new(0));
    let reads = footer_reads.clone();
    let mock = mock::MockLayerBuilder::default()
        .reader_factory(Arc::new(move |path, _, reader| {
            if path.ends_with(".parquet") {
                return Box::new(FooterCountingReader {
                    inner: reader,
                    reads: reads.clone(),
                });
            }
            reader
        }))
        .build()
        .unwrap();
    let mut env = TestEnv::new().await.with_mock_layer(mock);
    let listener = Arc::new(IndexBuildListener::default());
    let mut config = async_build_mode_config(true);
    if missing_path_index {
        config.inverted_index.create_on_flush = Mode::Disable;
    }
    let engine = env
        .create_engine_with(config, None, Some(listener.clone()), None)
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

    let mut request = CreateRequestBuilder::new()
        .field_datatype(ConcreteDataType::json2(JsonNativeType::Object(
            JsonObjectType::new(),
        )))
        .insert_option("append_mode", "true")
        .insert_option("memtable.type", "bulk")
        .build();
    let hint = |name: &str| JsonTypeHint {
        path: vec![name.into()],
        data_type: ConcreteDataType::string_datatype(),
        inverted_index: true,
        skipping_index: Some(SkippingIndexOptions::default()),
        fulltext_index: Some(FulltextOptions {
            enable: true,
            ..Default::default()
        }),
    };
    let extension = |hints| {
        Json2ExtensionType::new(Arc::new(JsonMetadata::new(
            JsonSettings::try_new(hints, Some(0)).unwrap(),
        )))
    };
    let mut original_hints = vec![hint("message")];
    if !missing_path_index {
        // All paths are materialized, including one without any historical indexes.
        let mut changed_options = hint("changed_options");
        changed_options.inverted_index = false;
        changed_options.skipping_index = None;
        changed_options.fulltext_index = None;
        let mut number = hint("number");
        number.data_type = ConcreteDataType::int64_datatype();
        number.fulltext_index = None;
        original_hints.extend([hint("changed_type"), changed_options, number]);
    }
    request.column_metadatas[1]
        .column_schema
        .with_extension_type(&extension(original_hints));
    let column_id = request.column_metadatas[1].column_id;
    let mut columns = request.column_metadatas.clone();
    let schema = rows_schema(&request);
    engine
        .handle_request(region_id, RegionRequest::Create(request))
        .await
        .unwrap();
    let json = serde_json::json!({"message":"hello","extra":"in remainder","changed_type":"42","changed_options":"test","number":42});
    put_rows(
        &engine,
        region_id,
        Rows {
            schema,
            rows: vec![row(vec![
                ValueData::StringValue("tag".into()),
                ValueData::JsonValue(encode_json_value(JsonValue::from(json))),
                ValueData::TimestampMillisecondValue(1),
            ])],
        },
    )
    .await;
    flush_region(&engine, region_id, None).await;
    tokio::time::timeout(Duration::from_secs(10), listener.wait_finish(1))
        .await
        .unwrap();
    let before = current_file_metas(&engine, region_id).await.remove(0);
    let path_index = before
        .indexes
        .iter()
        .find(|idx| idx.json_path.as_ref() == Some(&hint("message").path))
        .unwrap();
    if missing_path_index {
        assert_eq!(before.indexes.len(), 1);
        assert_eq!(path_index.created_indexes.len(), 2);
        assert!(
            !path_index
                .created_indexes
                .contains(&IndexType::InvertedIndex)
        );
    } else {
        assert_eq!(path_index.created_indexes.len(), 3);
    }

    // The new hint refers to data in the remainder of the original SST.
    let mut changed_type = hint("changed_type");
    changed_type.data_type = ConcreteDataType::int64_datatype();
    changed_type.fulltext_index = None;
    let mut changed_options = hint("changed_options");
    changed_options
        .fulltext_index
        .as_mut()
        .unwrap()
        .case_sensitive = true;
    columns[1]
        .column_schema
        .with_extension_type(&extension(vec![
            hint("message"),
            hint("extra"),
            changed_type,
            changed_options,
            hint("number"),
        ]));
    if manual && !missing_path_index {
        columns[0].column_schema.set_inverted_index(true);
    }
    let sync_columns = RegionAlterRequest {
        kind: AlterKind::SyncColumns {
            column_metadatas: columns,
        },
    };
    if !missing_path_index {
        engine
            .handle_request(region_id, RegionRequest::Alter(sync_columns.clone()))
            .await
            .unwrap();
    }
    footer_reads.store(0, Ordering::Relaxed);
    if manual {
        engine
            .handle_request(
                region_id,
                RegionRequest::BuildIndex(RegionBuildIndexRequest::default()),
            )
            .await
            .unwrap();
    } else {
        engine
            .handle_request(
                region_id,
                RegionRequest::Alter(RegionAlterRequest {
                    kind: AlterKind::SetIndexes {
                        options: vec![SetIndexOption::Inverted {
                            column_name: "tag_0".into(),
                        }],
                    },
                }),
            )
            .await
            .unwrap();
    }
    tokio::time::timeout(Duration::from_secs(10), listener.wait_finish(2))
        .await
        .unwrap();
    if manual {
        assert_eq!(footer_reads.load(Ordering::Relaxed), 1);
    }
    let after = current_file_metas(&engine, region_id).await.remove(0);
    assert_eq!(before.file_id, after.file_id);
    assert!(after.index_version > before.index_version);
    let rebuilt = after
        .indexes
        .iter()
        .find(|idx| idx.json_path == path_index.json_path)
        .unwrap();
    assert_eq!(rebuilt.created_indexes.len(), 3);
    assert_eq!(
        after
            .indexes
            .iter()
            .filter(|idx| idx.json_path.is_some())
            .count(),
        if missing_path_index { 1 } else { 4 }
    );

    let manager = engine
        .get_region(region_id)
        .unwrap()
        .access_layer
        .build_puffin_manager();
    let reader = manager.reader(&after.index_id()).await.unwrap();
    let inverted = reader
        .blob(inverted_index::INDEX_BLOB_TYPE)
        .await
        .unwrap()
        .reader()
        .await
        .unwrap();
    let inverted_reader = InvertedIndexBlobReader::new(inverted);
    let meta = inverted_reader.metadata(None).await.unwrap();
    if !missing_path_index {
        // The current hint is BIGINT, but the SST stores "42" as a string.
        let target = IndexTarget::new_json_path(column_id, vec!["changed_type".into()]).unwrap();
        let path_meta = &meta.metas[&target.encode()];
        let fst = inverted_reader
            .fst(
                path_meta.base_offset + u64::from(path_meta.relative_fst_offset),
                path_meta.fst_size,
                None,
            )
            .await
            .unwrap();
        let mut key = Vec::new();
        mito_codec::index::IndexValueCodec::encode_nonnull_value(
            datatypes::value::ValueRef::String("42"),
            &mito_codec::row_converter::SortField::new(ConcreteDataType::string_datatype()),
            &mut key,
        )
        .unwrap();
        assert!(fst.get(&key).is_some());
    }
    for (name, indexed, fulltext) in [
        ("message", true, true),
        ("extra", false, false),
        ("changed_type", !missing_path_index, false),
        ("number", !missing_path_index, false),
        ("changed_options", !missing_path_index, !missing_path_index),
    ] {
        let key = IndexTarget::new_json_path(column_id, vec![name.into()])
            .unwrap()
            .encode();
        assert_eq!(meta.metas.contains_key(&key), indexed, "{name}");
        for (prefix, present) in [
            (bloom_filter::INDEX_BLOB_TYPE, indexed),
            (fulltext_index::INDEX_BLOB_TYPE_BLOOM, fulltext),
        ] {
            assert_eq!(
                reader.blob(&format!("{prefix}-{key}")).await.is_ok(),
                present,
                "{prefix}-{key}"
            );
        }
    }

    if missing_path_index {
        // All configured targets are now covered. The manifest alone suffices.
        engine
            .handle_request(
                region_id,
                RegionRequest::BuildIndex(RegionBuildIndexRequest::default()),
            )
            .await
            .unwrap();
        assert_listener_counts(&listener, 2, 2);
        engine
            .handle_request(region_id, RegionRequest::Alter(sync_columns))
            .await
            .unwrap();
        // The remaining hints cannot be built from this SST. Repeating the
        // request must succeed without publishing another Puffin generation.
        footer_reads.store(0, Ordering::Relaxed);
        engine
            .handle_request(
                region_id,
                RegionRequest::BuildIndex(RegionBuildIndexRequest::default()),
            )
            .await
            .unwrap();
        assert_eq!(footer_reads.load(Ordering::Relaxed), 1);
        let repeated = current_file_metas(&engine, region_id).await.remove(0);
        assert_eq!(repeated.index_version, after.index_version);
        assert_eq!(repeated.json_path_index_skips.len(), 4);
    } else {
        assert!(
            after
                .json_path_index_skips
                .iter()
                .any(|skip| skip.column_id == column_id
                    && skip.path == ["number"]
                    && skip.index_type == Some(IndexType::FulltextIndex))
        );
    }
    footer_reads.store(0, Ordering::Relaxed);
    engine
        .handle_request(
            region_id,
            RegionRequest::BuildIndex(RegionBuildIndexRequest::default()),
        )
        .await
        .unwrap();
    assert_eq!(footer_reads.load(Ordering::Relaxed), 0);
}

#[tokio::test]
async fn test_json_path_flush_retry_indexes_physical_string_after_hint_change() {
    use api::helper::encode_json_value;
    use api::v1::{helper::row, value::ValueData};
    use datatypes::extension::json::{Json2ExtensionType, JsonMetadata};
    use datatypes::json::{JsonSettings, JsonTypeHint, value::JsonValue};
    use datatypes::types::json_type::JsonNativeType;

    let mut env = TestEnv::new().await;
    let gate = Arc::new(IndexPublicationGate::new(
        IndexPublicationPhase::BeforeManifestCommit,
    ));
    let engine = env
        .create_engine_with(
            async_build_mode_config(true),
            None,
            Some(gate.clone()),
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

    let mut request = CreateRequestBuilder::new()
        .field_datatype(ConcreteDataType::json2(JsonNativeType::object()))
        .insert_option("append_mode", "true")
        .insert_option("memtable.type", "bulk")
        .build();
    let extension = |data_type| {
        let settings = JsonSettings::try_new(
            vec![JsonTypeHint {
                path: vec!["value".into()],
                data_type,
                inverted_index: true,
                skipping_index: None,
                fulltext_index: None,
            }],
            Some(0),
        )
        .unwrap();
        Json2ExtensionType::new(Arc::new(JsonMetadata::new(settings)))
    };
    request.column_metadatas[1]
        .column_schema
        .with_extension_type(&extension(ConcreteDataType::string_datatype()));
    let schema = rows_schema(&request);
    let mut columns = request.column_metadatas.clone();
    engine
        .handle_request(region_id, RegionRequest::Create(request))
        .await
        .unwrap();
    let rows = vec![row(vec![
        ValueData::StringValue("tag".into()),
        ValueData::JsonValue(encode_json_value(JsonValue::from(
            serde_json::json!({"value":"hello"}),
        ))),
        ValueData::TimestampMillisecondValue(1),
    ])];
    put_rows(&engine, region_id, Rows { schema, rows }).await;
    flush_region(&engine, region_id, None).await;
    tokio::time::timeout(Duration::from_secs(10), gate.wait_entered(1))
        .await
        .unwrap();
    let initial = current_file_metas(&engine, region_id).await.remove(0);
    assert!(!initial.exists_index());
    columns[1]
        .column_schema
        .with_extension_type(&extension(ConcreteDataType::int64_datatype()));
    engine
        .handle_request(
            region_id,
            RegionRequest::Alter(RegionAlterRequest {
                kind: AlterKind::SyncColumns {
                    column_metadatas: columns,
                },
            }),
        )
        .await
        .unwrap();

    gate.release(2);
    tokio::time::timeout(Duration::from_secs(10), gate.wait_finished(1))
        .await
        .unwrap();
    assert_eq!(gate.abort_count.load(Ordering::Relaxed), 1);
    let published = current_file_metas(&engine, region_id).await.remove(0);
    assert!(published.json_path_index_skips.is_empty());
    assert!(
        published.indexes.iter().any(
            |entry| entry.json_path.as_deref() == Some(&["value".into()])
                && entry.created_indexes.contains(&IndexType::InvertedIndex)
        )
    );
}

#[tokio::test]
async fn test_rebuilt_indexes_distinguish_nested_and_dotted_json_keys() {
    use api::helper::encode_json_value;
    use api::v1::{helper::row, value::ValueData};
    use common_function::scalars::json::json_get::JsonGetWithType;
    use common_function::scalars::udf::create_udf;
    use datatypes::extension::json::{Json2ExtensionType, JsonMetadata};
    use datatypes::json::{JsonSettings, JsonTypeHint, value::JsonValue};
    use datatypes::schema::{FulltextAnalyzer, FulltextBackend};
    use datatypes::types::json_type::JsonNativeType;

    let mut env = TestEnv::new().await;
    let engine = env.create_engine(MitoConfig::default()).await;
    let region_id = RegionId::new(1, 1);
    let mut request = CreateRequestBuilder::new()
        .field_datatype(ConcreteDataType::json2(JsonNativeType::object()))
        .insert_option("append_mode", "true")
        .insert_option("memtable.type", "bulk")
        .insert_option("index.inverted_index.segment_row_count", "1")
        .build();
    let paths = [vec!["a".into(), "b".into()], vec!["a.b".into()]];
    let extension = |nested_analyzer: FulltextAnalyzer| {
        let hints = paths
            .iter()
            .zip([nested_analyzer, FulltextAnalyzer::English])
            .map(|(path, analyzer)| JsonTypeHint {
                path: path.clone(),
                data_type: ConcreteDataType::string_datatype(),
                inverted_index: true,
                skipping_index: None,
                fulltext_index: Some(FulltextOptions {
                    enable: true,
                    backend: FulltextBackend::Tantivy,
                    analyzer,
                    ..Default::default()
                }),
            })
            .collect();
        Json2ExtensionType::new(Arc::new(JsonMetadata::new(
            JsonSettings::try_new(hints, Some(0)).unwrap(),
        )))
    };
    request.column_metadatas[1]
        .column_schema
        .with_extension_type(&extension(FulltextAnalyzer::English));
    let schema = rows_schema(&request);
    let mut columns = request.column_metadatas.clone();
    engine
        .handle_request(region_id, RegionRequest::Create(request))
        .await
        .unwrap();
    let rows = [
        (1, serde_json::json!({"a": {"b": "hit"}, "a.b": "miss"})),
        (2, serde_json::json!({"a": {"b": "miss"}, "a.b": "hit"})),
    ]
    .into_iter()
    .map(|(ts, json)| {
        row(vec![
            ValueData::StringValue("tag".into()),
            ValueData::JsonValue(encode_json_value(JsonValue::from(json))),
            ValueData::TimestampMillisecondValue(ts),
        ])
    })
    .collect();
    put_rows(&engine, region_id, Rows { schema, rows }).await;
    flush_region(&engine, region_id, None).await;
    let region = engine.get_region(region_id).unwrap();
    let source_metadata = region.version().metadata.clone();
    let before = current_file_metas(&engine, region_id).await.remove(0);
    for path in &paths {
        assert!(
            before
                .indexes
                .iter()
                .any(|idx| idx.json_path.as_ref() == Some(path)
                    && idx.created_indexes.contains(&IndexType::FulltextIndex))
        );
    }

    columns[1]
        .column_schema
        .with_extension_type(&extension(FulltextAnalyzer::Chinese));
    engine
        .handle_request(
            region_id,
            RegionRequest::Alter(RegionAlterRequest {
                kind: AlterKind::SyncColumns {
                    column_metadatas: columns.clone(),
                },
            }),
        )
        .await
        .unwrap();
    engine
        .handle_request(
            region_id,
            RegionRequest::BuildIndex(RegionBuildIndexRequest::default()),
        )
        .await
        .unwrap();
    assert_eq!(
        current_file_metas(&engine, region_id).await[0].index_version,
        before.index_version
    );

    columns[0].column_schema.set_inverted_index(true);
    engine
        .handle_request(
            region_id,
            RegionRequest::Alter(RegionAlterRequest {
                kind: AlterKind::SyncColumns {
                    column_metadatas: columns,
                },
            }),
        )
        .await
        .unwrap();
    engine
        .handle_request(
            region_id,
            RegionRequest::BuildIndex(RegionBuildIndexRequest::default()),
        )
        .await
        .unwrap();
    let after = current_file_metas(&engine, region_id).await.remove(0);
    assert_eq!(after.file_id, before.file_id);
    assert!(after.index_version > before.index_version);
    let full_scan = RecordBatches::try_collect(
        engine
            .scan_to_stream(region_id, ScanRequest::default())
            .await
            .unwrap(),
    )
    .await
    .unwrap();
    let full_scan = datafusion::prelude::SessionContext::new()
        .read_batches(
            full_scan
                .into_iter()
                .map(|batch| batch.into_df_record_batch()),
        )
        .unwrap();
    let json_get = create_udf(Arc::new(JsonGetWithType::default()));
    for (path, expression, expected_ts) in [(&paths[0], "$.a.b", 1), (&paths[1], r#"$."a.b""#, 2)] {
        let entry = after
            .indexes
            .iter()
            .find(|idx| idx.json_path.as_ref() == Some(path))
            .unwrap();
        assert!(entry.created_indexes.contains(&IndexType::InvertedIndex));
        assert!(entry.created_indexes.contains(&IndexType::FulltextIndex));
        let filter = json_get
            .call(vec![col("field_0"), lit(expression)])
            .eq(lit("hit"));
        let applier =
            crate::sst::index::inverted_index::applier::builder::InvertedIndexApplierBuilder::new(
                region.access_layer.table_dir().to_string(),
                region.access_layer.path_type(),
                region.access_layer.object_store().clone(),
                &region.version().metadata,
                Default::default(),
                region.access_layer.puffin_manager_factory().clone(),
            )
            .build(std::slice::from_ref(&filter))
            .unwrap()
            .unwrap();
        let plan = applier.plan_for_sst(&source_metadata).unwrap().unwrap();
        let hits = applier
            .apply(
                after.index_id(),
                Some(after.index_file_size),
                &plan.index_applier,
                None,
            )
            .await
            .unwrap();
        assert_eq!(hits.segment_row_count, 1);
        assert_eq!(
            hits.matched_segment_ids.iter_ones().collect::<Vec<_>>(),
            [(expected_ts - 1) as usize]
        );
        let filtered = full_scan
            .clone()
            .filter(filter)
            .unwrap()
            .collect()
            .await
            .unwrap();
        let mut timestamps = Vec::new();
        for batch in filtered {
            let ts = batch
                .column_by_name("ts")
                .unwrap()
                .as_primitive::<TimestampMillisecondType>();
            timestamps.extend(ts.values().iter().copied());
        }
        assert_eq!(timestamps, [expected_ts], "{expression}");
    }
}

#[tokio::test]
async fn test_index_build_type_schema_change() {
    let mut env = TestEnv::with_prefix("test_index_build_type_schema_change_").await;
    let listener = Arc::new(IndexBuildListener::default());
    let engine = env
        .create_engine_with(
            async_build_mode_config(true),
            None,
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

    // Create a region without index.
    let request = CreateRequestBuilder::new().build();
    let table_dir = request.table_dir.clone();
    let column_schemas = rows_schema(&request);
    engine
        .handle_request(region_id, RegionRequest::Create(request))
        .await
        .unwrap();

    // Flush and make sure there is no index file.
    put_and_flush(&engine, region_id, &column_schemas, 10..20).await;
    reopen_region(&engine, region_id, table_dir, true, HashMap::new()).await;

    let scanner = engine
        .scanner(region_id, ScanRequest::default())
        .await
        .unwrap();
    assert_eq!(scanner.num_files(), 1);
    assert_eq!(num_of_index_files(&engine, &scanner, region_id).await, 0);

    // Set Index and make sure index file is built without flush or compaction.
    let set_index_request = RegionAlterRequest {
        kind: AlterKind::SetIndexes {
            options: vec![SetIndexOption::Inverted {
                column_name: "tag_0".to_string(),
            }],
        },
    };
    engine
        .handle_request(region_id, RegionRequest::Alter(set_index_request))
        .await
        .unwrap();
    listener.wait_finish(1).await;
    let scanner = engine
        .scanner(region_id, ScanRequest::default())
        .await
        .unwrap();
    assert_eq!(scanner.num_files(), 1);
    assert_eq!(num_of_index_files(&engine, &scanner, region_id).await, 1);
}

/// Tests that a schema change (ALTER SetIndexes) triggers index rebuild
/// for all pre-existing SST files, not just one.  Covers the scenario
/// where multiple SSTs were flushed before the index was defined:
/// 1. Create region without index, flush 3 files.
/// 2. Reopen while flush-triggered no-index builds may still be stopping.
/// 3. Verify 3 SST files and 0 index files.
/// 4. ALTER SetIndexes — triggers rebuild of all 3 inconsistent SSTs.
/// 5. Wait for 3 finishes, then verify 3 SST files + 3 index files.
#[tokio::test]
async fn test_index_build_type_schema_change_multiple_files() {
    let mut env = TestEnv::with_prefix("test_index_build_type_schema_change_multiple_files_").await;
    let listener = Arc::new(IndexBuildListener::default());
    let engine = env
        .create_engine_with(
            async_build_mode_config(true),
            None,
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

    // Create a region without index.
    let request = CreateRequestBuilder::new().build();
    let table_dir = request.table_dir.clone();
    let column_schemas = rows_schema(&request);
    engine
        .handle_request(region_id, RegionRequest::Create(request))
        .await
        .unwrap();

    // Flush 3 SST files without any index defined.
    put_and_flush(&engine, region_id, &column_schemas, 10..20).await;
    put_and_flush(&engine, region_id, &column_schemas, 20..30).await;
    put_and_flush(&engine, region_id, &column_schemas, 30..40).await;

    // Async flush still schedules index builds for flushed SSTs. Since this
    // region has no index metadata yet, those builds are no-ops; if they already
    // stopped, reopening is harmless. Otherwise the subsequent ALTER rebuilds
    // wait behind their active leases.
    reopen_region(&engine, region_id, table_dir, true, HashMap::new()).await;

    let scanner = engine
        .scanner(region_id, ScanRequest::default())
        .await
        .unwrap();
    assert_eq!(scanner.num_files(), 3);
    assert_eq!(num_of_index_files(&engine, &scanner, region_id).await, 0);

    // Set Index via ALTER — triggers schema-change rebuild of all 3 SSTs.
    let set_index_request = RegionAlterRequest {
        kind: AlterKind::SetIndexes {
            options: vec![SetIndexOption::Inverted {
                column_name: "tag_0".to_string(),
            }],
        },
    };
    engine
        .handle_request(region_id, RegionRequest::Alter(set_index_request))
        .await
        .unwrap();

    // Wait for all 3 schema-change rebuilds to finish.
    tokio::time::timeout(std::time::Duration::from_secs(5), listener.wait_finish(3))
        .await
        .unwrap();
    assert_eq!(listener.finish_count(), 3);

    // Verify all 3 SST files now have corresponding index files.
    let scanner = engine
        .scanner(region_id, ScanRequest::default())
        .await
        .unwrap();
    assert_eq!(scanner.num_files(), 3);
    assert_eq!(num_of_index_files(&engine, &scanner, region_id).await, 3);
}

#[tokio::test]
async fn test_consecutive_schema_changes_publish_latest_index_generation() {
    let mut env = TestEnv::with_prefix("test_consecutive_schema_change_index_builds_").await;
    let mut config = async_build_mode_config(false);
    config.max_background_index_builds = 2;
    let gate = Arc::new(IndexPublicationGate::new(
        IndexPublicationPhase::BeforeManifestCommit,
    ));
    let engine = Arc::new(
        env.create_engine_with(config, None, Some(gate.clone()), None)
            .await,
    );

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
    let table_dir = request.table_dir.clone();
    let column_schemas = rows_schema(&request);
    engine
        .handle_request(region_id, RegionRequest::Create(request))
        .await
        .unwrap();
    put_and_flush(&engine, region_id, &column_schemas, 0..20).await;

    let set_index = |option| {
        RegionRequest::Alter(RegionAlterRequest {
            kind: AlterKind::SetIndexes {
                options: vec![option],
            },
        })
    };

    engine
        .handle_request(
            region_id,
            set_index(SetIndexOption::Inverted {
                column_name: "tag_0".to_string(),
            }),
        )
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(10), gate.wait_entered(1))
        .await
        .expect("first schema generation did not reach manifest publication");

    engine
        .handle_request(
            region_id,
            set_index(SetIndexOption::Inverted {
                column_name: "field_0".to_string(),
            }),
        )
        .await
        .unwrap();
    engine
        .handle_request(
            region_id,
            set_index(SetIndexOption::Skipping {
                column_name: "field_0".to_string(),
                options: SkippingIndexOptions::new_unchecked(
                    1024,
                    0.01,
                    SkippingIndexType::BloomFilter,
                ),
            }),
        )
        .await
        .unwrap();

    tokio::time::timeout(Duration::from_secs(10), gate.wait_stopped(1))
        .await
        .expect("superseded schema-change build was not coalesced");
    assert_eq!(
        gate.entered.load(Ordering::Relaxed),
        1,
        "the same SST was built concurrently"
    );
    gate.release(1);

    tokio::time::timeout(Duration::from_secs(10), gate.wait_entered(2))
        .await
        .expect("latest schema generation was not scheduled");
    gate.release(1);
    tokio::time::timeout(Duration::from_secs(10), gate.wait_finished(1))
        .await
        .expect("latest schema generation was not published");

    assert_eq!(gate.finish_count.load(Ordering::Relaxed), 1);

    let region = engine.get_region(region_id).unwrap();
    let version = region.version();
    let files = current_file_metas(&engine, region_id).await;
    assert_eq!(files.len(), 1);
    assert!(
        files[0].is_index_consistent_with_region(
            &version.metadata.column_metadatas,
            &version.options.index_options,
        ),
        "the published index must match the latest schema generation, file: {:?}, metadata: {:?}",
        files[0],
        version.metadata
    );
    assert_eq!(
        region.manifest_ctx.manifest().await.metadata.schema_version,
        version.metadata.schema_version
    );
    let scanner = engine
        .scanner(region_id, ScanRequest::default())
        .await
        .unwrap();
    assert_eq!(num_of_index_files(&engine, &scanner, region_id).await, 1);

    reopen_region(&engine, region_id, table_dir, true, HashMap::new()).await;
    let reopened = engine.get_region(region_id).unwrap();
    let reopened_files = current_file_metas(&engine, region_id).await;
    assert_eq!(reopened_files.len(), 1);
    assert!(reopened_files[0].is_index_consistent_with_region(
        &reopened.version().metadata.column_metadatas,
        &reopened.version().options.index_options,
    ));
}

#[rstest::rstest]
#[case(IndexBuildType::Flush)]
#[case(IndexBuildType::Compact)]
#[tokio::test]
async fn test_unrelated_schema_change_retries_background_index_without_provider(
    #[case] build_type: IndexBuildType,
) {
    let mut env =
        TestEnv::with_prefix("test_unrelated_schema_change_retries_stale_index_build_").await;
    let gate = Arc::new(IndexPublicationGate::new(
        IndexPublicationPhase::BeforeManifestCommit,
    ));
    let plugins = Plugins::new();
    plugins.insert::<IndexKindProviderRef>(Arc::new(RebuildSketchProvider::default()));
    let mut setup_config = async_build_mode_config(false);
    setup_config.index.build_mode = IndexBuildMode::Sync;
    let setup_engine = env.create_engine_with_plugins(setup_config, plugins).await;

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

    let mut request = CreateRequestBuilder::new()
        .insert_option("compaction.type", "twcs")
        .insert_option("compaction.twcs.trigger_file_num", "4")
        .build_with_index();
    request.column_metadatas[0]
        .column_schema
        .mut_metadata()
        .insert(
            datatypes::schema::HLL_KEY.into(),
            r#"{"precision":10}"#.into(),
        );
    let table_dir = request.table_dir.clone();
    let options = request.options.clone();
    let column_schemas = rows_schema(&request);
    setup_engine
        .handle_request(region_id, RegionRequest::Create(request))
        .await
        .unwrap();
    if build_type == IndexBuildType::Compact {
        put_and_flush(&setup_engine, region_id, &column_schemas, 0..10).await;
        put_and_flush(&setup_engine, region_id, &column_schemas, 10..20).await;
    }
    setup_engine.stop().await.unwrap();
    drop(setup_engine);
    env.log_store = None;
    let engine = Arc::new(
        env.create_engine_with(
            async_build_mode_config(build_type == IndexBuildType::Flush),
            None,
            Some(gate.clone()),
            None,
        )
        .await,
    );
    reopen_region(&engine, region_id, table_dir, true, options).await;
    if build_type == IndexBuildType::Flush {
        put_and_flush(&engine, region_id, &column_schemas, 0..20).await;
    } else {
        engine
            .handle_request(
                region_id,
                RegionRequest::Compact(RegionCompactRequest {
                    options: compact_request::Options::StrictWindow(StrictWindow {
                        window_seconds: 3600,
                    }),
                    ..Default::default()
                }),
            )
            .await
            .unwrap();
    }
    tokio::time::timeout(Duration::from_secs(10), gate.wait_entered(1))
        .await
        .expect("background index build did not reach manifest publication");

    engine
        .handle_request(
            region_id,
            RegionRequest::Alter(RegionAlterRequest {
                kind: AlterKind::AddColumns {
                    columns: vec![AddColumn {
                        column_metadata: ColumnMetadata {
                            column_schema: ColumnSchema::new(
                                "field_1",
                                ConcreteDataType::float64_datatype(),
                                true,
                            ),
                            semantic_type: SemanticType::Field,
                            column_id: 3,
                        },
                        location: None,
                    }],
                },
            }),
        )
        .await
        .unwrap();

    gate.release(1);
    tokio::time::timeout(Duration::from_secs(10), gate.wait_entered(2))
        .await
        .expect("stale background index build was not retried");
    gate.release(1);
    tokio::time::timeout(Duration::from_secs(10), gate.wait_stopped(2))
        .await
        .expect("retried index build did not stop");

    assert_eq!(gate.abort_count.load(Ordering::Relaxed), 1);
    assert_eq!(gate.finish_count.load(Ordering::Relaxed), 1);

    let region = engine.get_region(region_id).unwrap();
    let files = current_file_metas(&engine, region_id).await;
    assert_eq!(files.len(), 1);
    let version = region.version();
    assert!(files[0].is_index_consistent_with_region(
        &version.metadata.column_metadatas,
        &version.options.index_options,
    ));
    let scanner = engine
        .scanner(region_id, ScanRequest::default())
        .await
        .unwrap();
    assert_eq!(num_of_index_files(&engine, &scanner, region_id).await, 1);
    assert_eq!(
        files[0].available_indexes.as_slice(),
        &[IndexType::InvertedIndex]
    );
    engine.stop().await.unwrap();
}

#[tokio::test]
async fn test_manual_build_waits_for_committed_publication_to_apply() {
    let mut env =
        TestEnv::with_prefix("test_manual_build_waits_for_committed_publication_to_apply_").await;
    let gate = Arc::new(IndexPublicationGate::new(
        IndexPublicationPhase::AfterManifestCommit,
    ));
    let engine = Arc::new(
        env.create_engine_with(
            async_build_mode_config(true),
            None,
            Some(gate.clone()),
            None,
        )
        .await,
    );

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

    let request = CreateRequestBuilder::new().build_with_index();
    let column_schemas = rows_schema(&request);
    engine
        .handle_request(region_id, RegionRequest::Create(request))
        .await
        .unwrap();
    put_and_flush(&engine, region_id, &column_schemas, 0..20).await;
    // The flush build has committed its index to the manifest, but the worker
    // has not applied it to the version.
    tokio::time::timeout(Duration::from_secs(10), gate.wait_entered(1))
        .await
        .expect("flush index build did not commit the manifest");

    let engine_for_build = engine.clone();
    let mut manual_build = tokio::spawn(async move {
        engine_for_build
            .handle_request(
                region_id,
                RegionRequest::BuildIndex(RegionBuildIndexRequest::default()),
            )
            .await
    });
    assert!(
        tokio::time::timeout(Duration::from_millis(300), &mut manual_build)
            .await
            .is_err(),
        "manual build returned before the committed index was applied"
    );

    gate.release(1);
    tokio::time::timeout(Duration::from_secs(10), manual_build)
        .await
        .expect("manual index build request did not finish")
        .expect("manual index build task panicked")
        .unwrap();

    let version = engine.get_region(region_id).unwrap().version();
    let files = version
        .ssts
        .levels()
        .iter()
        .flat_map(|level| level.files.values())
        .collect::<Vec<_>>();
    assert_eq!(files.len(), 1);
    assert!(files[0].meta_ref().is_index_consistent_with_region(
        &version.metadata.column_metadatas,
        &version.options.index_options,
    ));
}

#[tokio::test]
async fn test_manual_build_waits_for_schema_change_retry() {
    let mut env = TestEnv::with_prefix("test_manual_build_waits_for_schema_change_retry_").await;
    let gate = Arc::new(IndexPublicationGate::new(
        IndexPublicationPhase::BeforeManifestCommit,
    ));
    let engine = Arc::new(
        env.create_engine_with(
            async_build_mode_config(false),
            None,
            Some(gate.clone()),
            None,
        )
        .await,
    );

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

    let request = CreateRequestBuilder::new().build_with_index();
    let column_schemas = rows_schema(&request);
    engine
        .handle_request(region_id, RegionRequest::Create(request))
        .await
        .unwrap();
    put_and_flush(&engine, region_id, &column_schemas, 0..20).await;

    let engine_for_build = engine.clone();
    let manual_build = tokio::spawn(async move {
        engine_for_build
            .handle_request(
                region_id,
                RegionRequest::BuildIndex(RegionBuildIndexRequest::default()),
            )
            .await
    });
    tokio::time::timeout(Duration::from_secs(10), gate.wait_entered(1))
        .await
        .expect("manual index build did not reach manifest publication");

    // An unrelated schema change makes the manual publication stale.
    engine
        .handle_request(
            region_id,
            RegionRequest::Alter(RegionAlterRequest {
                kind: AlterKind::AddColumns {
                    columns: vec![AddColumn {
                        column_metadata: ColumnMetadata {
                            column_schema: ColumnSchema::new(
                                "field_1",
                                ConcreteDataType::float64_datatype(),
                                true,
                            ),
                            semantic_type: SemanticType::Field,
                            column_id: 3,
                        },
                        location: None,
                    }],
                },
            }),
        )
        .await
        .unwrap();

    gate.release(1);
    tokio::time::timeout(Duration::from_secs(10), gate.wait_entered(2))
        .await
        .expect("stale manual index build was not retried");
    // The caller waits for the retry rather than the aborted attempt.
    assert!(!manual_build.is_finished());

    gate.release(1);
    tokio::time::timeout(Duration::from_secs(10), manual_build)
        .await
        .expect("manual index build request did not finish")
        .expect("manual index build task panicked")
        .unwrap();

    let scanner = engine
        .scanner(region_id, ScanRequest::default())
        .await
        .unwrap();
    assert_eq!(num_of_index_files(&engine, &scanner, region_id).await, 1);
}

#[tokio::test]
async fn test_schema_change_uses_manifest_file_generation() {
    let mut env = TestEnv::with_prefix("test_schema_change_uses_manifest_file_generation_").await;
    let mut config = async_build_mode_config(false);
    config.max_background_index_builds = 2;
    let gate = Arc::new(IndexPublicationGate::new(
        IndexPublicationPhase::AfterManifestCommit,
    ));
    let engine = Arc::new(
        env.create_engine_with(config, None, Some(gate.clone()), None)
            .await,
    );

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
    put_and_flush(&engine, region_id, &column_schemas, 0..20).await;

    engine
        .handle_request(
            region_id,
            RegionRequest::Alter(RegionAlterRequest {
                kind: AlterKind::SetIndexes {
                    options: vec![SetIndexOption::Inverted {
                        column_name: "tag_0".to_string(),
                    }],
                },
            }),
        )
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(10), gate.wait_entered(1))
        .await
        .expect("first index generation did not commit");

    // The first publication is committed to the manifest but its worker
    // notification is blocked, so version control still has the previous file
    // metadata when the next schema generation is created.
    engine
        .handle_request(
            region_id,
            RegionRequest::Alter(RegionAlterRequest {
                kind: AlterKind::SetIndexes {
                    options: vec![SetIndexOption::Inverted {
                        column_name: "field_0".to_string(),
                    }],
                },
            }),
        )
        .await
        .unwrap();

    gate.release(1);
    tokio::time::timeout(Duration::from_secs(10), gate.wait_entered(2))
        .await
        .expect("latest schema generation did not commit");
    gate.release(1);
    tokio::time::timeout(Duration::from_secs(10), gate.wait_stopped(2))
        .await
        .expect("index builds did not stop");

    let region = engine.get_region(region_id).unwrap();
    let version = region.version();
    let files = current_file_metas(&engine, region_id).await;
    assert_eq!(files.len(), 1);
    assert!(
        files[0].is_index_consistent_with_region(
            &version.metadata.column_metadatas,
            &version.options.index_options,
        ),
        "the latest index definition was not published"
    );
}

#[tokio::test]
async fn test_index_build_type_manual_basic() {
    let mut env = TestEnv::with_prefix("test_index_build_type_manual_").await;
    let listener = Arc::new(IndexBuildListener::default());
    let engine = env
        .create_engine_with(
            async_build_mode_config(false), // Disable index file creation on flush.
            None,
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

    // Create a region with index.
    let request = CreateRequestBuilder::new().build_with_index();
    let table_dir = request.table_dir.clone();
    let column_schemas = rows_schema(&request);
    engine
        .handle_request(region_id, RegionRequest::Create(request))
        .await
        .unwrap();

    // Flush and make sure there is no index file (because create_on_flush is disabled).
    put_and_flush(&engine, region_id, &column_schemas, 10..20).await;
    reopen_region(&engine, region_id, table_dir.clone(), true, HashMap::new()).await;
    let scanner = engine
        .scanner(region_id, ScanRequest::default())
        .await
        .unwrap();
    // Index build task is triggered on flush, but not finished.
    assert_listener_counts(&listener, 1, 0);
    assert_eq!(scanner.num_files(), 1);
    assert_eq!(num_of_index_files(&engine, &scanner, region_id).await, 0);

    // Trigger manual index build task and make sure index file is built without flush or compaction.
    let request = RegionRequest::BuildIndex(RegionBuildIndexRequest::default());
    engine.handle_request(region_id, request).await.unwrap();
    listener.wait_finish(1).await;
    let scanner = engine
        .scanner(region_id, ScanRequest::default())
        .await
        .unwrap();
    assert_listener_counts(&listener, 2, 1);
    assert_eq!(scanner.num_files(), 1);
    assert_eq!(num_of_index_files(&engine, &scanner, region_id).await, 1);

    // Test idempotency: Second manual index build request on the same file.
    let request = RegionRequest::BuildIndex(RegionBuildIndexRequest::default());
    engine.handle_request(region_id, request).await.unwrap();
    reopen_region(&engine, region_id, table_dir.clone(), true, HashMap::new()).await;
    let scanner = engine
        .scanner(region_id, ScanRequest::default())
        .await
        .unwrap();
    // Should still be 2 begin and 1 finish - no new task should be created for already indexed file.
    assert_listener_counts(&listener, 2, 1);
    assert_eq!(scanner.num_files(), 1);
    assert_eq!(num_of_index_files(&engine, &scanner, region_id).await, 1);

    // Test idempotency again: Third manual index build request to further verify.
    let request = RegionRequest::BuildIndex(RegionBuildIndexRequest::default());
    engine.handle_request(region_id, request).await.unwrap();
    reopen_region(&engine, region_id, table_dir.clone(), true, HashMap::new()).await;
    let scanner = engine
        .scanner(region_id, ScanRequest::default())
        .await
        .unwrap();
    assert_listener_counts(&listener, 2, 1);
    assert_eq!(scanner.num_files(), 1);
    assert_eq!(num_of_index_files(&engine, &scanner, region_id).await, 1);
}

#[tokio::test]
async fn test_index_build_type_manual_consistency() {
    let mut env = TestEnv::with_prefix("test_index_build_type_manual_consistency_").await;
    let listener = Arc::new(IndexBuildListener::default());
    let engine = env
        .create_engine_with(
            async_build_mode_config(true),
            None,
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

    // Create a region with index.
    let create_request = CreateRequestBuilder::new().build_with_index();
    let table_dir = create_request.table_dir.clone();
    let column_schemas = rows_schema(&create_request);
    engine
        .handle_request(region_id, RegionRequest::Create(create_request.clone()))
        .await
        .unwrap();
    assert_listener_counts(&listener, 0, 0);

    // Flush and make sure index file exists.
    put_and_flush(&engine, region_id, &column_schemas, 10..20).await;
    listener.wait_finish(1).await;
    let scanner = engine
        .scanner(region_id, ScanRequest::default())
        .await
        .unwrap();
    assert_listener_counts(&listener, 1, 1);
    assert_eq!(scanner.num_files(), 1);
    assert_eq!(num_of_index_files(&engine, &scanner, region_id).await, 1);

    // Check index build task for consistent file will be skipped.
    let request = RegionRequest::BuildIndex(RegionBuildIndexRequest::default());
    engine.handle_request(region_id, request).await.unwrap();
    // Reopen the region to ensure the task wasn't skipped due to insufficient time.
    reopen_region(&engine, region_id, table_dir.clone(), true, HashMap::new()).await;
    let scanner = engine
        .scanner(region_id, ScanRequest::default())
        .await
        .unwrap();
    // Because the file is consistent, no new index build task is triggered.
    assert_listener_counts(&listener, 1, 1);
    assert_eq!(scanner.num_files(), 1);
    assert_eq!(num_of_index_files(&engine, &scanner, region_id).await, 1);

    let mut altered_metadata = create_request.column_metadatas.clone();
    // Set index for field_0.
    altered_metadata[1].column_schema.set_inverted_index(true);
    let sync_columns_request = RegionAlterRequest {
        kind: AlterKind::SyncColumns {
            column_metadatas: altered_metadata,
        },
    };
    // Use SyncColumns to avoid triggering SchemaChange index build.
    engine
        .handle_request(region_id, RegionRequest::Alter(sync_columns_request))
        .await
        .unwrap();
    reopen_region(&engine, region_id, table_dir, true, HashMap::new()).await;
    // SyncColumns won't trigger index build.
    assert_listener_counts(&listener, 1, 1);

    let request = RegionRequest::BuildIndex(RegionBuildIndexRequest::default());
    engine.handle_request(region_id, request).await.unwrap();
    listener.wait_finish(2).await; // previous 1 + new 1
    // Because the file is inconsistent, new index build task is triggered.
    assert_listener_counts(&listener, 2, 2);
}

#[tokio::test]
async fn test_index_build_type_manual_duplicate_in_flight() {
    let mut env = TestEnv::with_prefix("test_index_build_type_manual_duplicate_in_flight_").await;
    let gate = Arc::new(GateIndexBuildListener::default());
    let engine = Arc::new(
        env.create_engine_with(
            async_build_mode_config(false), // Disable index file creation on flush.
            None,
            Some(gate.clone()),
            None,
        )
        .await,
    );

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

    // Create a region with index metadata.
    let request = CreateRequestBuilder::new().build_with_index();
    let table_dir = request.table_dir.clone();
    let column_schemas = rows_schema(&request);
    engine
        .handle_request(region_id, RegionRequest::Create(request))
        .await
        .unwrap();

    // Flush: the flush-triggered index build begins but is blocked by the gate.
    put_and_flush(&engine, region_id, &column_schemas, 10..20).await;

    // Wait for the flush-triggered build to begin (blocked by gate).
    tokio::time::timeout(std::time::Duration::from_secs(5), gate.wait_begin(1))
        .await
        .unwrap();
    assert_eq!(gate.begin_count(), 1);
    assert_eq!(gate.finish_count(), 0);
    assert_eq!(gate.abort_count(), 0);

    // Release the gate so the flush-triggered build can complete.
    // With create_on_flush=false the build produces no index file (file_size=0),
    // so on_index_build_finish is NOT called.
    gate.release_begin();

    // Reopen the region. If the flush-triggered no-op is still stopping, the
    // manual build below waits behind its active lease.
    reopen_region(&engine, region_id, table_dir.clone(), true, HashMap::new()).await;

    // Verify no index file exists after flush (create_on_flush=false).
    let scanner = engine
        .scanner(region_id, ScanRequest::default())
        .await
        .unwrap();
    assert_eq!(scanner.num_files(), 1);
    assert_eq!(num_of_index_files(&engine, &scanner, region_id).await, 0);

    // Spawn the first manual BuildIndex in background. It will schedule the task,
    // the file enters building_files, and the begin is blocked by the gate.
    // handle_request blocks until the background collector sends the response,
    // so we must spawn it in a separate task.
    let engine_clone = engine.clone();
    let first_handle = tokio::spawn(async move {
        let request = RegionRequest::BuildIndex(RegionBuildIndexRequest::default());
        engine_clone.handle_request(region_id, request).await
    });

    // Wait for the first manual build to begin (blocked by gate).
    tokio::time::timeout(std::time::Duration::from_secs(5), gate.wait_begin(2))
        .await
        .unwrap(); // begin 1 = flush, begin 2 = first manual
    assert_eq!(gate.begin_count(), 2);
    assert_eq!(gate.finish_count(), 0);
    assert_eq!(gate.abort_count(), 0);

    // The second manual BuildIndex for the same file waits for the active build
    // instead of returning before the index exists.
    let received = gate.recv_count();
    let engine_clone = engine.clone();
    let second_handle = tokio::spawn(async move {
        let request = RegionRequest::BuildIndex(RegionBuildIndexRequest::default());
        engine_clone.handle_request(region_id, request).await
    });
    tokio::time::timeout(Duration::from_secs(5), gate.wait_recv(received + 1))
        .await
        .unwrap();

    // Release the first manual build and the second one queued behind it.
    gate.release_begin();
    gate.release_begin();
    for handle in [first_handle, second_handle] {
        tokio::time::timeout(Duration::from_secs(5), handle)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
    }

    // The queued build starts from the published index and skips the rebuild.
    assert_eq!(gate.finish_count(), 1);
    let scanner = engine
        .scanner(region_id, ScanRequest::default())
        .await
        .unwrap();
    assert_eq!(scanner.num_files(), 1);
    assert_eq!(num_of_index_files(&engine, &scanner, region_id).await, 1);
}

#[tokio::test]
async fn test_index_build_type_manual_waits_for_in_flight_flush_build() {
    let mut env =
        TestEnv::with_prefix("test_index_build_type_manual_waits_for_in_flight_flush_build_").await;
    let gate = Arc::new(GateIndexBuildListener::default());
    let engine = Arc::new(
        env.create_engine_with(
            async_build_mode_config(false), // Flush-triggered builds create no index.
            None,
            Some(gate.clone()),
            None,
        )
        .await,
    );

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

    let request = CreateRequestBuilder::new().build_with_index();
    let column_schemas = rows_schema(&request);
    engine
        .handle_request(region_id, RegionRequest::Create(request))
        .await
        .unwrap();
    put_and_flush(&engine, region_id, &column_schemas, 10..20).await;
    tokio::time::timeout(Duration::from_secs(5), gate.wait_begin(1))
        .await
        .unwrap();

    // The manual build arrives while the no-op flush build of the same file is
    // active. Returning at this point would leave the file without an index.
    let received = gate.recv_count();
    let engine_clone = engine.clone();
    let manual_handle = tokio::spawn(async move {
        let request = RegionRequest::BuildIndex(RegionBuildIndexRequest::default());
        engine_clone.handle_request(region_id, request).await
    });
    tokio::time::timeout(Duration::from_secs(5), gate.wait_recv(received + 1))
        .await
        .unwrap();

    gate.release_begin();
    gate.release_begin();
    tokio::time::timeout(Duration::from_secs(5), manual_handle)
        .await
        .unwrap()
        .unwrap()
        .unwrap();

    // The index is visible to scans as soon as the manual build returns.
    let scanner = engine
        .scanner(region_id, ScanRequest::default())
        .await
        .unwrap();
    assert_eq!(scanner.num_files(), 1);
    assert_eq!(num_of_index_files(&engine, &scanner, region_id).await, 1);
}

#[tokio::test]
async fn test_manual_build_treats_compacted_files_as_done() {
    let mut env = TestEnv::with_prefix("test_manual_build_treats_compacted_files_as_done_").await;
    let gate = Arc::new(GateIndexBuildListener::default());
    let mut config = async_build_mode_config(false);
    config.inverted_index.create_on_compaction = Mode::Disable;
    config.fulltext_index.create_on_compaction = Mode::Disable;
    config.bloom_filter_index.create_on_compaction = Mode::Disable;
    // The builds of both SSTs must block at the gate together; the default
    // limit depends on the CPU count and can be 1.
    config.max_background_index_builds = 2;
    config.gc.enable = false;
    let engine = Arc::new(
        env.create_engine_with(config, None, Some(gate.clone()), None)
            .await,
    );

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

    let request = CreateRequestBuilder::new().build_with_index();
    let column_schemas = rows_schema(&request);
    engine
        .handle_request(region_id, RegionRequest::Create(request))
        .await
        .unwrap();
    put_and_flush(&engine, region_id, &column_schemas, 10..20).await;
    put_and_flush(&engine, region_id, &column_schemas, 20..30).await;
    // The flush builds create no index.
    tokio::time::timeout(Duration::from_secs(5), gate.wait_begin(2))
        .await
        .unwrap();
    gate.release_begin();
    gate.release_begin();

    let engine_for_build = engine.clone();
    let manual_build = tokio::spawn(async move {
        engine_for_build
            .handle_request(
                region_id,
                RegionRequest::BuildIndex(RegionBuildIndexRequest::default()),
            )
            .await
    });
    tokio::time::timeout(Duration::from_secs(5), gate.wait_begin(4))
        .await
        .unwrap();

    // Complete one build and keep the other at the gate.
    gate.release_begin();
    tokio::time::timeout(Duration::from_secs(5), gate.wait_finish(1))
        .await
        .unwrap();
    let finished = current_file_metas(&engine, region_id)
        .await
        .into_iter()
        .find(FileMeta::exists_index)
        .unwrap();
    let region = engine.get_region(region_id).unwrap();
    let layer = &region.access_layer;
    let path = location::sst_file_path(layer.table_dir(), finished.file_id(), layer.path_type());
    assert!(layer.object_store().exists(&path).await.unwrap());

    // Compaction can reclaim the finished input while the manual request is pending.
    engine
        .handle_request(
            region_id,
            RegionRequest::Compact(RegionCompactRequest {
                options: compact_request::Options::StrictWindow(StrictWindow {
                    window_seconds: 3600,
                }),
                parallelism: None,
                time_range: None,
            }),
        )
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(5), async {
        while layer.object_store().exists(&path).await.unwrap() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("finished SST was pinned by the other manual build");
    assert!(!manual_build.is_finished());
    gate.release_begin();
    gate.release_begin();

    // The build covers the SSTs that existed when it was requested, so the
    // unindexed compaction output does not fail it.
    tokio::time::timeout(Duration::from_secs(5), manual_build)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    let scanner = engine
        .scanner(region_id, ScanRequest::default())
        .await
        .unwrap();
    assert_eq!(scanner.num_files(), 1);
    assert_eq!(num_of_index_files(&engine, &scanner, region_id).await, 0);
}

#[tokio::test]
async fn test_reopen_waits_for_active_index_build_of_previous_incarnation() {
    let mut env =
        TestEnv::with_prefix("test_reopen_waits_for_active_index_build_of_previous_incarnation_")
            .await;
    let gate = Arc::new(GateIndexBuildListener::default());
    let engine = Arc::new(
        env.create_engine_with(
            async_build_mode_config(false),
            None,
            Some(gate.clone()),
            None,
        )
        .await,
    );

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

    let request = CreateRequestBuilder::new().build_with_index();
    let table_dir = request.table_dir.clone();
    let column_schemas = rows_schema(&request);
    engine
        .handle_request(region_id, RegionRequest::Create(request))
        .await
        .unwrap();
    put_and_flush(&engine, region_id, &column_schemas, 0..20).await;

    tokio::time::timeout(Duration::from_secs(10), gate.wait_begin(1))
        .await
        .expect("flush index build did not start");
    gate.release_begin();
    reopen_region(&engine, region_id, table_dir.clone(), true, HashMap::new()).await;

    let engine_for_old_build = engine.clone();
    let old_build = tokio::spawn(async move {
        engine_for_old_build
            .handle_request(
                region_id,
                RegionRequest::BuildIndex(RegionBuildIndexRequest::default()),
            )
            .await
    });
    tokio::time::timeout(Duration::from_secs(10), gate.wait_begin(2))
        .await
        .expect("old index build did not reach the begin gate");

    // Closing the region must not wait for the blocked index build.
    tokio::time::timeout(
        Duration::from_secs(10),
        engine.handle_request(
            region_id,
            RegionRequest::Close(RegionCloseRequest::default()),
        ),
    )
    .await
    .expect("close waited for the active index build")
    .unwrap();
    reopen_region(&engine, region_id, table_dir.clone(), true, HashMap::new()).await;

    let received_before_rebuild = gate.recv_count();
    let aborts_before_rebuild = gate.abort_count();
    let engine_for_new_build = engine.clone();
    let new_build = tokio::spawn(async move {
        engine_for_new_build
            .handle_request(
                region_id,
                RegionRequest::BuildIndex(RegionBuildIndexRequest::default()),
            )
            .await
    });
    tokio::time::timeout(
        Duration::from_secs(10),
        gate.wait_recv(received_before_rebuild + 1),
    )
    .await
    .expect("worker did not receive the reopened index build request");

    // The reopened task is queued: it is neither started nor rejected as a
    // duplicate while the old incarnation still owns the SST build lease.
    assert_eq!(gate.begin_count(), 2);
    assert_eq!(gate.abort_count(), aborts_before_rebuild);

    // The closed incarnation cannot publish its build, so its caller must not
    // be told the index exists.
    gate.release_begin();
    let err = tokio::time::timeout(Duration::from_secs(10), old_build)
        .await
        .expect("old index build request did not finish")
        .expect("old index build task panicked")
        .unwrap_err();
    assert!(
        err.to_string().contains("Index build did not complete"),
        "{err:?}"
    );
    tokio::time::timeout(Duration::from_secs(10), gate.wait_begin(3))
        .await
        .expect("reopened index build did not start after the old build stopped");

    gate.release_begin();
    tokio::time::timeout(Duration::from_secs(10), gate.wait_finish(1))
        .await
        .expect("reopened index build did not finish");
    tokio::time::timeout(Duration::from_secs(10), new_build)
        .await
        .expect("reopened index build request did not finish")
        .expect("reopened index build task panicked")
        .unwrap();

    assert_eq!(gate.begin_count(), 3);
    assert_eq!(gate.finish_count(), 1);
    assert_eq!(gate.abort_count(), aborts_before_rebuild + 1);
    let scanner = engine
        .scanner(region_id, ScanRequest::default())
        .await
        .unwrap();
    assert_eq!(scanner.num_files(), 1);
    assert_eq!(num_of_index_files(&engine, &scanner, region_id).await, 1);

    let before_reopen = scan_timestamps(&engine, region_id).await;
    assert_eq!(before_reopen.len(), 20);
    assert_eq!(
        before_reopen.iter().copied().collect::<HashSet<_>>().len(),
        20,
        "scan contains duplicate rows before reopen"
    );

    reopen_region(&engine, region_id, table_dir, true, HashMap::new()).await;
    assert_eq!(scan_timestamps(&engine, region_id).await, before_reopen);
}

/// Tests the race between an in-flight index build and a compaction that
/// removes the source SST.  The test blocks all flush-triggered index builds
/// via [`GateIndexBuildListener`] so that at least one old SST build is
/// still at `on_index_build_begin` when compaction completes.  After the
/// gate is released, the stale builds find the SSTs gone and abort, while the
/// compaction-triggered build for the new SST succeeds.
///
/// Deterministic orchestration (no sleeps):
/// 1. Flush 3 files — gate blocks all 3 index builds.
/// 2. Flush the 4th file (TWCS trigger_file_num=4) — compaction starts.
/// 3. Wait for 5 begins (4 flush + 1 compaction) — at this point compaction
///    is finished and the old SSTs are removed from the version.
/// 4. Release all 5 blocked begins.
/// 5. Wait for all 5 to stop.
/// 6. Assert: at least one abort, final state = 1 SST + 1 index file.
#[tokio::test]
async fn test_index_build_type_compact_abort_race() {
    common_telemetry::init_default_ut_logging();

    // We must raise max_background_index_builds because the gate blocks all
    // flush-triggered builds at `on_index_build_begin`, causing them to be
    // in "building_files" indefinitely.  The default limit (cpu/8, often ~2-4)
    // would prevent the compaction-triggered build from being scheduled.
    // Setting a generous limit ensures all 5 builds can be scheduled.
    let mut config = async_build_mode_config(true);
    config.max_background_index_builds = 8;

    let mut env = TestEnv::with_prefix("test_index_build_type_compact_abort_race_").await;
    let gate = Arc::new(GateIndexBuildListener::default());
    let engine = env
        .create_engine_with(config, None, Some(gate.clone()), None)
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
        .insert_option("compaction.type", "twcs")
        .insert_option("compaction.twcs.trigger_file_num", "4")
        .build_with_index();

    let column_schemas = rows_schema(&request);
    engine
        .handle_request(region_id, RegionRequest::Create(request))
        .await
        .unwrap();

    // Flush 3 files — all 3 index builds blocked at begin by the gate.
    put_and_flush(&engine, region_id, &column_schemas, 10..20).await;
    put_and_flush(&engine, region_id, &column_schemas, 20..30).await;
    put_and_flush(&engine, region_id, &column_schemas, 35..45).await;

    common_telemetry::info!("After flush 3 files, waiting for begins");

    tokio::time::timeout(std::time::Duration::from_secs(5), gate.wait_begin(3))
        .await
        .unwrap();
    assert_eq!(gate.begin_count(), 3);
    assert_eq!(gate.finish_count(), 0);
    assert_eq!(gate.abort_count(), 0);

    // Flush 4th file — triggers compaction on the TWCS picker.
    put_and_flush(&engine, region_id, &column_schemas, 45..50).await;

    common_telemetry::info!("After flush 4th file, waiting for compaction begin");

    // Wait for 5 begins: 4 flush-triggered + 1 compaction-triggered.
    // The 5th begin indicates compaction has finished and the compacted SST's
    // index build is now blocked at begin. All old SST files have been
    // removed from the version at this point.
    tokio::time::timeout(std::time::Duration::from_secs(5), gate.wait_begin(5))
        .await
        .unwrap();

    common_telemetry::info!("All 5 builds blocked, releasing gates");

    // Release all blocked begins — the old SST builds will see their SSTs
    // are gone and abort; the compaction SST build will succeed.
    for _ in 0..5 {
        gate.release_begin();
    }

    // Wait for all builds to complete (finish or abort).
    tokio::time::timeout(std::time::Duration::from_secs(5), gate.wait_stop(5))
        .await
        .unwrap();

    common_telemetry::info!("All builds stopped, checking results");

    // Verify the compaction race caused the old SST index builds to abort. In
    // this blocked-then-compact scenario, all 4 flush-triggered builds abort
    // (their SST files were removed by compaction) and only the compacted SST
    // build finishes.
    assert_eq!(gate.begin_count(), 5);
    assert_eq!(gate.finish_count(), 1);
    assert_eq!(gate.abort_count(), 4);

    // Final state: all files compacted into 1 SST with 1 index file.
    let scanner = engine
        .scanner(region_id, ScanRequest::default())
        .await
        .unwrap();
    assert_eq!(scanner.num_files(), 1);
    assert_eq!(num_of_index_files(&engine, &scanner, region_id).await, 1);
}

#[tokio::test]
async fn test_build_series_index_rejects_non_metric_region() {
    let mut env = TestEnv::with_prefix("series-unsupported-schema").await;
    let engine = env
        .create_engine(MitoConfig {
            experimental_enable_series_index: true,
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
    let error = engine
        .handle_request(
            region_id,
            RegionRequest::BuildIndex(RegionBuildIndexRequest {
                options: Some(api::v1::region::build_index_request::Options::SeriesIndex(
                    Default::default(),
                )),
            }),
        )
        .await
        .unwrap_err();
    assert!(
        error.to_string().contains("sparse metric metadata"),
        "{error}"
    );
    engine.stop().await.unwrap();
}

/// Counts bytes read from SST files while `COUNTING_SST_READS` is set.
struct SstReadCounter {
    inner: object_store::layers::mock::Reader,
    is_sst: bool,
    bytes: Arc<AtomicUsize>,
}

impl object_store::layers::mock::Read for SstReadCounter {
    async fn open(
        &self,
        range: object_store::layers::mock::BytesRange,
    ) -> object_store::layers::mock::Result<(
        object_store::layers::mock::RpRead,
        Box<dyn object_store::layers::mock::ReadStreamDyn>,
    )> {
        self.record(&range);
        self.inner.open_dyn(range).await
    }

    async fn read(
        &self,
        range: object_store::layers::mock::BytesRange,
    ) -> object_store::layers::mock::Result<(
        object_store::layers::mock::RpRead,
        object_store::layers::mock::Buffer,
    )> {
        self.record(&range);
        self.inner.read_dyn(range).await
    }
}

impl SstReadCounter {
    fn record(&self, range: &object_store::layers::mock::BytesRange) {
        if self.is_sst {
            self.bytes
                .fetch_add(range.size().unwrap_or(u64::MAX) as usize, Ordering::Relaxed);
        }
    }
}

#[rstest::rstest]
#[tokio::test]
async fn test_flush_indexes_encoded_bulk_parts(
    #[values(false, true)] async_without_flush_indexes: bool,
    #[values(false, true)] write_cache: bool,
) {
    let sst_bytes_read = Arc::new(AtomicUsize::new(0));
    let counter = sst_bytes_read.clone();
    let layer = object_store::layers::mock::MockLayerBuilder::default()
        .reader_factory(Arc::new(move |path, _op, inner| {
            Box::new(SstReadCounter {
                inner,
                is_sst: path.ends_with(".parquet"),
                bytes: counter.clone(),
            }) as object_store::layers::mock::Reader
        }))
        .build()
        .unwrap();
    let mut env = TestEnv::with_prefix("test_flush_indexes_encoded_bulk_parts_")
        .await
        .with_mock_layer(layer);
    let mut config = MitoConfig {
        default_flat_format: true,
        min_compaction_interval: Duration::from_secs(3600),
        ..Default::default()
    };
    assert_eq!(config.index.build_mode, IndexBuildMode::Sync);
    if async_without_flush_indexes {
        config.index.build_mode = IndexBuildMode::Async;
        config.inverted_index.create_on_flush = Mode::Disable;
    }
    if write_cache {
        config = config.enable_write_cache(
            env.data_home().join("write_cache").display().to_string(),
            ReadableSize::mb(32),
            None,
        );
    }
    let listener = Arc::new(IndexBuildListener::default());
    let engine = env
        .create_engine_with(config, None, Some(listener.clone()), None)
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
    let mut request = CreateRequestBuilder::new()
        .insert_option("memtable.type", "bulk")
        .insert_option("memtable.bulk.merge_threshold", "2")
        .insert_option("memtable.bulk.encode_row_threshold", "1")
        .build_with_index();
    if !async_without_flush_indexes {
        // `build_with_index` only adds inverted indexes on tags; also cover a skipping index.
        let field = request
            .column_metadatas
            .iter_mut()
            .find(|c| c.column_schema.name == "field_0")
            .unwrap();
        field.column_schema = field
            .column_schema
            .clone()
            .with_skipping_options(SkippingIndexOptions::new_unchecked(
                1024,
                0.01,
                SkippingIndexType::BloomFilter,
            ))
            .unwrap();
    }
    let column_schemas = rows_schema(&request);
    engine
        .handle_request(region_id, RegionRequest::Create(request))
        .await
        .unwrap();

    // Each write is large enough to become its own bulk part, and the SST is larger than the
    // footer prefetch so reading the rows is distinguishable from reading the metadata.
    for (start, end) in [(0, 100_000), (100_000, 200_000)] {
        let rows = Rows {
            schema: column_schemas.clone(),
            rows: build_rows(start, end),
        };
        put_rows(&engine, region_id, rows).await;
    }
    // Merges the two parts into an encoded part, which flush uploads as-is.
    let version = engine.get_region(region_id).unwrap().version();
    for memtable in version.memtables.list_memtables() {
        memtable.compact(false).unwrap();
    }
    flush_region(&engine, region_id, None).await;

    let files = current_file_metas(&engine, region_id).await;
    assert!(!files.is_empty());
    if async_without_flush_indexes {
        // Async mode builds indexes after flush. Only inverted indexes are configured and they
        // are disabled on flush, so the builds must stop before reading the rows of the SSTs.
        let total_size: usize = files.iter().map(|f| f.file_size as usize).sum();
        // Stopping the engine waits for scheduled index builds.
        engine.stop().await.unwrap();
        assert!(listener.begin_count() > 0);
        assert!(files.iter().all(|f| f.available_indexes.is_empty()));
        let read = sst_bytes_read.load(Ordering::Relaxed);
        assert!(read < total_size / 2, "read {read} of {total_size} bytes");
        return;
    }

    // Sync mode builds the indexes from the encoded bytes in memory during flush.
    assert_eq!(0, sst_bytes_read.load(Ordering::Relaxed));
    assert_eq!(0, listener.begin_count());
    assert!(files.iter().all(|f| f.inverted_index_available()));
    assert!(files.iter().all(|f| f.bloom_filter_index_available()));
    let access_layer = engine.get_region(region_id).unwrap().access_layer.clone();
    for file in &files {
        let index_path = location::index_file_path(
            access_layer.table_dir(),
            RegionIndexId::new(RegionFileId::new(region_id, file.file_id), 0),
            access_layer.path_type(),
        );
        assert!(
            access_layer
                .object_store()
                .exists(&index_path)
                .await
                .unwrap()
        );
    }
}

/// Blocks closing a puffin file whose SST is already closed, which only happens for encoded
/// bulk parts: the SST writer closes the puffin file before the SST.
struct BlockingPuffinWriter {
    file_name: String,
    inner: object_store::layers::mock::Writer,
    closed_ssts: Arc<std::sync::Mutex<HashSet<String>>>,
    entered: Arc<Notify>,
    release: Arc<Notify>,
}

impl object_store::layers::mock::Write for BlockingPuffinWriter {
    async fn write(
        &mut self,
        bs: object_store::layers::mock::Buffer,
    ) -> object_store::layers::mock::Result<()> {
        self.inner.write(bs).await
    }

    async fn close(
        &mut self,
    ) -> object_store::layers::mock::Result<object_store::layers::mock::Metadata> {
        if let Some(file_id) = self.file_name.strip_suffix(".puffin")
            && self.closed_ssts.lock().unwrap().contains(file_id)
        {
            self.entered.notify_one();
            self.release.notified().await;
        }
        let metadata = self.inner.close().await?;
        if let Some(file_id) = self.file_name.strip_suffix(".parquet") {
            self.closed_ssts.lock().unwrap().insert(file_id.to_string());
        }
        Ok(metadata)
    }

    async fn abort(&mut self) -> object_store::layers::mock::Result<()> {
        self.inner.abort().await
    }
}

#[tokio::test]
async fn test_truncate_while_indexing_encoded_bulk_part_removes_uploaded_sst() {
    let entered = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let closed_ssts = Arc::new(std::sync::Mutex::new(HashSet::new()));
    let (factory_entered, factory_release) = (entered.clone(), release.clone());
    let layer = object_store::layers::mock::MockLayerBuilder::default()
        .writer_factory(Arc::new(move |path, _op, inner| {
            Box::new(BlockingPuffinWriter {
                file_name: path.rsplit('/').next().unwrap_or_default().to_string(),
                inner,
                closed_ssts: closed_ssts.clone(),
                entered: factory_entered.clone(),
                release: factory_release.clone(),
            }) as object_store::layers::mock::Writer
        }))
        .build()
        .unwrap();
    let mut env = TestEnv::with_prefix("test_truncate_while_indexing_encoded_bulk_part_")
        .await
        .with_mock_layer(layer);
    let config = MitoConfig {
        default_flat_format: true,
        ..Default::default()
    };
    let engine = env.create_engine_with(config, None, None, None).await;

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
        .insert_option("memtable.type", "bulk")
        .insert_option("memtable.bulk.merge_threshold", "2")
        .insert_option("memtable.bulk.encode_row_threshold", "1")
        .build_with_index();
    let column_schemas = rows_schema(&request);
    engine
        .handle_request(region_id, RegionRequest::Create(request))
        .await
        .unwrap();
    for (start, end) in [(0, 100_000), (100_000, 200_000)] {
        let rows = Rows {
            schema: column_schemas.clone(),
            rows: build_rows(start, end),
        };
        put_rows(&engine, region_id, rows).await;
    }
    let version = engine.get_region(region_id).unwrap().version();
    for memtable in version.memtables.list_memtables() {
        memtable.compact(false).unwrap();
    }

    let flush_engine = engine.clone();
    let flush_task = tokio::spawn(async move {
        flush_engine
            .handle_request(
                region_id,
                RegionRequest::Flush(RegionFlushRequest::default()),
            )
            .await
    });
    // The encoded SST is uploaded and its index is being written.
    tokio::time::timeout(Duration::from_secs(5), entered.notified())
        .await
        .expect("flush did not reach index creation");

    tokio::time::timeout(
        Duration::from_secs(5),
        engine.handle_request(
            region_id,
            RegionRequest::Truncate(RegionTruncateRequest::All),
        ),
    )
    .await
    .expect("truncate did not finish after cancelling flush")
    .unwrap();
    release.notify_one();
    let flush_err = tokio::time::timeout(Duration::from_secs(5), flush_task)
        .await
        .expect("cancelled flush did not finish")
        .expect("flush task panicked")
        .unwrap_err();
    assert_eq!(flush_err.status_code(), StatusCode::Cancelled);

    let access_layer = engine.get_region(region_id).unwrap().access_layer.clone();
    let leftovers = access_layer
        .object_store()
        .list_with(access_layer.table_dir())
        .recursive(true)
        .await
        .unwrap()
        .into_iter()
        .map(|entry| entry.path().to_string())
        .filter(|path| path.ends_with(".parquet") || path.ends_with(".puffin"))
        .collect::<Vec<_>>();
    assert!(leftovers.is_empty(), "{leftovers:?}");
}

#[derive(Debug, Default, Clone)]
struct RebuildSketchProvider {
    fail_manual_plan: bool,
    memory_limit: Option<usize>,
    manual_build: bool,
    manual_finished: Arc<AtomicBool>,
    manual_plans: Arc<AtomicUsize>,
    compact_plans: Arc<AtomicUsize>,
    creates: Arc<AtomicUsize>,
    readable_inputs: Arc<Mutex<Vec<(RegionIndexId, bool)>>>,
}

impl IndexKindProvider for RebuildSketchProvider {
    fn handlers(&self) -> Vec<Arc<dyn IndexKindHandler>> {
        vec![Arc::new(self.clone())]
    }
}

impl IndexKindHandler for RebuildSketchProvider {
    fn kinds(&self) -> &[IndexKind] {
        &[IndexKind::Extension(ExtensionIndexKind::Hll)]
    }

    fn validate(&self, _: &PlanContext<'_>) -> Result<(), BoxedError> {
        Ok(())
    }

    fn plan(&self, context: &PlanContext<'_>) -> Result<Option<Arc<dyn PlannedIndex>>, BoxedError> {
        if context.build_type == IndexBuildType::Compact {
            self.compact_plans.fetch_add(1, Ordering::Relaxed);
        }
        if context.build_type == IndexBuildType::Manual {
            self.manual_plans.fetch_add(1, Ordering::Relaxed);
            if self.fail_manual_plan {
                return Err(BoxedError::new(PlainError::new(
                    "injected manual plan failure".into(),
                    StatusCode::Internal,
                )));
            }
        }
        if context.build_type == IndexBuildType::Flush {
            return Ok(None);
        }
        if matches!(
            context.build_type,
            IndexBuildType::Manual | IndexBuildType::SchemaChange
        ) && self.memory_limit.is_none()
            && !context
                .existing_indexes
                .iter()
                .any(|column| column.created_indexes.contains(&IndexType::HllIndex))
        {
            return Ok(None);
        }
        assert!(
            context
                .metadata
                .column_by_id(0)
                .unwrap()
                .column_schema
                .metadata()
                .contains_key(datatypes::schema::HLL_KEY)
        );
        Ok(Some(Arc::new(Self {
            manual_build: context.build_type == IndexBuildType::Manual,
            ..self.clone()
        })))
    }
}

#[async_trait]
impl PlannedIndex for RebuildSketchProvider {
    fn kinds(&self) -> &[IndexKind] {
        IndexKindHandler::kinds(self)
    }
    fn entries(&self) -> &[PlanEntry] {
        &[PlanEntry {
            column_id: 0,
            kind: IndexKind::Extension(ExtensionIndexKind::Hll),
            format_version: 1,
        }]
    }
    fn is_current(&self, file: &FileMeta, _: &PlanContext<'_>) -> bool {
        self.manual_finished.load(Ordering::Relaxed)
            && file
                .indexes
                .iter()
                .any(|column| column.created_indexes.contains(&IndexType::HllIndex))
    }

    fn memory_limit(&self) -> Option<usize> {
        self.memory_limit
    }

    async fn build(
        &self,
        context: &BuildContext<'_>,
    ) -> Result<Option<Box<dyn IndexCreator>>, BoxedError> {
        for input in context.inputs.iter() {
            // Initial compaction may read flush files that have no sketches yet.
            if !input.meta_ref().indexes.iter().any(|column| {
                column.created_indexes.iter().any(|kind| {
                    matches!(
                        kind,
                        IndexType::HllIndex | IndexType::KllIndex | IndexType::MgIndex
                    )
                })
            }) {
                continue;
            }
            let reader = context
                .input_puffin_manager
                .reader(&input.index_id())
                .await
                .unwrap();
            let metadata = reader.metadata().await.unwrap();
            assert!(
                metadata
                    .blobs
                    .iter()
                    .any(|blob| blob.blob_type == "test.sketch")
            );
            self.readable_inputs
                .lock()
                .unwrap()
                .push((input.index_id(), context.can_merge_inputs));
        }
        self.creates.fetch_add(1, Ordering::Relaxed);
        Ok(Some(Box::new(RebuildSketchCreator {
            rows: 0,
            manual_finished: self.manual_build.then(|| self.manual_finished.clone()),
        })))
    }
}

#[derive(Debug)]
struct RebuildSketchCreator {
    rows: usize,
    manual_finished: Option<Arc<AtomicBool>>,
}

#[async_trait]
impl IndexCreator for RebuildSketchCreator {
    async fn update(&mut self, batch: &mut Batch) -> Result<(), BoxedError> {
        self.rows += batch.num_rows();
        Ok(())
    }

    async fn update_flat(&mut self, batch: &RecordBatch) -> Result<(), BoxedError> {
        self.rows += batch.num_rows();
        Ok(())
    }

    async fn finish(
        &mut self,
        writer: &mut SstPuffinWriter,
    ) -> Result<Vec<CompletedEntry>, BoxedError> {
        writer
            .put_blob(
                "test.sketch",
                futures::io::Cursor::new(self.rows.to_le_bytes().to_vec()),
                Default::default(),
                HashMap::new(),
            )
            .await
            .map_err(BoxedError::new)?;
        if let Some(finished) = &self.manual_finished {
            finished.store(true, Ordering::Relaxed);
        }
        Ok(vec![CompletedEntry {
            target: index::target::IndexTarget::ColumnId(0),
            kind: IndexKind::Extension(ExtensionIndexKind::Hll),
            format_version: 1,
        }])
    }

    async fn abort(&mut self) -> Result<(), BoxedError> {
        Ok(())
    }

    fn memory_usage(&self) -> usize {
        self.rows * std::mem::size_of::<u64>()
    }
}

#[rstest::rstest]
#[case(false)]
#[case(true)]
#[tokio::test]
async fn test_async_compaction_respects_optional_sketch_provider(#[case] registered: bool) {
    let mut env = TestEnv::new().await;
    let provider = Arc::new(RebuildSketchProvider::default());
    let plugins = Plugins::new();
    plugins.insert::<IndexKindProviderRef>(provider.clone());
    let mut setup_config = async_build_mode_config(false);
    setup_config.index.build_mode = IndexBuildMode::Sync;
    let engine = env.create_engine_with_plugins(setup_config, plugins).await;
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
    let mut request = CreateRequestBuilder::new()
        .insert_option("compaction.type", "twcs")
        .insert_option("compaction.twcs.trigger_file_num", "4")
        .build_with_index();
    request.column_metadatas[0]
        .column_schema
        .mut_metadata()
        .insert(
            datatypes::schema::HLL_KEY.into(),
            r#"{"precision":10}"#.into(),
        );
    let table_dir = request.table_dir.clone();
    let options = request.options.clone();
    let schema = rows_schema(&request);
    engine
        .handle_request(region_id, RegionRequest::Create(request))
        .await
        .unwrap();
    for start in [0, 2] {
        put_rows(
            &engine,
            region_id,
            Rows {
                schema: schema.clone(),
                rows: build_rows(start, start + 2),
            },
        )
        .await;
        flush_region(&engine, region_id, None).await;
    }
    let inputs = engine
        .get_region(region_id)
        .unwrap()
        .all_manifest_files()
        .await
        .0;
    assert_eq!(inputs.len(), 2);
    assert!(inputs.iter().all(|file| file.available_indexes.is_empty()));
    engine.stop().await.unwrap();

    let plugins = Plugins::new();
    if registered {
        plugins.insert::<IndexKindProviderRef>(provider.clone());
    }
    let engine = env
        .new_mito_engine_with_plugins(async_build_mode_config(false), plugins)
        .await;
    reopen_region(&engine, region_id, table_dir, true, options).await;
    engine
        .handle_request(
            region_id,
            RegionRequest::Compact(RegionCompactRequest {
                options: compact_request::Options::StrictWindow(StrictWindow {
                    window_seconds: 3600,
                }),
                ..Default::default()
            }),
        )
        .await
        .unwrap();

    let region = engine.get_region(region_id).unwrap();
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let files = region.all_manifest_files().await.0;
            if let [output] = files.as_slice()
                && !inputs.iter().any(|input| input.file_id == output.file_id)
                && output.available_indexes.contains(&IndexType::InvertedIndex)
            {
                let expected: &[IndexType] = if registered {
                    &[IndexType::InvertedIndex, IndexType::HllIndex]
                } else {
                    &[IndexType::InvertedIndex]
                };
                assert_eq!(output.available_indexes.as_slice(), expected);
                assert_eq!(output.num_rows, 4);
                assert_tag_inverted_index(&region.access_layer, output.index_id()).await;
                if registered {
                    assert_eq!(output.index_version, 0);
                    assert_sketch_rows(&region.access_layer, output.index_id(), 4).await;
                }
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("async compaction did not publish built-in indexes");
    if registered {
        assert!(provider.compact_plans.load(Ordering::Relaxed) > 0);
        assert_eq!(provider.creates.load(Ordering::Relaxed), 1);
    } else {
        assert_eq!(provider.compact_plans.load(Ordering::Relaxed), 0);
        assert_eq!(provider.creates.load(Ordering::Relaxed), 0);
    }
    engine.stop().await.unwrap();
}

/// Reads the rebuilt inverted blob rather than trusting its manifest descriptor.
async fn assert_tag_inverted_index(
    layer: &crate::access_layer::AccessLayer,
    index_id: RegionIndexId,
) {
    use index::inverted_index::format::reader::{InvertedIndexBlobReader, InvertedIndexReader};
    use puffin::puffin_manager::{PuffinManager, PuffinReader};

    let manager = layer.build_puffin_manager();
    let reader = manager.reader(&index_id).await.unwrap();
    let blob = reader
        .blob(crate::sst::index::inverted_index::INDEX_BLOB_TYPE)
        .await
        .unwrap()
        .reader()
        .await
        .unwrap();
    let reader = InvertedIndexBlobReader::new(blob);
    let metadata = reader.metadata(None).await.unwrap();
    let target = index::target::IndexTarget::ColumnId(0);
    let meta = &metadata.metas[&target.encode()];
    assert_eq!(metadata.total_row_count, 4);
    let fst = reader
        .fst(
            meta.base_offset + u64::from(meta.relative_fst_offset),
            meta.fst_size,
            None,
        )
        .await
        .unwrap();
    assert_eq!(fst.len(), 4);
    for value in ["0", "1", "2", "3"] {
        let mut encoded = Vec::new();
        mito_codec::index::IndexValueCodec::encode_nonnull_value(
            datatypes::value::ValueRef::String(value),
            &mito_codec::row_converter::SortField::new(ConcreteDataType::string_datatype()),
            &mut encoded,
        )
        .unwrap();
        assert!(fst.get(&encoded).is_some(), "missing tag {value}");
    }
}

async fn assert_sketch_rows(
    layer: &crate::access_layer::AccessLayer,
    index_id: RegionIndexId,
    expected_rows: usize,
) {
    use common_base::range_read::RangeReader;

    let manager = layer.build_puffin_manager();
    let reader = manager.reader(&index_id).await.unwrap();
    let blob = reader.blob("test.sketch").await.unwrap();
    let reader = blob.reader().await.unwrap();
    let metadata = reader.metadata().await.unwrap();
    let bytes = reader.read(0..metadata.content_length).await.unwrap();
    assert_eq!(bytes.as_ref(), expected_rows.to_le_bytes().as_slice());
}

#[tokio::test]
async fn test_async_compaction_builds_and_manual_rebuild_maintains_sketch() {
    use common_base::Plugins;
    let mut env = TestEnv::new().await;
    let plugins = Plugins::new();
    let provider = Arc::new(RebuildSketchProvider::default());
    plugins.insert::<IndexKindProviderRef>(provider.clone());
    let engine = env
        .create_engine_with_plugins(async_build_mode_config(false), plugins)
        .await;
    let region_id = RegionId::new(1, 1);
    let mut request = CreateRequestBuilder::new()
        .insert_option("sst_format", "flat")
        .build();
    request.column_metadatas[0]
        .column_schema
        .set_inverted_index(true);
    request
        .column_metadatas
        .iter_mut()
        .find(|column| column.column_id == 0)
        .unwrap()
        .column_schema
        .mut_metadata()
        .insert(
            datatypes::schema::HLL_KEY.into(),
            r#"{"precision":10}"#.into(),
        );
    let schema = rows_schema(&request);
    engine
        .handle_request(region_id, RegionRequest::Create(request))
        .await
        .unwrap();
    for start in [0, 2] {
        let rows = build_rows(start, start + 2);
        put_rows(
            &engine,
            region_id,
            Rows {
                schema: schema.clone(),
                rows,
            },
        )
        .await;
        flush_region(&engine, region_id, None).await;
    }
    engine
        .handle_request(
            region_id,
            RegionRequest::BuildIndex(RegionBuildIndexRequest::default()),
        )
        .await
        .unwrap();
    assert_eq!(
        0,
        provider.creates.load(Ordering::Relaxed),
        "manual rebuild must not introduce sketches on flush files"
    );
    engine
        .handle_request(
            region_id,
            RegionRequest::Compact(RegionCompactRequest::default()),
        )
        .await
        .unwrap();
    let region = engine.get_region(region_id).unwrap();
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let files = region.all_manifest_files().await.0;
            if files.len() == 1
                && files[0].indexes.iter().any(|column| {
                    column.created_indexes.iter().any(|kind| {
                        matches!(
                            kind,
                            crate::sst::file::IndexType::HllIndex
                                | crate::sst::file::IndexType::KllIndex
                                | crate::sst::file::IndexType::MgIndex
                        )
                    })
                })
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    let before = region.all_manifest_files().await.0[0].clone();
    assert_eq!(before.index_version, 0);
    assert_tag_inverted_index(&region.access_layer, before.index_id()).await;
    assert_sketch_rows(&region.access_layer, before.index_id(), 4).await;
    let before_inputs = provider.readable_inputs.lock().unwrap().len();
    let before_creates = provider.creates.load(Ordering::Relaxed);
    engine
        .handle_request(
            region_id,
            RegionRequest::BuildIndex(RegionBuildIndexRequest::default()),
        )
        .await
        .unwrap();
    let files = region.all_manifest_files().await.0;
    assert_eq!(before_creates + 1, provider.creates.load(Ordering::Relaxed));
    assert!(files[0].index_version > before.index_version);
    assert_eq!(
        &provider.readable_inputs.lock().unwrap()[before_inputs..],
        &[(before.index_id(), true)],
        "manual rebuild must read the current manifest's committed Puffin version"
    );
    assert!(files[0].indexes.iter().any(|column| {
        column
            .created_indexes
            .contains(&crate::sst::file::IndexType::HllIndex)
    }));
    assert_tag_inverted_index(&region.access_layer, files[0].index_id()).await;
    assert_sketch_rows(&region.access_layer, files[0].index_id(), 4).await;
    engine.stop().await.unwrap();
}

#[tokio::test]
async fn test_rebuild_column_only_index_advances_zero_generation() {
    use crate::sst::file::{ColumnIndexMetadata, IndexType};
    use common_base::Plugins;

    let mut env = TestEnv::new().await;
    let plugins = Plugins::new();
    let provider = Arc::new(RebuildSketchProvider::default());
    plugins.insert::<IndexKindProviderRef>(provider.clone());
    let engine = env
        .create_engine_with_plugins(MitoConfig::default(), plugins)
        .await;
    let region_id = RegionId::new(1, 1);
    let mut request = CreateRequestBuilder::new().build();
    request.column_metadatas[0]
        .column_schema
        .mut_metadata()
        .insert(
            datatypes::schema::HLL_KEY.into(),
            r#"{"precision":10}"#.into(),
        );
    let table_dir = request.table_dir.clone();
    let schema = rows_schema(&request);
    engine
        .handle_request(region_id, RegionRequest::Create(request))
        .await
        .unwrap();
    for start in [0, 2] {
        put_and_flush(&engine, region_id, &schema, start..start + 2).await;
    }
    engine
        .handle_request(
            region_id,
            RegionRequest::Compact(RegionCompactRequest::default()),
        )
        .await
        .unwrap();
    let region = engine.get_region(region_id).unwrap();
    let mut files = region.all_manifest_files().await.0;
    assert_eq!(files.len(), 1);
    let mut before = files.pop().unwrap();
    assert_eq!(before.index_version, 0);
    assert!(before.index_file_size > 0);
    before.available_indexes.clear();
    before.indexes = vec![ColumnIndexMetadata {
        column_id: 0,
        created_indexes: [IndexType::HllIndex].into_iter().collect(),
        ..Default::default()
    }];
    let old_path = location::index_file_path(
        region.access_layer.table_dir(),
        before.index_id(),
        region.access_layer.path_type(),
    );
    let store = region.access_layer.object_store().clone();
    let old_bytes = store.read(&old_path).await.unwrap().to_vec();
    engine
        .edit_region(
            region_id,
            RegionEdit {
                files_to_add: vec![before.clone()],
                ..Default::default()
            },
        )
        .await
        .unwrap();
    reopen_region(&engine, region_id, table_dir, true, HashMap::new()).await;
    let inputs_before = provider.readable_inputs.lock().unwrap().len();
    engine
        .handle_request(
            region_id,
            RegionRequest::BuildIndex(RegionBuildIndexRequest::default()),
        )
        .await
        .unwrap();
    let region = engine.get_region(region_id).unwrap();
    let files = region.all_manifest_files().await.0;
    assert_eq!(files.len(), 1);
    assert_eq!(files[0].file_id, before.file_id);
    assert_eq!(files[0].index_version, 1);
    assert!(
        files[0]
            .indexes
            .iter()
            .any(|column| column.created_indexes.contains(&IndexType::HllIndex))
    );
    assert_eq!(
        &provider.readable_inputs.lock().unwrap()[inputs_before..],
        &[(before.index_id(), true)]
    );
    let new_path = location::index_file_path(
        region.access_layer.table_dir(),
        files[0].index_id(),
        region.access_layer.path_type(),
    );
    assert_ne!(old_path, new_path);
    assert!(store.exists(&new_path).await.unwrap());
    assert_eq!(store.read(&old_path).await.unwrap().to_vec(), old_bytes);
    engine.stop().await.unwrap();
}

#[tokio::test]
async fn test_compaction_without_provider_drops_historical_sketch_indexes() {
    use crate::sst::file::{ColumnIndexMetadata, IndexType};

    let mut env = TestEnv::new().await;
    let engine = env.create_engine(MitoConfig::default()).await;
    let region_id = RegionId::new(1, 1);
    let request = CreateRequestBuilder::new().build_with_index();
    let schema = rows_schema(&request);
    let table_dir = request.table_dir.clone();
    engine
        .handle_request(region_id, RegionRequest::Create(request))
        .await
        .unwrap();
    for start in [0, 2] {
        put_rows(
            &engine,
            region_id,
            Rows {
                schema: schema.clone(),
                rows: build_rows(start, start + 2),
            },
        )
        .await;
        flush_region(&engine, region_id, None).await;
    }
    let region = engine.get_region(region_id).unwrap();
    let mut inputs = region.all_manifest_files().await.0;
    for file in &mut inputs {
        file.available_indexes.push(IndexType::HllIndex);
        file.indexes.push(ColumnIndexMetadata {
            column_id: 0,
            created_indexes: [IndexType::HllIndex].into_iter().collect(),
            ..Default::default()
        });
    }
    engine
        .edit_region(
            region_id,
            RegionEdit {
                files_to_add: inputs,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    // Reload handles so compaction sees the persisted descriptors as well as the manifest.
    reopen_region(&engine, region_id, table_dir, true, HashMap::new()).await;
    let region = engine.get_region(region_id).unwrap();
    let version = region.version();
    let files: Vec<_> = version
        .ssts
        .levels()
        .iter()
        .flat_map(|level| level.files())
        .collect();
    assert_eq!(files.len(), 2);
    assert!(files.iter().all(|file| {
        file.meta_ref()
            .available_indexes
            .contains(&IndexType::HllIndex)
    }));
    drop(version);
    let before: HashMap<_, _> = region
        .all_manifest_files()
        .await
        .0
        .into_iter()
        .map(|file| (file.file_id, file))
        .collect();
    engine
        .handle_request(
            region_id,
            RegionRequest::Compact(RegionCompactRequest::default()),
        )
        .await
        .unwrap();
    let outputs = region.all_manifest_files().await.0;
    assert_eq!(outputs.len(), 1);
    let output = &outputs[0];
    assert!(!before.contains_key(&output.file_id));
    assert_eq!(output.num_rows, 4);
    assert_eq!(
        output.available_indexes.as_slice(),
        &[IndexType::InvertedIndex]
    );
    assert!(
        output
            .indexes
            .iter()
            .all(|column| !column.created_indexes.contains(&IndexType::HllIndex))
    );
    assert_tag_inverted_index(&region.access_layer, output.index_id()).await;
    engine.stop().await.unwrap();
}

#[tokio::test]
async fn test_async_flush_without_sketch_provider_builds_builtin_indexes() {
    let mut env = TestEnv::new().await;
    let plugins = Plugins::new();
    plugins.insert::<IndexKindProviderRef>(Arc::new(RebuildSketchProvider::default()));
    let mut setup_config = async_build_mode_config(false);
    setup_config.index.build_mode = IndexBuildMode::Sync;
    let engine = env.create_engine_with_plugins(setup_config, plugins).await;
    let region_id = RegionId::new(1, 1);
    let mut request = CreateRequestBuilder::new().build_with_index();
    request.column_metadatas[0]
        .column_schema
        .mut_metadata()
        .insert(
            datatypes::schema::HLL_KEY.into(),
            r#"{"precision":10}"#.into(),
        );
    request.column_metadatas[0]
        .column_schema
        .set_skipping_options(&SkippingIndexOptions::new_unchecked(
            1,
            0.0001,
            SkippingIndexType::BloomFilter,
        ))
        .unwrap();
    request.column_metadatas[1].column_schema =
        ColumnSchema::new("field_0", ConcreteDataType::string_datatype(), true);
    request.column_metadatas[1]
        .column_schema
        .set_fulltext_options(&FulltextOptions {
            enable: true,
            ..Default::default()
        })
        .unwrap();
    let rows = |start, end| {
        let mut rows = build_rows(start, end);
        for row in &mut rows {
            row.values[1] = api::v1::Value {
                value_data: Some(api::v1::value::ValueData::StringValue("sample text".into())),
            };
        }
        rows
    };
    let table_dir = request.table_dir.clone();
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
            rows: rows(0, 2),
        },
    )
    .await;
    flush_region(&engine, region_id, None).await;
    let region = engine.get_region(region_id).unwrap();
    let mut historical = region.all_manifest_files().await.0.pop().unwrap();
    historical.available_indexes.push(IndexType::HllIndex);
    engine
        .edit_region(
            region_id,
            RegionEdit {
                files_to_add: vec![historical.clone()],
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let historical = region.all_manifest_files().await.0.pop().unwrap();

    // Reopen without the provider. Neither schema options nor an unrelated
    // historical sketch may prevent built-in indexes on the next flushed file.
    let engine = env
        .reopen_engine(engine, async_build_mode_config(true))
        .await;
    reopen_region(&engine, region_id, table_dir, true, HashMap::new()).await;
    put_rows(
        &engine,
        region_id,
        Rows {
            schema,
            rows: rows(2, 4),
        },
    )
    .await;
    flush_region(&engine, region_id, None).await;
    let region = engine.get_region(region_id).unwrap();
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let files = region.all_manifest_files().await.0;
            if let Some(file) = files.iter().find(|file| file.file_id != historical.file_id)
                && [
                    IndexType::InvertedIndex,
                    IndexType::FulltextIndex,
                    IndexType::BloomFilterIndex,
                ]
                .iter()
                .all(|kind| file.available_indexes.contains(kind))
            {
                assert_eq!(
                    files.iter().find(|file| file.file_id == historical.file_id),
                    Some(&historical)
                );
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("async flush did not publish built-in indexes");
    engine.stop().await.unwrap();
}

#[tokio::test]
async fn test_manual_rebuild_without_required_provider_preserves_sketch_metadata() {
    let mut env = TestEnv::new().await;
    let plugins = Plugins::new();
    plugins.insert::<IndexKindProviderRef>(Arc::new(RebuildSketchProvider {
        memory_limit: Some(1024 * 1024),
        ..Default::default()
    }));
    let mut config = async_build_mode_config(false);
    config.index.build_mode = IndexBuildMode::Sync;
    let engine = env
        .create_engine_with_plugins(config.clone(), plugins)
        .await;
    let region_id = RegionId::new(1, 1);
    let mut request = CreateRequestBuilder::new().build_with_index();
    request.column_metadatas[0]
        .column_schema
        .mut_metadata()
        .insert(
            datatypes::schema::HLL_KEY.into(),
            r#"{"precision":10}"#.into(),
        );
    let table_dir = request.table_dir.clone();
    let schema = rows_schema(&request);
    engine
        .handle_request(region_id, RegionRequest::Create(request))
        .await
        .unwrap();
    put_and_flush(&engine, region_id, &schema, 0..2).await;
    engine
        .handle_request(
            region_id,
            RegionRequest::BuildIndex(RegionBuildIndexRequest::default()),
        )
        .await
        .unwrap();
    let file = engine
        .get_region(region_id)
        .unwrap()
        .all_manifest_files()
        .await
        .0
        .pop()
        .unwrap();
    assert!(file.available_indexes.contains(&IndexType::HllIndex));

    let engine = env.reopen_engine(engine, config).await;
    reopen_region(&engine, region_id, table_dir, true, HashMap::new()).await;
    for _ in 0..2 {
        let error = engine
            .handle_request(
                region_id,
                RegionRequest::BuildIndex(RegionBuildIndexRequest::default()),
            )
            .await
            .unwrap_err();
        assert!(format!("{error:?}").contains("no registered handler"));
        assert_eq!(
            engine
                .get_region(region_id)
                .unwrap()
                .all_manifest_files()
                .await
                .0,
            vec![file.clone()]
        );
    }
    engine.stop().await.unwrap();
}

#[tokio::test]
async fn test_targeted_rebuild_drops_unconfigured_sketch_metadata() {
    let mut env = TestEnv::new().await;
    let mut config = async_build_mode_config(false);
    config.index.build_mode = IndexBuildMode::Sync;
    let engine = env.create_engine(config).await;
    let region_id = RegionId::new(1, 1);
    let request = CreateRequestBuilder::new().build_with_index();
    let schema = rows_schema(&request);
    engine
        .handle_request(region_id, RegionRequest::Create(request))
        .await
        .unwrap();
    for start in [0, 2] {
        put_rows(
            &engine,
            region_id,
            Rows {
                schema: schema.clone(),
                rows: build_rows(start, start + 2),
            },
        )
        .await;
        flush_region(&engine, region_id, None).await;
    }
    let region = engine.get_region(region_id).unwrap();
    let mut files = region.all_manifest_files().await.0;
    assert_eq!(files.len(), 2);
    let target = files.pop().unwrap();
    let mut historical = files.pop().unwrap();
    historical.available_indexes.push(IndexType::HllIndex);
    engine
        .edit_region(
            region_id,
            RegionEdit {
                files_to_add: vec![historical.clone()],
                ..Default::default()
            },
        )
        .await
        .unwrap();

    for file in [&target, &historical] {
        let (result_tx, mut result_rx) = tokio::sync::mpsc::channel(1);
        engine
            .inner
            .workers
            .submit_to_worker(
                region_id,
                crate::request::WorkerRequest::Background {
                    region_id,
                    notify: crate::request::BackgroundNotify::IndexBuildRetry(
                        crate::request::BuildIndexRequest {
                            region_id,
                            build_type: IndexBuildType::SchemaChange,
                            file_metas: vec![file.clone()],
                            result_senders: vec![result_tx],
                        },
                    ),
                },
            )
            .await
            .unwrap();
        let outcome = tokio::time::timeout(Duration::from_secs(10), result_rx.recv())
            .await
            .unwrap()
            .unwrap();
        outcome.unwrap();
        if file.file_id == target.file_id {
            let current = region.all_manifest_files().await.0;
            let unrelated = current
                .iter()
                .find(|file| file.file_id == historical.file_id)
                .unwrap();
            assert_eq!(unrelated.available_indexes, historical.available_indexes);
            assert_eq!(unrelated.index_version, historical.index_version);
        }
    }
    let current = region.all_manifest_files().await.0;
    assert!(
        current
            .iter()
            .find(|file| file.file_id == target.file_id)
            .unwrap()
            .available_indexes
            .contains(&IndexType::InvertedIndex)
    );
    let historical_current = current
        .iter()
        .find(|file| file.file_id == historical.file_id)
        .unwrap();
    assert_eq!(
        historical_current.available_indexes.as_slice(),
        &[IndexType::InvertedIndex]
    );
    assert!(historical_current.index_version > historical.index_version);
    engine.stop().await.unwrap();
}

#[tokio::test]
async fn test_manual_rebuild_plan_failure_returns_before_scheduling() {
    let mut env = TestEnv::new().await;
    let plugins = Plugins::new();
    let provider = Arc::new(RebuildSketchProvider {
        fail_manual_plan: true,
        ..Default::default()
    });
    plugins.insert::<IndexKindProviderRef>(provider.clone());
    let engine = env
        .create_engine_with_plugins(async_build_mode_config(false), plugins)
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
            schema,
            rows: build_rows(0, 2),
        },
    )
    .await;
    flush_region(&engine, region_id, None).await;
    let region = engine.get_region(region_id).unwrap();
    let before = region.all_manifest_files().await.0;
    assert_eq!(before.len(), 1);
    let error = engine
        .handle_request(
            region_id,
            RegionRequest::BuildIndex(RegionBuildIndexRequest::default()),
        )
        .await
        .unwrap_err();
    assert!(format!("{error:?}").contains("injected manual plan failure"));
    // Selection and task preparation would each plan again; only entry preflight ran.
    assert_eq!(provider.manual_plans.load(Ordering::Relaxed), 1);
    assert_eq!(provider.creates.load(Ordering::Relaxed), 0);
    assert_eq!(region.all_manifest_files().await.0, before);
    engine.stop().await.unwrap();
}

#[tokio::test]
async fn test_manual_rebuild_reports_budget_discard_of_new_plugin() {
    let mut env = TestEnv::new().await;
    let plugins = Plugins::new();
    let provider = Arc::new(RebuildSketchProvider {
        memory_limit: Some(1),
        ..Default::default()
    });
    plugins.insert::<IndexKindProviderRef>(provider.clone());
    let engine = env
        .create_engine_with_plugins(async_build_mode_config(false), plugins)
        .await;
    let region_id = RegionId::new(1, 1);
    let mut request = CreateRequestBuilder::new().build();
    request.column_metadatas[0]
        .column_schema
        .set_inverted_index(true);
    request.column_metadatas[0]
        .column_schema
        .mut_metadata()
        .insert(
            datatypes::schema::HLL_KEY.into(),
            r#"{"precision":10}"#.into(),
        );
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
            rows: build_rows(0, 2),
        },
    )
    .await;
    flush_region(&engine, region_id, None).await;
    let error = engine
        .handle_request(
            region_id,
            RegionRequest::BuildIndex(RegionBuildIndexRequest::default()),
        )
        .await
        .unwrap_err();
    assert!(
        error.to_string().contains("Index build did not complete"),
        "{error:?}"
    );
    assert_eq!(error.status_code(), StatusCode::IllegalState);
    assert_eq!(provider.creates.load(Ordering::Relaxed), 1);
    let region = engine.get_region(region_id).unwrap();
    let files = region.all_manifest_files().await.0;
    assert_eq!(files.len(), 1);
    assert!(!files[0].available_indexes.contains(&IndexType::HllIndex));
    assert!(
        files[0]
            .available_indexes
            .contains(&IndexType::InvertedIndex)
    );
    engine.stop().await.unwrap();
}

/// Tests that the worker applies an index publication of a region, and serves other regions,
/// while a graceful downgrade of that region waits for the pending checkpoint.
#[tokio::test(flavor = "multi_thread")]
async fn test_worker_serves_regions_while_downgrade_waits_for_checkpoint() {
    let (blocker, mock_layer) = CheckpointTaskBlocker::block_cleanup();
    let mut env =
        TestEnv::with_prefix("test_worker_serves_regions_while_downgrade_waits_for_checkpoint_")
            .await
            .with_mock_layer(mock_layer);
    let gate = Arc::new(IndexPublicationGate::new(
        IndexPublicationPhase::AfterManifestCommit,
    ));
    let mut config = async_build_mode_config(true);
    config.num_workers = 1;
    config.manifest_checkpoint_distance = 1;
    let engine = env
        .create_engine_with(config, None, Some(gate.clone()), None)
        .await;

    let region_id = RegionId::new(1, 1);
    let other_region_id = RegionId::new(2, 1);
    for (id, table_dir) in [(region_id, "test"), (other_region_id, "other")] {
        env.get_schema_metadata_manager()
            .register_region_table_info(
                id.table_id(),
                "test_table",
                "test_catalog",
                "test_schema",
                None,
                env.get_kv_backend(),
            )
            .await;
        let request = CreateRequestBuilder::new()
            .table_dir(table_dir)
            .build_with_index();
        engine
            .handle_request(id, RegionRequest::Create(request))
            .await
            .unwrap();
    }
    let column_schemas = rows_schema(&CreateRequestBuilder::new().build_with_index());

    // The flush commit starts a checkpoint whose cleanup blocks. The index build of the flushed
    // file then commits its own manifest version and stops before notifying the worker.
    put_and_flush(&engine, region_id, &column_schemas, 0..20).await;
    tokio::time::timeout(Duration::from_secs(10), blocker.wait_until_blocked())
        .await
        .expect("checkpoint cleanup did not start");
    tokio::time::timeout(Duration::from_secs(10), gate.wait_entered(1))
        .await
        .expect("index build did not commit the manifest");

    let region = engine.get_region(region_id).unwrap();
    let wait_started = region
        .manifest_ctx
        .manifest_manager
        .read()
        .await
        .checkpointer()
        .pending_checkpoint_wait_started();
    // Register before starting the transition so the notification cannot be lost.
    let wait_started = wait_started.notified();
    let engine_for_downgrade = engine.clone();
    let downgrade = tokio::spawn(async move {
        engine_for_downgrade
            .set_region_role_state_gracefully(region_id, SettableRegionRoleState::DowngradingLeader)
            .await
    });
    tokio::time::timeout(Duration::from_secs(5), wait_started)
        .await
        .expect("downgrade did not start waiting for the checkpoint");

    // The worker handles the index publication of the downgrading region, which reads its
    // manifest, and then a write to the other region.
    gate.release(1);
    tokio::time::timeout(Duration::from_secs(10), gate.wait_finished(1))
        .await
        .expect("worker did not apply the index publication");
    tokio::time::timeout(
        Duration::from_secs(5),
        put_rows(
            &engine,
            other_region_id,
            Rows {
                schema: column_schemas.clone(),
                rows: build_rows(0, 1),
            },
        ),
    )
    .await
    .expect("write to another region on the same worker blocked");
    assert!(
        !downgrade.is_finished(),
        "downgrade returned before checkpoint cleanup finished"
    );

    blocker.release();
    let response = tokio::time::timeout(Duration::from_secs(10), downgrade)
        .await
        .expect("downgrade did not finish")
        .unwrap()
        .unwrap();
    assert!(matches!(response, SetRegionRoleStateResponse::Success(_)));
}
