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

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use datafusion::catalog::Session;
use datafusion::datasource::TableProvider;
use datafusion::logical_expr::{Expr, TableType};
use datafusion::physical_plan::expressions::Column;
use datafusion::physical_plan::expressions::{DynamicFilterPhysicalExpr, lit as physical_lit};
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::physical_plan::{
    ExecutionPlan, StatisticsArgs, StatisticsContext, collect, displayable,
};
use datafusion::prelude::SessionContext;
use datafusion_common::ScalarValue;
use datafusion_common::stats::Precision;
use datafusion_expr::{col, lit};
use datatypes::arrow::datatypes::SchemaRef;
use object_store::layers::mock::MockLayerBuilder;
use store_api::region_engine::RegionEngine;
use store_api::region_request::{RegionDeleteRequest, RegionPutRequest, RegionRequest};
use store_api::storage::{RegionId, ScanRequest, TimeSeriesRowSelector};
use table::table::scan::RegionScanExec;

use crate::config::MitoConfig;
use crate::engine::compaction_test::{compact, delete_and_flush, put_and_flush};
use crate::test_util::{self, CreateRequestBuilder, TestEnv};

/// Exercises DataFusion's normal SQL physical optimizer over a real Mito scan.
/// GreptimeDB's SQL-to-count hint is covered separately by ScanHintRule tests.
#[derive(Debug)]
struct CountTable {
    plan: Arc<dyn ExecutionPlan>,
}

#[async_trait]
impl TableProvider for CountTable {
    fn schema(&self) -> SchemaRef {
        self.plan.schema()
    }
    fn table_type(&self) -> TableType {
        TableType::Base
    }
    async fn scan(
        &self,
        _state: &dyn Session,
        projection: Option<&Vec<usize>>,
        _filters: &[Expr],
        _limit: Option<usize>,
    ) -> datafusion_common::Result<Arc<dyn ExecutionPlan>> {
        if let Some(projection) = projection {
            let schema = self.plan.schema();
            let exprs: Vec<(Arc<dyn datafusion::physical_plan::PhysicalExpr>, String)> = projection
                .iter()
                .map(|index| {
                    let name = schema.field(*index).name();
                    (Arc::new(Column::new(name, *index)) as _, name.clone())
                })
                .collect();
            Ok(Arc::new(ProjectionExec::try_new(exprs, self.plan.clone())?))
        } else {
            Ok(self.plan.clone())
        }
    }
}

#[tokio::test]
async fn test_metadata_aggr_compaction_sql_and_fallback() {
    run_compaction_sql_and_fallback("last_row").await;
}

/// Compaction certifies LastNonNull outputs once delete barriers are removed.
#[tokio::test]
async fn test_metadata_aggr_compaction_sql_and_fallback_last_non_null() {
    run_compaction_sql_and_fallback("last_non_null").await;
}

async fn run_compaction_sql_and_fallback(merge_mode: &str) {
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
    let config = MitoConfig {
        experimental_metadata_aggr: true,
        min_compaction_interval: Duration::from_secs(3600),
        schedule_compaction_after_edit: false,
        ..Default::default()
    };
    let engine = env.create_engine(config.clone()).await;
    let region_id = RegionId::new(1, 1);
    env.get_schema_metadata_manager()
        .register_region_table_info(
            region_id.table_id(),
            "count_test",
            "greptime",
            "public",
            None,
            env.get_kv_backend(),
        )
        .await;
    let create = CreateRequestBuilder::new()
        .insert_option("merge_mode", merge_mode)
        .insert_option("compaction.type", "twcs")
        .insert_option("compaction.twcs.trigger_file_num", "2")
        .build();
    let schema = test_util::rows_schema(&create);
    let table_dir = create.table_dir.clone();
    let options = create.options.clone();
    engine
        .handle_request(region_id, RegionRequest::Create(create))
        .await
        .unwrap();
    for range in [0..5, 2..7, 0..3] {
        put_and_flush(&engine, region_id, &schema, range).await;
    }
    delete_and_flush(&engine, region_id, &schema, 1..2).await;
    let request = ScanRequest {
        metadata_aggr_hint: true,
        ..Default::default()
    };
    let scanner = engine
        .handle_query(region_id, request.clone())
        .await
        .unwrap();
    assert_eq!(
        scanner.properties().exact_num_rows(),
        None,
        "overlapping flush outputs may share rows"
    );
    compact(&engine, region_id).await;
    let region = engine.get_region(region_id).unwrap();
    let version = region.version();
    let files = version
        .ssts
        .levels()
        .iter()
        .flat_map(|level| level.files.values())
        .collect::<Vec<_>>();
    assert_eq!(files.len(), 1);
    assert_eq!(files[0].meta_ref().num_rows, 6);
    drop(version);
    drop(region);

    // Verify the capability survives manifest persistence and reopening.
    test_util::reopen_region(&engine, region_id, table_dir, true, options).await;
    // Only hinted COUNT scans prepare a count.
    let ordinary = engine
        .handle_query(region_id, ScanRequest::default())
        .await
        .unwrap();
    assert_eq!(ordinary.properties().exact_num_rows(), None);
    drop(ordinary);
    // The first count may load the file's Parquet metadata. Later ones are
    // served from the SST metadata cache without opening the SST.
    let scanner = engine
        .handle_query(region_id, request.clone())
        .await
        .unwrap();
    assert_eq!(scanner.properties().exact_num_rows(), Some(6));
    drop(scanner);
    reads.store(0, Ordering::Relaxed);
    let scanner = engine
        .handle_query(region_id, request.clone())
        .await
        .unwrap();
    assert_eq!(scanner.properties().exact_num_rows(), Some(6));
    let scan: Arc<dyn ExecutionPlan> =
        Arc::new(RegionScanExec::new(scanner, request.clone(), None).unwrap());
    let ctx = SessionContext::new();
    ctx.register_table("t", Arc::new(CountTable { plan: scan }))
        .unwrap();
    let df = ctx.sql("SELECT count(*) FROM t").await.unwrap();
    let plan = df.create_physical_plan().await.unwrap();
    let text = displayable(plan.as_ref()).indent(true).to_string();
    assert!(text.contains("PlaceholderRowExec"), "{text}");
    let batches = collect(plan, ctx.task_ctx()).await.unwrap();
    assert_eq!(
        ScalarValue::try_from_array(batches[0].column(0), 0).unwrap(),
        ScalarValue::Int64(Some(6))
    );
    assert_eq!(
        reads.load(Ordering::Relaxed),
        0,
        "optimized COUNT must not open any SST"
    );

    let ts = |v| lit(ScalarValue::TimestampMillisecond(Some(v), None));
    for (filters, expected) in [
        (
            vec![col("ts").gt_eq(ts(0)).and(col("ts").lt(ts(7000)))],
            Some(6),
        ),
        (vec![col("ts").lt(ts(3000))], None),
        (vec![col("ts").gt(ts(7000))], Some(0)),
    ] {
        let scanner = engine
            .handle_query(
                region_id,
                ScanRequest {
                    filters,
                    ..request.clone()
                },
            )
            .await
            .unwrap();
        assert_eq!(scanner.properties().exact_num_rows(), expected);
    }

    // A new deletion in memory invalidates the complete count; ordinary scan
    // still resolves the tombstone against the compacted file.
    engine
        .handle_request(
            region_id,
            RegionRequest::Delete(RegionDeleteRequest {
                rows: api::v1::Rows {
                    schema: schema.clone(),
                    rows: test_util::build_rows_for_key("a", 2, 3, 0),
                },
                hint: None,
                partition_expr_version: None,
            }),
        )
        .await
        .unwrap();
    let scanner = engine
        .handle_query(region_id, request.clone())
        .await
        .unwrap();
    assert_eq!(scanner.properties().exact_num_rows(), None);
    let baseline = common_recordbatch::RecordBatches::try_collect(
        engine
            .scan_to_stream(region_id, ScanRequest::default())
            .await
            .unwrap(),
    )
    .await
    .unwrap();
    assert_eq!(
        baseline.iter().map(|batch| batch.num_rows()).sum::<usize>(),
        5
    );
    // Ordinary writes retain their original behavior.
    engine
        .handle_request(
            region_id,
            RegionRequest::Put(RegionPutRequest {
                rows: api::v1::Rows {
                    schema,
                    rows: test_util::build_rows_for_key("a", 2, 3, 0),
                },
                hint: None,
                partition_expr_version: None,
                skip_wal: false,
            }),
        )
        .await
        .unwrap();
    engine.stop().await.unwrap();
}

/// Deletions are read from the SST's `__op_type` statistics: a flushed file
/// without overlaps is exact unless it holds a delete marker.
#[tokio::test]
async fn test_metadata_aggr_reads_deletes_from_sst_statistics() {
    let mut env = TestEnv::new().await;
    let engine = env
        .create_engine(MitoConfig {
            experimental_metadata_aggr: true,
            ..Default::default()
        })
        .await;
    let request = ScanRequest {
        metadata_aggr_hint: true,
        ..Default::default()
    };
    for (region_id, delete) in [(RegionId::new(1, 1), false), (RegionId::new(1, 2), true)] {
        let create = CreateRequestBuilder::new().build();
        let schema = test_util::rows_schema(&create);
        engine
            .handle_request(region_id, RegionRequest::Create(create))
            .await
            .unwrap();
        test_util::put_rows(
            &engine,
            region_id,
            api::v1::Rows {
                schema: schema.clone(),
                rows: test_util::build_rows_for_key("a", 0, 5, 0),
            },
        )
        .await;
        if delete {
            // The tombstone of a missing row is flushed into the same file.
            engine
                .handle_request(
                    region_id,
                    RegionRequest::Delete(RegionDeleteRequest {
                        rows: api::v1::Rows {
                            schema: schema.clone(),
                            rows: test_util::build_rows_for_key("a", 10, 11, 0),
                        },
                        hint: None,
                        partition_expr_version: None,
                    }),
                )
                .await
                .unwrap();
        }
        test_util::flush_region(&engine, region_id, None).await;
        let region = engine.get_region(region_id).unwrap();
        let num_files = region.version().ssts.levels()[0].files.len();
        assert_eq!(num_files, 1);

        let scanner = engine
            .handle_query(region_id, request.clone())
            .await
            .unwrap();
        assert_eq!(
            scanner.properties().exact_num_rows(),
            (!delete).then_some(5),
            "delete={delete}"
        );
        let rows = common_recordbatch::RecordBatches::try_collect(
            engine
                .scan_to_stream(region_id, ScanRequest::default())
                .await
                .unwrap(),
        )
        .await
        .unwrap();
        assert_eq!(rows.iter().map(|batch| batch.num_rows()).sum::<usize>(), 5);
    }
    engine.stop().await.unwrap();
}

#[rstest::rstest]
#[case::marked(true)]
#[case::unmarked(false)]
#[tokio::test]
async fn test_metadata_aggr_replacement_with_duplicate_rows_falls_back(#[case] marked: bool) {
    use bytes::Bytes;
    use datatypes::arrow::array::UInt32Array;
    use datatypes::arrow::compute::take_record_batch;
    use parquet::arrow::ArrowWriter;
    use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
    use parquet::file::properties::WriterProperties;
    use store_api::storage::FileId;

    use crate::manifest::action::RegionEdit;
    use crate::sst::parquet::PARQUET_METADATA_KEY;
    use crate::sst::parquet::metadata::DEDUPED_SST_KEY;

    let mut env = TestEnv::new().await;
    let engine = env
        .create_engine(MitoConfig {
            experimental_metadata_aggr: true,
            schedule_compaction_after_edit: false,
            min_compaction_interval: Duration::from_secs(3600),
            ..Default::default()
        })
        .await;
    let region_id = RegionId::new(1, 1);
    let create = CreateRequestBuilder::new()
        .insert_option("compaction.type", "twcs")
        .insert_option("compaction.twcs.time_window", "1h")
        .insert_option("compaction.twcs.trigger_file_num", "2")
        .build();
    let table_dir = create.table_dir.clone();
    let path_type = create.path_type;
    let options = create.options.clone();
    let schema = test_util::rows_schema(&create);
    engine
        .handle_request(region_id, RegionRequest::Create(create))
        .await
        .unwrap();
    put_and_flush(&engine, region_id, &schema, 0..3).await;
    put_and_flush(&engine, region_id, &schema, 10..13).await;
    let request = ScanRequest {
        metadata_aggr_hint: true,
        ..Default::default()
    };
    let scan = engine
        .handle_query(region_id, request.clone())
        .await
        .unwrap();
    assert_eq!(scan.properties().exact_num_rows(), Some(6));
    drop(scan);

    let region = engine.get_region(region_id).unwrap();
    let version = region.version();
    let file = version.ssts.levels()[0]
        .files
        .values()
        .min_by_key(|file| file.time_range().0)
        .unwrap();
    let store = region.access_layer.object_store();
    let bytes = store
        .read(&file.file_path(&table_dir, path_type))
        .await
        .unwrap()
        .to_bytes();
    let reader = ParquetRecordBatchReaderBuilder::try_new(bytes).unwrap();
    let entries = reader
        .metadata()
        .file_metadata()
        .key_value_metadata()
        .unwrap();
    assert!(entries.iter().any(|entry| entry.key == DEDUPED_SST_KEY));
    let entries = entries
        .iter()
        .filter(|entry| {
            entry.key == PARQUET_METADATA_KEY || (marked && entry.key == DEDUPED_SST_KEY)
        })
        .cloned()
        .collect();
    let batch = reader.build().unwrap().next().unwrap().unwrap();
    // Preserve physical row count and time bounds, but replace the middle row
    // with a second put for the first row's (primary key, timestamp).
    let duplicate = take_record_batch(&batch, &UInt32Array::from(vec![0, 0, 2])).unwrap();
    let mut replacement_bytes = Vec::new();
    let props = WriterProperties::builder()
        .set_key_value_metadata(Some(entries))
        .build();
    let mut writer =
        ArrowWriter::try_new(&mut replacement_bytes, duplicate.schema(), Some(props)).unwrap();
    writer.write(&duplicate).unwrap();
    writer.close().unwrap();
    let replacement = crate::sst::file::FileMeta {
        file_id: FileId::random(),
        file_size: replacement_bytes.len() as u64,
        dedup_marker_trusted: true,
        ..file.meta_ref().clone()
    };
    let replacement_id = replacement.file_id;
    store
        .write(
            &replacement.file_path(&table_dir, path_type),
            Bytes::from(replacement_bytes),
        )
        .await
        .unwrap();
    engine
        .edit_region(
            region_id,
            RegionEdit {
                files_to_add: vec![replacement],
                files_to_remove: vec![file.meta_ref().clone()],
                ..Default::default()
            },
        )
        .await
        .unwrap();

    for reopened in [false, true] {
        if reopened {
            test_util::reopen_region(&engine, region_id, table_dir.clone(), true, options.clone())
                .await;
        }
        let region = engine.get_region(region_id).unwrap();
        let manifest = region.manifest_ctx.manifest().await;
        assert!(!manifest.files[&replacement_id].dedup_marker_trusted);
        let scan = engine
            .handle_query(region_id, request.clone())
            .await
            .unwrap();
        assert_eq!(scan.properties().exact_num_rows(), None);
        for request in [request.clone(), ScanRequest::default()] {
            let rows = common_recordbatch::RecordBatches::try_collect(
                engine.scan_to_stream(region_id, request).await.unwrap(),
            )
            .await
            .unwrap();
            assert_eq!(rows.iter().map(|batch| batch.num_rows()).sum::<usize>(), 5);
        }
    }

    compact(&engine, region_id).await;
    let region = engine.get_region(region_id).unwrap();
    let manifest = region.manifest_ctx.manifest().await;
    assert!(!manifest.files.contains_key(&replacement_id));
    assert_eq!(manifest.files.len(), 1);
    assert!(manifest.files.values().next().unwrap().dedup_marker_trusted);
    let scan = engine.handle_query(region_id, request).await.unwrap();
    assert_eq!(scan.properties().exact_num_rows(), Some(5));
    engine.stop().await.unwrap();
}

#[rstest::rstest]
#[case::after_flush(false)]
#[case::before_flush_notification(true)]
#[tokio::test]
async fn test_metadata_aggr_external_reimport_revokes_trust_on_indexed_sst(
    #[case] delay_flush_notification: bool,
) {
    use common_base::Plugins;
    use store_api::ManifestVersion;
    use tokio::sync::Notify;

    use crate::engine::region_hook::{RegionHook, RegionHookRef};
    use crate::manifest::action::{RegionEdit, RegionMetaAction, RegionMetaActionList};

    #[derive(Debug, Default)]
    struct PauseFlushPublication {
        committed: Notify,
        resume: Notify,
    }

    #[async_trait]
    impl RegionHook for PauseFlushPublication {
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
    let hook = Arc::new(PauseFlushPublication::default());
    if delay_flush_notification {
        plugins.insert(hook.clone() as RegionHookRef);
    }
    let engine = env
        .create_engine_with_plugins(
            MitoConfig {
                experimental_metadata_aggr: true,
                schedule_compaction_after_edit: false,
                ..Default::default()
            },
            plugins,
        )
        .await;
    let region_id = RegionId::new(1, 1);
    let create = CreateRequestBuilder::new().build_with_index();
    let schema = test_util::rows_schema(&create);
    let table_dir = create.table_dir.clone();
    let options = create.options.clone();
    engine
        .handle_request(region_id, RegionRequest::Create(create))
        .await
        .unwrap();
    test_util::put_rows(
        &engine,
        region_id,
        api::v1::Rows {
            schema,
            rows: test_util::build_rows_for_key("a", 0, 3, 0),
        },
    )
    .await;
    let pending_flush = if delay_flush_notification {
        let engine = engine.clone();
        let task =
            tokio::spawn(async move { test_util::flush_region(&engine, region_id, None).await });
        tokio::time::timeout(Duration::from_secs(10), hook.committed.notified())
            .await
            .unwrap();
        Some(task)
    } else {
        test_util::flush_region(&engine, region_id, None).await;
        None
    };

    let region = engine.get_region(region_id).unwrap();
    let manifest = region.manifest_ctx.manifest().await;
    let file = manifest.files.values().next().unwrap().as_ref().clone();
    assert!(file.dedup_marker_trusted && file.exists_index());
    let request = ScanRequest {
        metadata_aggr_hint: true,
        ..Default::default()
    };
    if pending_flush.is_none() {
        let scan = engine
            .handle_query(region_id, request.clone())
            .await
            .unwrap();
        assert_eq!(scan.properties().exact_num_rows(), Some(3));
    }

    let imported = engine
        .edit_region(
            region_id,
            RegionEdit {
                files_to_add: vec![file.clone()],
                ..Default::default()
            },
        )
        .await;
    if let Some(task) = pending_flush {
        hook.resume.notify_one();
        task.await.unwrap();
    }
    imported.unwrap();
    for reopened in [false, true] {
        if reopened {
            test_util::reopen_region(&engine, region_id, table_dir.clone(), true, options.clone())
                .await;
        }
        let region = engine.get_region(region_id).unwrap();
        let manifest = region.manifest_ctx.manifest().await;
        let version = region.version();
        let handle = &version.ssts.levels()[0].files[&file.file_id];
        assert!(!manifest.files[&file.file_id].dedup_marker_trusted);
        assert!(!handle.dedup_marker_trusted());
        assert_eq!(handle.index_id(), file.index_id());
        let scan = engine
            .handle_query(region_id, request.clone())
            .await
            .unwrap();
        assert_eq!(scan.properties().exact_num_rows(), None);
        let rows = common_recordbatch::RecordBatches::try_collect(
            engine
                .scan_to_stream(region_id, request.clone())
                .await
                .unwrap(),
        )
        .await
        .unwrap();
        assert_eq!(rows.iter().map(|batch| batch.num_rows()).sum::<usize>(), 3);
    }
    engine.stop().await.unwrap();
}

#[tokio::test]
async fn test_metadata_aggr_falls_back_after_legacy_checkpoint_rewrite() {
    use std::collections::HashMap;
    use std::num::NonZeroU64;

    use serde::{Deserialize, Serialize};
    use store_api::storage::FileId;

    use crate::manifest::action::RegionCheckpoint;
    use crate::sst::file::{ColumnIndexMetadata, FileFormat, FileTimeRange, IndexTypes};

    // Freeze the old file schema so re-encoding drops fields an old binary
    // would ignore, even if the current deserializer understands them.
    #[derive(Deserialize, Serialize)]
    struct LegacyFileMeta {
        region_id: RegionId,
        file_id: FileId,
        time_range: FileTimeRange,
        level: u8,
        file_size: u64,
        max_row_group_uncompressed_size: u64,
        #[serde(skip_serializing_if = "Option::is_none")]
        max_row_group_decoded_size: Option<u64>,
        available_indexes: IndexTypes,
        indexes: Vec<ColumnIndexMetadata>,
        index_file_size: u64,
        index_version: u64,
        num_rows: u64,
        num_row_groups: u64,
        sequence: Option<NonZeroU64>,
        partition_expr: Option<String>,
        num_series: u64,
        #[serde(skip_serializing_if = "Option::is_none")]
        primary_key_min: Option<String>,
        #[serde(skip_serializing_if = "Option::is_none")]
        primary_key_max: Option<String>,
        #[serde(skip_serializing_if = "Option::is_none")]
        preserve_row_sequence: Option<bool>,
        #[serde(skip_serializing_if = "Option::is_none")]
        format: Option<FileFormat>,
    }

    #[derive(Deserialize, Serialize)]
    struct LegacyManifest {
        files: HashMap<FileId, LegacyFileMeta>,
        #[serde(flatten)]
        other_fields: serde_json::Map<String, serde_json::Value>,
    }

    let mut env = TestEnv::new().await;
    let engine = env
        .create_engine(MitoConfig {
            experimental_metadata_aggr: true,
            manifest_checkpoint_distance: 0,
            ..Default::default()
        })
        .await;
    let region_id = RegionId::new(1, 1);
    let create = CreateRequestBuilder::new().build();
    let schema = test_util::rows_schema(&create);
    let table_dir = create.table_dir.clone();
    let options = create.options.clone();
    engine
        .handle_request(region_id, RegionRequest::Create(create))
        .await
        .unwrap();
    put_and_flush(&engine, region_id, &schema, 0..3).await;

    let request = ScanRequest {
        filters: vec![col("ts").lt(lit(ScalarValue::TimestampMillisecond(Some(5000), None)))],
        metadata_aggr_hint: true,
        ..Default::default()
    };
    {
        let scan = engine
            .handle_query(region_id, request.clone())
            .await
            .unwrap();
        assert_eq!(scan.properties().exact_num_rows(), Some(3));
    }

    let (version, mut file) = {
        let region = engine.get_region(region_id).unwrap();
        let manager = region.manifest_ctx.manifest_manager.read().await;
        let manifest = manager.manifest();
        let version = manifest.manifest_version;
        assert_eq!(manifest.files.len(), 1);
        let file = manifest.files.values().next().unwrap().as_ref().clone();
        assert!(file.dedup_marker_trusted);
        assert!(
            file.row_sequence_provenance.is_some(),
            "the flush stamped a uniform sequence, so the file states its bound"
        );
        let legacy: LegacyManifest =
            serde_json::from_value(serde_json::to_value(manifest.as_ref()).unwrap()).unwrap();
        let bytes = serde_json::to_vec(&serde_json::json!({
            "last_version": version,
            "compacted_actions": version + 1,
            "checkpoint": legacy,
        }))
        .unwrap();

        let mut store = manager.store();
        store.save_checkpoint(version, &bytes).await.unwrap();
        let (loaded_version, loaded_bytes) = store.load_last_checkpoint().await.unwrap().unwrap();
        assert_eq!(loaded_version, version);
        assert_eq!(
            RegionCheckpoint::decode(&loaded_bytes)
                .unwrap()
                .last_version,
            version
        );
        assert!(
            !std::str::from_utf8(&loaded_bytes)
                .unwrap()
                .contains("\"dedup_marker_trusted\"")
        );
        assert!(
            !std::str::from_utf8(&loaded_bytes)
                .unwrap()
                .contains("\"row_sequence_provenance\"")
        );
        (version, file)
    };

    test_util::reopen_region(&engine, region_id, table_dir, true, options).await;
    let region = engine.get_region(region_id).unwrap();
    let recovered = region.manifest_ctx.manifest().await;
    assert_eq!(recovered.manifest_version, version);
    file.dedup_marker_trusted = false;
    // The frozen legacy schema predates `row_sequence_provenance`, so the rewritten checkpoint
    // carries no statement and the reopened region sees an unproved file.
    file.row_sequence_provenance = None;
    assert_eq!(recovered.files[&file.file_id].as_ref(), &file);

    let scan = engine
        .handle_query(region_id, request.clone())
        .await
        .unwrap();
    assert_eq!(scan.properties().exact_num_rows(), None);
    for request in [request, ScanRequest::default()] {
        let rows = common_recordbatch::RecordBatches::try_collect(
            engine.scan_to_stream(region_id, request).await.unwrap(),
        )
        .await
        .unwrap();
        assert_eq!(rows.iter().map(|batch| batch.num_rows()).sum::<usize>(), 3);
    }
    engine.stop().await.unwrap();
}

#[rstest::rstest]
#[case::non_append_key_filter(false, false, "b", 1)]
#[case::append_time_filter(true, false, "a", 2)]
#[case::key_overlap(false, true, "b", 1)]
#[case::time_overlap(false, true, "a", 2)]
#[tokio::test]
async fn test_metadata_aggr_replacement_with_stale_bounds_falls_back(
    #[case] append: bool,
    #[case] keep_second_file: bool,
    #[case] replacement_key: &str,
    #[case] replacement_second: usize,
) {
    use store_api::region_request::RegionOpenRequest;

    use crate::manifest::action::RegionEdit;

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
    let config = MitoConfig {
        experimental_metadata_aggr: true,
        // Isolate query I/O from the background preloader on region open.
        preload_index_cache: false,
        schedule_compaction_after_edit: false,
        ..Default::default()
    };
    let engine = env.create_engine(config.clone()).await;
    let region_id = RegionId::new(1, 1);
    let create = CreateRequestBuilder::new()
        .insert_option("append_mode", if append { "true" } else { "false" })
        .build();
    let table_dir = create.table_dir.clone();
    let path_type = create.path_type;
    let schema = test_util::rows_schema(&create);
    engine
        .handle_request(region_id, RegionRequest::Create(create))
        .await
        .unwrap();
    let region = engine.get_region(region_id).unwrap();
    let store = region.access_layer.object_store().clone();

    let put = |key, second| api::v1::Rows {
        schema: schema.clone(),
        rows: test_util::build_rows_for_key(key, second, second + 1, 0),
    };
    test_util::put_rows(&engine, region_id, put("a", 1)).await;
    test_util::flush_region(&engine, region_id, None).await;
    let old_file = region.version().ssts.levels()[0]
        .files
        .values()
        .next()
        .unwrap()
        .clone();
    let ts = || lit(ScalarValue::TimestampMillisecond(Some(1500), None));
    let changed_time = replacement_second != 1;
    let filters = if keep_second_file {
        vec![]
    } else if changed_time {
        vec![col("ts").lt_eq(ts())]
    } else {
        vec![col("tag_0").eq(lit("a"))]
    };
    let request = ScanRequest {
        filters,
        metadata_aggr_hint: true,
        ..Default::default()
    };
    let time_pruned_request = ScanRequest {
        filters: vec![col("ts").gt_eq(ts())],
        ..request.clone()
    };
    if !keep_second_file {
        let scan = engine
            .handle_query(region_id, request.clone())
            .await
            .unwrap();
        assert_eq!(scan.properties().exact_num_rows(), Some(1));
        if changed_time {
            let scan = engine
                .handle_query(region_id, time_pruned_request.clone())
                .await
                .unwrap();
            assert_eq!(scan.properties().exact_num_rows(), Some(0));
        }
    }

    test_util::put_rows(&engine, region_id, put(replacement_key, replacement_second)).await;
    test_util::flush_region(&engine, region_id, None).await;
    let second_file = region.version().ssts.levels()[0]
        .files
        .values()
        .find(|file| file.file_id() != old_file.file_id())
        .unwrap()
        .clone();
    if keep_second_file {
        let scan = engine
            .handle_query(region_id, request.clone())
            .await
            .unwrap();
        assert_eq!(scan.properties().exact_num_rows(), Some(2));
    }

    let bytes = store
        .read(&second_file.file_path(&table_dir, path_type))
        .await
        .unwrap();
    let replacement = crate::sst::file::FileMeta {
        file_size: bytes.len() as u64,
        ..old_file.meta_ref().clone()
    };
    // Reproduce an older sst-replace edit that kept its file ID and manifest bounds.
    store
        .write(&replacement.file_path(&table_dir, path_type), bytes)
        .await
        .unwrap();
    engine
        .edit_region(
            region_id,
            RegionEdit {
                files_to_add: vec![replacement],
                files_to_remove: if keep_second_file {
                    vec![]
                } else {
                    vec![second_file.meta_ref().clone()]
                },
                ..Default::default()
            },
        )
        .await
        .unwrap();

    let engine = env.reopen_engine(engine, config).await;
    engine
        .handle_request(
            region_id,
            RegionRequest::Open(RegionOpenRequest {
                engine: String::new(),
                table_dir,
                path_type,
                options: Default::default(),
                skip_wal_replay: false,
                checkpoint: None,
                requirements: Default::default(),
            }),
        )
        .await
        .unwrap();
    if !keep_second_file && changed_time {
        // Time pruning uses the manifest just as the ordinary scan does, even
        // if an older offline replacement left stale bounds there.
        reads.store(0, Ordering::Relaxed);
        let scan = engine
            .handle_query(region_id, time_pruned_request)
            .await
            .unwrap();
        assert_eq!(scan.properties().exact_num_rows(), Some(0));
        assert_eq!(reads.load(Ordering::Relaxed), 0);
    }
    let scan = engine
        .handle_query(region_id, request.clone())
        .await
        .unwrap();
    assert_eq!(scan.properties().exact_num_rows(), None);
    if !keep_second_file {
        // Execute the same scanner whose statistics were inspected above.
        let plan = Arc::new(RegionScanExec::new(scan, request, None).unwrap());
        let ctx = SessionContext::new();
        ctx.register_table("t", Arc::new(CountTable { plan }))
            .unwrap();
        let df = ctx.sql("SELECT count(*) FROM t").await.unwrap();
        let batches = df.collect().await.unwrap();
        assert_eq!(
            ScalarValue::try_from_array(batches[0].column(0), 0).unwrap(),
            ScalarValue::Int64(Some(0))
        );
    }
    engine.stop().await.unwrap();
}

#[tokio::test]
async fn test_metadata_aggr_time_pruning_skips_cold_footers() {
    let reads = Arc::new(std::sync::Mutex::new(Vec::new()));
    let observed = reads.clone();
    let layer = MockLayerBuilder::default()
        .reader_factory(Arc::new(move |path, _, inner| {
            if path.ends_with(".parquet") {
                observed.lock().unwrap().push(path.to_owned());
            }
            inner
        }))
        .build()
        .unwrap();
    let mut env = TestEnv::new().await.with_mock_layer(layer);
    let config = MitoConfig {
        experimental_metadata_aggr: true,
        enable_write_cache: false,
        preload_index_cache: false,
        schedule_compaction_after_edit: false,
        ..Default::default()
    };
    let engine = env.create_engine(config.clone()).await;
    let region_id = RegionId::new(1, 1);
    let create = CreateRequestBuilder::new().build();
    let table_dir = create.table_dir.clone();
    let options = create.options.clone();
    let schema = test_util::rows_schema(&create);
    engine
        .handle_request(region_id, RegionRequest::Create(create))
        .await
        .unwrap();
    put_and_flush(&engine, region_id, &schema, 0..3).await;
    put_and_flush(&engine, region_id, &schema, 10..13).await;
    let inside = engine
        .get_region(region_id)
        .unwrap()
        .version()
        .ssts
        .levels()[0]
        .files
        .values()
        .max_by_key(|file| file.time_range().0)
        .unwrap()
        .file_id();

    let engine = env.reopen_engine(engine, config).await;
    test_util::reopen_region(&engine, region_id, table_dir, false, options).await;
    reads.lock().unwrap().clear();
    let request = ScanRequest {
        filters: vec![col("ts").gt_eq(lit(ScalarValue::TimestampMillisecond(Some(10_000), None)))],
        metadata_aggr_hint: true,
        ..Default::default()
    };
    let scanner = engine.handle_query(region_id, request).await.unwrap();
    assert_eq!(scanner.properties().exact_num_rows(), Some(3));
    let reads = reads.lock().unwrap().clone();
    assert!(!reads.is_empty(), "the in-range footer starts cold");
    assert!(
        reads
            .iter()
            .all(|path| path.ends_with(&format!("{}.parquet", inside.file_id()))),
        "{reads:?}"
    );
    engine.stop().await.unwrap();
}

#[tokio::test]
async fn test_metadata_aggr_statistics_follow_row_visibility() {
    let mut env = TestEnv::new().await;
    let engine = env
        .create_engine(MitoConfig {
            experimental_metadata_aggr: true,
            ..Default::default()
        })
        .await;
    for append in [false, true] {
        let region_id = RegionId::new(1, if append { 2 } else { 1 });
        let create = CreateRequestBuilder::new()
            .insert_option("append_mode", if append { "true" } else { "false" })
            .build();
        let schema = test_util::rows_schema(&create);
        engine
            .handle_request(region_id, RegionRequest::Create(create))
            .await
            .unwrap();
        put_and_flush(&engine, region_id, &schema, 0..3).await;

        let request = ScanRequest {
            metadata_aggr_hint: true,
            ..Default::default()
        };
        let scan = engine
            .handle_query(region_id, request.clone())
            .await
            .unwrap();
        let plan = RegionScanExec::new(scan, request.clone(), None).unwrap();
        let row_count = |plan: &RegionScanExec| {
            StatisticsContext::new()
                .compute(plan, &StatisticsArgs::new())
                .unwrap()
                .num_rows
        };
        assert_eq!(row_count(&plan), Precision::Exact(3));
        let filter = Arc::new(DynamicFilterPhysicalExpr::new(vec![], physical_lit(false)));
        assert_eq!(plan.add_dyn_filters_to_predicate(vec![filter]), vec![true]);
        assert_eq!(row_count(&plan), Precision::Absent);

        let fence = engine
            .get_region(region_id)
            .unwrap()
            .version()
            .flushed_sequence;
        test_util::put_rows(
            &engine,
            region_id,
            api::v1::Rows {
                schema: schema.clone(),
                rows: test_util::build_rows_for_key("a", 3, 4, 0),
            },
        )
        .await;
        for request in [
            ScanRequest {
                memtable_max_sequence: Some(fence),
                ..request.clone()
            },
            ScanRequest {
                snapshot_on_scan: true,
                ..request.clone()
            },
            ScanRequest {
                series_row_selector: Some(TimeSeriesRowSelector::LastRow { after_merge: true }),
                ..request.clone()
            },
            ScanRequest {
                limit: Some(1),
                ..request.clone()
            },
        ] {
            let scan = engine
                .handle_query(region_id, request.clone())
                .await
                .unwrap();
            let plan = RegionScanExec::new(scan, request, None).unwrap();
            assert_eq!(row_count(&plan), Precision::Absent);
        }
    }
    engine.stop().await.unwrap();
}

/// A strict lower bound past the largest timestamp matches no row. The count
/// must agree with a plain scan rather than cover the file.
#[tokio::test]
async fn test_metadata_aggr_strict_bound_past_max() {
    let mut env = TestEnv::new().await;
    let engine = env
        .create_engine(MitoConfig {
            experimental_metadata_aggr: true,
            ..Default::default()
        })
        .await;
    let region_id = RegionId::new(1, 1);
    let create = CreateRequestBuilder::new().build();
    let schema = test_util::rows_schema(&create);
    engine
        .handle_request(region_id, RegionRequest::Create(create))
        .await
        .unwrap();
    test_util::put_rows(
        &engine,
        region_id,
        api::v1::Rows {
            schema,
            rows: test_util::build_rows_for_key("a", 0, 5, 0),
        },
    )
    .await;
    test_util::flush_region(&engine, region_id, None).await;

    let max = || lit(ScalarValue::TimestampMillisecond(Some(i64::MAX), None));
    for filter in [col("ts").gt(max()), max().lt(col("ts"))] {
        let filters = vec![filter];
        let scanner = engine
            .handle_query(
                region_id,
                ScanRequest {
                    filters: filters.clone(),
                    metadata_aggr_hint: true,
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        let rows = common_recordbatch::RecordBatches::try_collect(
            engine
                .scan_to_stream(
                    region_id,
                    ScanRequest {
                        filters: filters.clone(),
                        ..Default::default()
                    },
                )
                .await
                .unwrap(),
        )
        .await
        .unwrap();
        let scanned = rows.iter().map(|batch| batch.num_rows()).sum::<usize>();
        assert_eq!(scanned, 0, "{filters:?}");
        assert_eq!(
            scanner.properties().exact_num_rows(),
            Some(scanned),
            "{filters:?}"
        );
    }
    engine.stop().await.unwrap();
}
