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

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;
use common_base::readable_size::ReadableSize;
use common_function::aggrs::aggr_wrapper::{aggr_state_func_name, classify_builtin_stat_aggr};
use common_function::function_registry::FUNCTION_REGISTRY;
use common_time::Timestamp;
use datafusion::catalog::Session;
use datafusion::datasource::TableProvider;
use datafusion::functions::string::lower;
use datafusion::logical_expr::{Expr, TableType};
use datafusion::physical_plan::expressions::{
    BinaryExpr, Column, DynamicFilterPhysicalExpr, col as physical_col, lit as physical_lit,
};
use datafusion::physical_plan::filter::FilterExec;
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::physical_plan::{
    ExecutionPlan, StatisticsArgs, StatisticsContext, collect, displayable,
};
use datafusion::prelude::SessionContext;
use datafusion_common::ScalarValue;
use datafusion_common::stats::Precision;
use datafusion_expr::{Operator, col, lit};
use datatypes::arrow::datatypes::SchemaRef;
use object_store::layers::mock::MockLayerBuilder;
use parquet::file::metadata::ParquetMetaDataReader;
use store_api::region_engine::{
    PrepareRequest, RegionEngine, RegionScanner, RegionScannerRef, ScanSplit, ScanSplitKind,
    StatisticsSplit, TimeRangeRows,
};
use store_api::region_request::{RegionDeleteRequest, RegionPutRequest, RegionRequest};
use store_api::storage::{
    ColumnStatFlags, MetadataAggrHint, RegionId, ScanRequest, TimeSeriesRowSelector, TimeTopK,
};
use table::table::scan::{PartialStatAggrRule, RegionScanExec};

use crate::cache::file_cache::{FileType, IndexKey};
use crate::cache::{CacheManager, CacheStrategy};
use crate::config::MitoConfig;
use crate::engine::MitoEngine;
use crate::engine::compaction_test::{compact, delete_and_flush, put_and_flush};
use crate::engine::index_build_test::async_build_mode_config;
use crate::engine::listener::IndexBuildListener;
use crate::manifest::action::RegionManifest;
use crate::read::scan_region::aggr::{FileRows, FileSelection, TimeTopKRows};
use crate::read::scan_region::{ScanInput, ScanRegion, ScanSplitPlan, StreamContext};
use crate::sst::file::{FileHandle, RegionFileId};
use crate::sst::parquet::file_range::PreFilterMode;
use crate::sst::parquet::reader::{ProvenRows, ReaderMetrics};
use crate::test_util::{self, CreateRequestBuilder, TestEnv};

/// Takes the statistics split of a scanner under test.
trait TakeStatisticsSplit {
    fn take_statistics_split(&mut self) -> Option<StatisticsSplit>;
}

impl<T: RegionScanner + ?Sized> TakeStatisticsSplit for T {
    fn take_statistics_split(&mut self) -> Option<StatisticsSplit> {
        match self.take_split(ScanSplitKind::Statistics)? {
            ScanSplit::Statistics(split) => Some(split),
            ScanSplit::TermRows(_) => unreachable!("asked for a statistics split"),
        }
    }
}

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

/// A session whose physical optimizer wraps COUNT over a split scan like the
/// query engine.
fn count_context() -> SessionContext {
    let mut rules = datafusion::physical_optimizer::optimizer::PhysicalOptimizer::new().rules;
    let index = rules
        .iter()
        .position(|rule| rule.name() == "aggregate_statistics")
        .unwrap();
    rules.insert(
        index + 1,
        Arc::new(PartialStatAggrRule::new(classify_builtin_stat_aggr)),
    );
    rules.insert(index + 2, Arc::new(table::table::scan::TermSelectionRule));
    let state = datafusion::execution::session_state::SessionStateBuilder::new()
        .with_default_features()
        .with_physical_optimizer_rules(rules)
        .build();
    let ctx = SessionContext::new_with_state(state);
    ctx.register_udf(matches_term_udf().as_ref().clone());
    for name in ["count", "min", "max"] {
        ctx.register_udaf(
            FUNCTION_REGISTRY
                .get_aggr_func(&aggr_state_func_name(name))
                .unwrap(),
        );
    }
    ctx
}

fn matches_term_udf() -> Arc<datafusion_expr::ScalarUDF> {
    use common_function::function::FunctionRef;
    use common_function::function_factory::ScalarFunctionFactory;
    use common_function::scalars::matches_term::MatchesTermFunction;

    Arc::new(
        ScalarFunctionFactory::from(Arc::new(MatchesTermFunction::default()) as FunctionRef)
            .provide(Default::default()),
    )
}

/// Plans and runs `SELECT count(*)` over a scan of the region with the query
/// engine's COUNT rule. Returns the physical plan and the count.
async fn sql_count(
    engine: &MitoEngine,
    region_id: RegionId,
    request: ScanRequest,
) -> (String, i64) {
    let (plan, result) = sql_aggregate(engine, region_id, request, "SELECT count(*) FROM t").await;
    let ScalarValue::Int64(Some(count)) = result else {
        unreachable!()
    };
    (plan, count)
}

async fn sql_aggregate(
    engine: &MitoEngine,
    region_id: RegionId,
    request: ScanRequest,
    sql: &str,
) -> (String, ScalarValue) {
    let (plan, mut values) = sql_multi_aggregate(engine, region_id, request, sql).await;
    (plan, values.remove(0))
}

async fn sql_aggregate_on(
    scanner: RegionScannerRef,
    request: ScanRequest,
    sql: &str,
) -> (String, ScalarValue) {
    let (ctx, plan) = plan_aggregate_on(scanner, request, sql).await;
    let (text, mut values) = collect_aggregate(ctx, plan).await;
    (text, values.remove(0))
}

/// Plans once: creating the physical plan can consume the scan's one-shot split.
async fn plan_aggregate(
    engine: &MitoEngine,
    region_id: RegionId,
    request: ScanRequest,
    sql: &str,
) -> (SessionContext, Arc<dyn ExecutionPlan>) {
    let scanner = engine
        .handle_query(region_id, request.clone())
        .await
        .unwrap();
    plan_aggregate_on(scanner, request, sql).await
}

async fn plan_aggregate_on(
    scanner: RegionScannerRef,
    request: ScanRequest,
    sql: &str,
) -> (SessionContext, Arc<dyn ExecutionPlan>) {
    let plan = Arc::new(RegionScanExec::new(scanner, request, None).unwrap());
    let ctx = count_context();
    ctx.register_table("t", Arc::new(CountTable { plan }))
        .unwrap();
    let plan = ctx
        .sql(sql)
        .await
        .unwrap()
        .create_physical_plan()
        .await
        .unwrap();
    (ctx, plan)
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
        metadata_aggr_hint: Some(MetadataAggrHint::row_count()),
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
        metadata_aggr_hint: Some(MetadataAggrHint::row_count()),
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
    let options = create.options.clone();
    let schema = test_util::rows_schema(&create);
    engine
        .handle_request(region_id, RegionRequest::Create(create))
        .await
        .unwrap();
    put_and_flush(&engine, region_id, &schema, 0..3).await;
    put_and_flush(&engine, region_id, &schema, 10..13).await;
    let request = ScanRequest {
        metadata_aggr_hint: Some(MetadataAggrHint::row_count()),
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
    // Preserve physical row count and time bounds, but replace the middle row
    // with a second put for the first row's (primary key, timestamp).
    let replacement_file = replace_sst_rows(&engine, file, vec![0, 0, 2], marked, None).await;
    let replacement_id = replacement_file.file_id();

    for reopened in [false, true] {
        if reopened {
            test_util::reopen_region(&engine, region_id, table_dir.clone(), true, options.clone())
                .await;
        }
        let region = engine.get_region(region_id).unwrap();
        let manifest = region.region_ctx.manifest().await;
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

    let cache = engine.cache_manager();
    cache.remove_parquet_meta_data(replacement_file).await;
    assert!(
        cache
            .get_parquet_meta_data_from_mem_cache(replacement_file)
            .await
            .is_none()
    );
    let mut cold = engine
        .handle_query(region_id, request.clone())
        .await
        .unwrap();
    assert_eq!(cold.properties().exact_num_rows(), None);
    assert!(cold.take_statistics_split().is_none());
    assert_eq!(scanned_rows(cold, request.clone()).await, 5);
    assert!(
        cache
            .get_parquet_meta_data_from_mem_cache(replacement_file)
            .await
            .is_some()
    );
    assert_eq!(
        split_rows(&engine, region_id, request.clone()).await,
        Some((3, 2))
    );

    compact(&engine, region_id).await;
    let region = engine.get_region(region_id).unwrap();
    let manifest = region.region_ctx.manifest().await;
    assert!(!manifest.files.contains_key(&replacement_id));
    assert_eq!(manifest.files.len(), 1);
    assert!(manifest.files.values().next().unwrap().dedup_marker_trusted);
    let scan = engine.handle_query(region_id, request).await.unwrap();
    assert_eq!(scan.properties().exact_num_rows(), Some(5));
    engine.stop().await.unwrap();
}

#[tokio::test]
async fn test_metadata_aggr_preserves_dedup_across_residual_row_groups() {
    use common_time::Timestamp;

    let mut env = TestEnv::new().await;
    let engine = env
        .create_engine(MitoConfig {
            experimental_metadata_aggr: true,
            schedule_compaction_after_edit: false,
            ..Default::default()
        })
        .await;
    let region_id = RegionId::new(1, 1);
    let create = CreateRequestBuilder::new()
        .insert_option("append_mode", "false")
        .insert_option("memtable.type", "time_series")
        .insert_option("compaction.type", "twcs")
        .insert_option("compaction.twcs.time_window", "1h")
        .insert_option("compaction.twcs.active_window.trigger_file_num", "10")
        .insert_option("compaction.twcs.inactive_window.trigger_file_num", "10")
        .build();
    let schema = test_util::rows_schema(&create);
    engine
        .handle_request(region_id, RegionRequest::Create(create))
        .await
        .unwrap();
    for group in [
        &[("a", 0), ("a", 10)][..],
        &[("a", 0), ("e", 2)],
        &[("e", 4), ("i", 4)],
        &[("i", 6)],
    ] {
        let rows = group
            .iter()
            .flat_map(|&(key, second)| test_util::build_rows_for_key(key, second, second + 1, 0))
            .collect();
        put_and_flush_rows(
            &engine,
            region_id,
            api::v1::Rows {
                schema: schema.clone(),
                rows,
            },
        )
        .await;
    }

    let region = engine.get_region(region_id).unwrap();
    let version = region.version();
    let time = Timestamp::new_millisecond(6_000);
    let file = version.ssts.levels()[0]
        .files
        .values()
        .find(|file| file.time_range() == (time, time))
        .unwrap();
    let replacement = replace_sst_rows(&engine, file, vec![0, 0], true, Some(1)).await;
    let manifest = region.region_ctx.manifest().await;
    assert_eq!(manifest.files.len(), 4);
    let imported = &manifest.files[&replacement.file_id()];
    assert_eq!(imported.num_row_groups, 2);
    assert!(!imported.dedup_marker_trusted);

    let request = ScanRequest {
        metadata_aggr_hint: Some(MetadataAggrHint::row_count()),
        ..Default::default()
    };
    assert_eq!(plain_rows(&engine, region_id, request.clone()).await, 6);
    // The first two files form a group spanning a..e and 0..10s. The exact
    // file at 4s joins that group and extends it to include the import at 6s.
    // Keep both row groups of the import together after removing the exact file.
    assert_eq!(split_rows(&engine, region_id, request).await, Some((2, 4)));
    engine.stop().await.unwrap();
}

/// Publishes a rewritten SST through the external import path. The selected
/// rows preserve the source file's time and primary-key bounds.
async fn replace_sst_rows(
    engine: &MitoEngine,
    file: &FileHandle,
    row_indices: Vec<u32>,
    marked: bool,
    max_row_group_rows: Option<usize>,
) -> RegionFileId {
    use bytes::Bytes;
    use datatypes::arrow::array::UInt32Array;
    use datatypes::arrow::compute::take_record_batch;
    use parquet::arrow::ArrowWriter;
    use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
    use parquet::file::properties::WriterProperties;
    use store_api::storage::FileId;

    use crate::manifest::action::RegionEdit;
    use crate::sst::file::FileMeta;
    use crate::sst::parquet::PARQUET_METADATA_KEY;
    use crate::sst::parquet::metadata::DEDUPED_SST_KEY;

    let region_id = file.region_id();
    let region = engine.get_region(region_id).unwrap();
    let table_dir = region.access_layer.table_dir();
    let path_type = region.access_layer.path_type();
    let store = region.access_layer.object_store();
    let bytes = store
        .read(&file.file_path(table_dir, path_type))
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
    let batch = take_record_batch(&batch, &UInt32Array::from(row_indices)).unwrap();
    let mut replacement_bytes = Vec::new();
    let props = WriterProperties::builder()
        .set_key_value_metadata(Some(entries))
        .set_max_row_group_row_count(max_row_group_rows)
        .build();
    let mut writer =
        ArrowWriter::try_new(&mut replacement_bytes, batch.schema(), Some(props)).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
    let replacement_bytes = Bytes::from(replacement_bytes);
    let num_row_groups = ParquetRecordBatchReaderBuilder::try_new(replacement_bytes.clone())
        .unwrap()
        .metadata()
        .num_row_groups();
    let replacement = FileMeta {
        file_id: FileId::random(),
        file_size: replacement_bytes.len() as u64,
        num_rows: batch.num_rows() as u64,
        num_row_groups: num_row_groups as u64,
        dedup_marker_trusted: true,
        ..file.meta_ref().clone()
    };
    let replacement_id = RegionFileId::new(region_id, replacement.file_id);
    store
        .write(
            &replacement.file_path(table_dir, path_type),
            replacement_bytes,
        )
        .await
        .unwrap();
    engine
        .edit_region(
            region_id,
            RegionEdit {
                files_to_add: vec![replacement.into()],
                files_to_remove: vec![file.meta_ref().clone()],
                ..Default::default()
            },
        )
        .await
        .unwrap();
    replacement_id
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
    let manifest = region.region_ctx.manifest().await;
    let file = manifest.files.values().next().unwrap().as_ref().clone();
    assert!(file.dedup_marker_trusted && file.exists_index());
    let request = ScanRequest {
        metadata_aggr_hint: Some(MetadataAggrHint::row_count()),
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
                files_to_add: vec![file.clone().into()],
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
        let manifest = region.region_ctx.manifest().await;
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
        metadata_aggr_hint: Some(MetadataAggrHint::row_count()),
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
        let manager = region.region_ctx.manifest_lock_for_test().read().await;
        let manifest = manager.manifest();
        let version = manifest.manifest_version;
        assert_eq!(manifest.files.len(), 1);
        let file = manifest.files.values().next().unwrap().as_ref().clone();
        assert!(file.dedup_marker_trusted);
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
        (version, file)
    };

    test_util::reopen_region(&engine, region_id, table_dir, true, options).await;
    let region = engine.get_region(region_id).unwrap();
    let recovered = region.region_ctx.manifest().await;
    assert_eq!(recovered.manifest_version, version);
    file.dedup_marker_trusted = false;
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

#[tokio::test]
async fn test_filtered_append_count_checks_imported_row_count() {
    use store_api::storage::FileId;

    use crate::manifest::action::RegionEdit;
    use crate::sst::file::FileMeta;

    let mut env = TestEnv::new().await;
    let engine = env
        .create_engine(MitoConfig {
            experimental_metadata_aggr: true,
            schedule_compaction_after_edit: false,
            ..Default::default()
        })
        .await;
    let region_id = RegionId::new(1, 1);
    let create = CreateRequestBuilder::new()
        .insert_option("append_mode", "true")
        .build();
    let schema = test_util::rows_schema(&create);
    let table_dir = create.table_dir.clone();
    let path_type = create.path_type;
    engine
        .handle_request(region_id, RegionRequest::Create(create))
        .await
        .unwrap();
    put_and_flush(&engine, region_id, &schema, 1..4).await;

    let request = ScanRequest {
        filters: vec![col("ts").gt_eq(lit(ScalarValue::TimestampMillisecond(Some(1000), None)))],
        metadata_aggr_hint: Some(MetadataAggrHint::row_count()),
        ..Default::default()
    };
    let scan = engine
        .handle_query(region_id, request.clone())
        .await
        .unwrap();
    assert_eq!(scan.properties().exact_num_rows(), Some(3));
    drop(scan);

    // The imported file has the same rows and time bounds, but its manifest overcounts.
    let (_, mut files) = engine.find_memtable_and_sst_stats(region_id).unwrap();
    let original = files.pop().unwrap();
    let imported = FileMeta {
        file_id: FileId::random(),
        num_rows: 4,
        ..original.clone()
    };
    let region = engine.get_region(region_id).unwrap();
    region
        .access_layer
        .object_store()
        .copy(
            &original.file_path(&table_dir, path_type),
            &imported.file_path(&table_dir, path_type),
        )
        .await
        .unwrap();
    engine
        .edit_region(
            region_id,
            RegionEdit {
                files_to_add: vec![imported.into()],
                files_to_remove: vec![original],
                ..Default::default()
            },
        )
        .await
        .unwrap();

    let scan = engine
        .handle_query(region_id, request.clone())
        .await
        .unwrap();
    assert_eq!(scan.properties().exact_num_rows(), None);
    let plan = Arc::new(RegionScanExec::new(scan, request, None).unwrap());
    assert_eq!(count_rows(plan).await, 3);
    engine.stop().await.unwrap();
}

// An unknown legacy count forces partial planning. Only the other files
// whose footers confirm their manifest row counts can supply exact rows.
#[rstest::rstest]
#[case::overcount(&[0, 4], None)]
#[case::undercount(&[0, 2], None)]
#[case::verified_neighbor(&[0, 4, 5], Some((5, 6)))]
#[case::matching_count(&[0, 3], Some((3, 3)))]
#[tokio::test]
async fn test_partial_append_count_verifies_candidate_row_counts(
    #[case] reported: &[u64],
    #[case] expected_split: Option<(usize, usize)>,
    #[values("flat", "primary_key")] sst_format: &str,
) {
    use store_api::storage::FileId;

    use crate::manifest::action::RegionEdit;
    use crate::sst::file::FileMeta;

    let mut env = TestEnv::new().await;
    let engine = env
        .create_engine(MitoConfig {
            experimental_metadata_aggr: true,
            min_compaction_interval: Duration::from_secs(3600),
            schedule_compaction_after_edit: false,
            ..Default::default()
        })
        .await;
    let region_id = RegionId::new(1, 1);
    let create = CreateRequestBuilder::new()
        .insert_option("append_mode", "true")
        .insert_option("sst_format", sst_format)
        .build();
    let schema = test_util::rows_schema(&create);
    let table_dir = create.table_dir.clone();
    let path_type = create.path_type;
    engine
        .handle_request(region_id, RegionRequest::Create(create))
        .await
        .unwrap();
    let mut expected = 0;
    for rows in [1..4, 10..13, 20..25].into_iter().take(reported.len()) {
        expected += rows.len();
        put_and_flush(&engine, region_id, &schema, rows).await;
    }

    // Copy each SST under a fresh ID so the original cached footer cannot
    // mask whether the first count actually checks the imported file.
    let (_, mut files) = engine.find_memtable_and_sst_stats(region_id).unwrap();
    files.sort_by_key(|file| file.time_range.0);
    assert_eq!(files.len(), reported.len());
    let region = engine.get_region(region_id).unwrap();
    let store = region.access_layer.object_store();
    let mut files_to_add = Vec::new();
    for (file, &num_rows) in files.iter().zip(reported) {
        let imported = FileMeta {
            file_id: FileId::random(),
            num_rows,
            ..file.clone()
        };
        store
            .copy(
                &file.file_path(&table_dir, path_type),
                &imported.file_path(&table_dir, path_type),
            )
            .await
            .unwrap();
        files_to_add.push(imported.into());
    }
    engine
        .edit_region(
            region_id,
            RegionEdit {
                files_to_add,
                files_to_remove: files,
                ..Default::default()
            },
        )
        .await
        .unwrap();

    let request = ScanRequest {
        metadata_aggr_hint: Some(MetadataAggrHint::row_count()),
        ..Default::default()
    };
    let manifest = region.region_ctx.manifest().await;
    for warm in [false, true] {
        if warm {
            assert_eq!(
                plain_rows(&engine, region_id, ScanRequest::default()).await,
                expected
            );
        }
        for &id in manifest.files.keys() {
            let footer = engine
                .cache_manager()
                .get_parquet_meta_data_from_mem_cache(RegionFileId::new(region_id, id))
                .await;
            assert_eq!(footer.is_some(), warm);
        }
        let (plan, count) = sql_count(&engine, region_id, request.clone()).await;
        assert_eq!(count, expected as i64, "warm={warm}, {plan}");
        assert_eq!(
            split_rows(&engine, region_id, request.clone()).await,
            expected_split
        );
    }
    engine.stop().await.unwrap();
}

#[rstest::rstest]
#[case::non_append_key_filter(false, false, "b", 1)]
#[case::append_time_filter(true, false, "a", 2)]
#[case::key_overlap(false, true, "b", 1)]
#[case::time_overlap(false, true, "a", 3)]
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

    let changed_time = replacement_second != 1;
    // In the time-overlap case the old file straddles the lower query bound,
    // so the ordinary scan cannot prune it using its manifest.
    let rows_per_file = if keep_second_file && changed_time {
        2
    } else {
        1
    };
    let put = |key, second| api::v1::Rows {
        schema: schema.clone(),
        rows: test_util::build_rows_for_key(key, second, second + rows_per_file, 0),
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
    let filters = if keep_second_file {
        vec![]
    } else if changed_time {
        vec![col("ts").lt_eq(ts())]
    } else {
        vec![col("tag_0").eq(lit("a"))]
    };
    let request = ScanRequest {
        filters,
        metadata_aggr_hint: Some(MetadataAggrHint::row_count()),
        ..Default::default()
    };
    let lower_bound_request = ScanRequest {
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
                .handle_query(region_id, lower_bound_request.clone())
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
    let residual_request = (keep_second_file && changed_time).then(|| lower_bound_request.clone());
    if keep_second_file {
        let scan = engine
            .handle_query(region_id, request.clone())
            .await
            .unwrap();
        assert_eq!(scan.properties().exact_num_rows(), Some(2 * rows_per_file));
        if let Some(residual_request) = &residual_request {
            let mut scanner = engine
                .handle_query(region_id, residual_request.clone())
                .await
                .unwrap();
            let split = scanner
                .take_statistics_split()
                .expect("disjoint SST bounds");
            assert_eq!(split.exact_rows(), Some(rows_per_file));
        }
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
                files_to_add: vec![replacement.into()],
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
            .handle_query(region_id, lower_bound_request)
            .await
            .unwrap();
        assert_eq!(scan.properties().exact_num_rows(), Some(0));
        assert_eq!(reads.load(Ordering::Relaxed), 0);
    }
    if let Some(residual_request) = &residual_request {
        // A cold residual footer leaves the ordinary scan in place. Even the
        // other file's footer is unnecessary once the proof cannot succeed.
        assert!(
            engine
                .cache_manager()
                .get_parquet_meta_data_from_mem_cache(old_file.file_id())
                .await
                .is_none()
        );
        reads.store(0, Ordering::Relaxed);
        let mut scanner = engine
            .handle_query(region_id, residual_request.clone())
            .await
            .unwrap();
        assert_eq!(scanner.properties().exact_num_rows(), None);
        assert!(scanner.take_statistics_split().is_none());
        assert_eq!(reads.load(Ordering::Relaxed), 0);
    }
    let mut scan = engine
        .handle_query(region_id, request.clone())
        .await
        .unwrap();
    assert_eq!(scan.properties().exact_num_rows(), None);
    assert!(scan.take_statistics_split().is_none());
    if let Some(residual_request) = residual_request {
        let cache = engine.cache_manager();
        assert_eq!(reads.load(Ordering::Relaxed), 0);
        assert!(
            cache
                .get_parquet_meta_data_from_mem_cache(old_file.file_id())
                .await
                .is_none()
        );
        // Preparing either query leaves the untrusted replacement cold. Read
        // it through a plain scan before checking the stale cached bounds.
        plain_rows(&engine, region_id, residual_request.clone()).await;
        assert!(
            cache
                .get_parquet_meta_data_from_mem_cache(old_file.file_id())
                .await
                .is_some()
        );
        let mut scanner = engine
            .handle_query(region_id, residual_request)
            .await
            .unwrap();
        assert_eq!(scanner.properties().exact_num_rows(), None);
        assert!(scanner.take_statistics_split().is_none());
    }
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
async fn test_metadata_aggr_cold_residual_footer_falls_back_without_reads() {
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
    let engine = env
        .create_engine(MitoConfig {
            experimental_metadata_aggr: true,
            enable_write_cache: Some(false),
            ..Default::default()
        })
        .await;
    let region_id = RegionId::new(1, 1);
    let residual_file = flush_disjoint_ssts(&engine, region_id, false).await;
    let request = partial_time_request();
    assert_eq!(
        split_rows(&engine, region_id, request.clone()).await,
        Some((3, 1))
    );

    let cache = engine.cache_manager();
    cache.remove_parquet_meta_data(residual_file).await;
    assert!(
        cache
            .get_parquet_meta_data_from_mem_cache(residual_file)
            .await
            .is_none()
    );
    reads.store(0, Ordering::Relaxed);
    let mut scanner = engine
        .handle_query(region_id, request.clone())
        .await
        .unwrap();
    assert!(scanner.take_statistics_split().is_none());
    assert_eq!(scanner.properties().exact_num_rows(), None);
    assert_eq!(reads.load(Ordering::Relaxed), 0);

    let plan = Arc::new(RegionScanExec::new(scanner, request, None).unwrap());
    assert_eq!(count_rows(plan).await, 4);
    engine.stop().await.unwrap();
}

#[rstest::rstest]
#[case::seq(false, "SeqScan")]
#[case::unordered(true, "UnorderedScan")]
#[tokio::test]
async fn test_metadata_aggr_discards_split_after_dynamic_filter(
    #[case] append: bool,
    #[case] name: &str,
) {
    let mut env = TestEnv::new().await;
    let engine = env
        .create_engine(MitoConfig {
            experimental_metadata_aggr: true,
            ..Default::default()
        })
        .await;
    let region_id = RegionId::new(1, 1);
    flush_disjoint_ssts(&engine, region_id, append).await;
    let request = partial_time_request();
    assert_eq!(
        split_rows(&engine, region_id, request.clone()).await,
        Some((3, 1))
    );

    let mut scanner = engine
        .handle_query(region_id, request.clone())
        .await
        .unwrap();
    assert_eq!(scanner.name(), name);
    assert!(scanner.add_dyn_filter_to_predicate(vec![]).is_empty());
    assert_eq!(
        scanner.add_dyn_filter_to_predicate(vec![physical_lit(true)]),
        [false]
    );
    assert!(scanner.statistics_split_stats().is_some());
    let time = physical_col("ts", scanner.schema().arrow_schema()).unwrap();
    let predicate = Arc::new(BinaryExpr::new(
        time.clone(),
        Operator::GtEq,
        physical_lit(ScalarValue::TimestampMillisecond(Some(15_000), None)),
    ));
    let filter = Arc::new(DynamicFilterPhysicalExpr::new(vec![time], predicate));
    assert_eq!(
        scanner.add_dyn_filter_to_predicate(vec![filter.clone()]),
        vec![true]
    );
    assert!(scanner.statistics_split_stats().is_none());
    assert!(scanner.take_statistics_split().is_none());
    scanner.reset_state();
    assert!(scanner.statistics_split_stats().is_none());
    assert!(scanner.take_statistics_split().is_none());
    assert_eq!(
        scanner.add_dyn_filter_to_predicate(vec![filter.clone()]),
        [true]
    );

    let scan = Arc::new(RegionScanExec::new(scanner, request, None).unwrap());
    let plan = Arc::new(FilterExec::try_new(filter, scan).unwrap());
    assert_eq!(count_rows(plan).await, 2);
    engine.stop().await.unwrap();
}

#[rstest::rstest]
#[case::seq(false, "SeqScan")]
#[case::unordered(true, "UnorderedScan")]
#[tokio::test]
async fn test_metadata_aggr_discards_split_after_range_subset(
    #[case] append: bool,
    #[case] name: &str,
) {
    let mut env = TestEnv::new().await;
    let engine = env
        .create_engine(MitoConfig {
            experimental_metadata_aggr: true,
            ..Default::default()
        })
        .await;
    let region_id = RegionId::new(1, 1);
    flush_disjoint_ssts(&engine, region_id, append).await;
    let request = partial_time_request();

    let mut reordered = engine
        .handle_query(region_id, request.clone())
        .await
        .unwrap();
    let mut ranges = reordered.properties().partitions[0].clone();
    assert_eq!(ranges.len(), 2);
    ranges.reverse();
    let residual_range = *ranges.iter().min_by_key(|range| range.start).unwrap();
    reordered
        .prepare(
            PrepareRequest::default()
                .with_ranges(vec![vec![ranges[0]], vec![ranges[1]]])
                .with_distinguish_partition_range(true),
        )
        .unwrap();
    assert!(reordered.statistics_split_stats().is_none());
    assert!(reordered.take_statistics_split().is_none());
    reordered
        .prepare(PrepareRequest::default().with_distinguish_partition_range(false))
        .unwrap();
    let stats = reordered.statistics_split_stats().unwrap().clone();
    assert_eq!(reordered.statistics_split_stats(), Some(&stats));
    let split = reordered
        .take_statistics_split()
        .expect("the full range set is preserved");
    assert_eq!(split.stats, stats);
    reordered.reset_state();
    assert!(reordered.statistics_split_stats().is_none());
    assert!(reordered.take_statistics_split().is_none());
    assert_eq!(split.residual.name(), name);
    assert_eq!(split.exact_rows(), Some(3));
    assert_eq!(scanned_rows(split.residual, request.clone()).await, 1);

    let mut scanner = engine
        .handle_query(region_id, request.clone())
        .await
        .unwrap();
    assert_eq!(scanner.name(), name);
    scanner
        .prepare(PrepareRequest::default().with_ranges(vec![vec![residual_range]]))
        .unwrap();
    scanner.reset_state();
    assert!(scanner.statistics_split_stats().is_none());
    assert_eq!(
        scanner.time_range_fingerprints(&[(residual_range.start, residual_range.end)]),
        [store_api::region_engine::TimeRangeRows::Unknown]
    );
    assert!(scanner.take_statistics_split().is_none());
    assert_eq!(scanned_rows(scanner, request).await, 1);
    engine.stop().await.unwrap();
}

/// Flushes two disjoint SSTs and returns the ID of the earlier one.
async fn flush_disjoint_ssts(
    engine: &MitoEngine,
    region_id: RegionId,
    append: bool,
) -> RegionFileId {
    let create = CreateRequestBuilder::new()
        .insert_option("append_mode", if append { "true" } else { "false" })
        .insert_option("memtable.type", if append { "bulk" } else { "time_series" })
        .insert_option("compaction.type", "twcs")
        .insert_option("compaction.twcs.time_window", "1h")
        .build();
    let schema = test_util::rows_schema(&create);
    engine
        .handle_request(region_id, RegionRequest::Create(create))
        .await
        .unwrap();
    for seconds in [&[10, 15, 20][..], &[2, 8][..]] {
        let rows = seconds
            .iter()
            .flat_map(|&second| test_util::build_rows_for_key("a", second, second + 1, 0))
            .collect();
        put_and_flush_rows(
            engine,
            region_id,
            api::v1::Rows {
                schema: schema.clone(),
                rows,
            },
        )
        .await;
    }

    let region = engine.get_region(region_id).unwrap();
    let manifest = region.region_ctx.manifest().await;
    assert_eq!(manifest.files.len(), 2);
    if !append {
        assert!(
            manifest
                .files
                .values()
                .all(|file| file.dedup_marker_trusted)
        );
    }
    wait_for_sst_meta_prewarm(engine, &manifest).await;

    let residual = manifest
        .files
        .values()
        .min_by_key(|file| file.time_range.0)
        .unwrap();
    RegionFileId::new(region_id, residual.file_id)
}

async fn wait_for_sst_meta_prewarm(engine: &MitoEngine, manifest: &RegionManifest) {
    let cache = engine.cache_manager();
    // Wait for asynchronous flush prewarming before a query can load the
    // same footer, or an eviction can race a late insertion.
    tokio::time::timeout(Duration::from_secs(10), async {
        for &file_id in manifest.files.keys() {
            let id = RegionFileId::new(manifest.metadata.region_id, file_id);
            while cache
                .get_parquet_meta_data_from_mem_cache(id)
                .await
                .is_none()
            {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        }
    })
    .await
    .expect("flush metadata prewarming did not complete");
}

fn partial_time_request() -> ScanRequest {
    ScanRequest {
        filters: vec![col("ts").gt_eq(lit(ScalarValue::TimestampMillisecond(Some(5_000), None)))],
        metadata_aggr_hint: Some(MetadataAggrHint::row_count()),
        ..Default::default()
    }
}

async fn count_rows(plan: Arc<dyn ExecutionPlan>) -> i64 {
    let ctx = SessionContext::new();
    ctx.register_table("t", Arc::new(CountTable { plan }))
        .unwrap();
    let batches = ctx
        .sql("SELECT count(*) FROM t")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    let ScalarValue::Int64(Some(rows)) =
        ScalarValue::try_from_array(batches[0].column(0), 0).unwrap()
    else {
        panic!("expected a non-null Int64 COUNT result");
    };
    rows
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
        enable_write_cache: Some(false),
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
        metadata_aggr_hint: Some(MetadataAggrHint::row_count()),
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
            metadata_aggr_hint: Some(MetadataAggrHint::row_count()),
            ..Default::default()
        };
        let scan = engine
            .handle_query(region_id, request.clone())
            .await
            .unwrap();
        if append {
            assert_eq!(scan.properties().exact_num_rows(), None);
        }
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
                    metadata_aggr_hint: Some(MetadataAggrHint::row_count()),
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

/// Rows a scanner yields.
async fn scanned_rows(scanner: RegionScannerRef, request: ScanRequest) -> usize {
    let plan = Arc::new(RegionScanExec::new(scanner, request, None).unwrap());
    datafusion::physical_plan::collect(plan, SessionContext::new().task_ctx())
        .await
        .unwrap()
        .iter()
        .map(|batch| batch.num_rows())
        .sum()
}

/// Rows a plain scan of the region yields for `request`.
async fn plain_rows(engine: &MitoEngine, region_id: RegionId, request: ScanRequest) -> usize {
    let request = ScanRequest {
        metadata_aggr_hint: None,
        ..request
    };
    let scanner = engine
        .handle_query(region_id, request.clone())
        .await
        .unwrap();
    scanned_rows(scanner, request).await
}

/// The rows a hinted scan counts from metadata and the rows its residual scan
/// yields, or `None` if it does not split.
async fn split_rows(
    engine: &MitoEngine,
    region_id: RegionId,
    request: ScanRequest,
) -> Option<(usize, usize)> {
    let mut scanner = engine
        .handle_query(region_id, request.clone())
        .await
        .unwrap();
    let split = scanner.take_statistics_split()?;
    Some((
        split.exact_rows()?,
        scanned_rows(split.residual, request).await,
    ))
}

/// Metadata rows and residual rows of the hinted scans of
/// [`test_metadata_aggr_fourteen_day_workload`], in its order.
struct FourteenDaySplits {
    whole: Option<(usize, usize)>,
    from_day_7: Option<(usize, usize)>,
    days_5_to_10: Option<(usize, usize)>,
    after_put: Option<(usize, usize)>,
    after_delete: Option<(usize, usize)>,
}

/// Days 0..7 are compacted into one file, days 7..13 are separate flushes,
/// and day 13 is still in the memtable. The memtable partition follows the
/// 7-day compaction window, `[7d, 14d)`.
///
/// - A time-series memtable range is bounded by that partition, so it keeps
///   the files of days 7..13 residual. Only the compacted file is counted
///   from metadata.
/// - A bulk memtable range is bounded by the part it captured, day 13, so
///   every file is counted from metadata.
#[rstest::rstest]
#[case::time_series("primary_key", "time_series", FourteenDaySplits {
    whole: Some((7_000, 7_000)),
    from_day_7: None,
    // The memtable lies outside the query range, so it is not captured and
    // bounds nothing; the compacted file is only partly covered.
    days_5_to_10: Some((3_000, 2_000)),
    // The put creates partition `[14d, 21d)`, the delete `[0, 7d)`.
    after_put: Some((7_000, 7_001)),
    after_delete: None,
})]
#[case::bulk("flat", "bulk", FourteenDaySplits {
    whole: Some((13_000, 1_000)),
    from_day_7: Some((6_000, 1_000)),
    days_5_to_10: Some((3_000, 2_000)),
    after_put: Some((13_000, 1_001)),
    // The deletion's part overlaps the compacted file only.
    after_delete: Some((6_000, 8_000)),
})]
#[tokio::test]
async fn test_metadata_aggr_fourteen_day_workload(
    #[case] sst_format: &str,
    #[case] memtable: &str,
    #[case] splits: FourteenDaySplits,
) {
    use api::v1::value::ValueData;
    use store_api::region_request::RegionFlushRequest;

    const DAY_SECONDS: usize = 86_400;
    let reads = Arc::new(Mutex::new(Vec::<String>::new()));
    let observed = reads.clone();
    let layer = MockLayerBuilder::default()
        .reader_factory(Arc::new(move |path, _, inner| {
            if path.ends_with(".parquet") {
                observed.lock().unwrap().push(path.to_string());
            }
            inner
        }))
        .build()
        .unwrap();
    let mut env = TestEnv::new().await.with_mock_layer(layer);
    let engine = env
        .create_engine(MitoConfig {
            experimental_metadata_aggr: true,
            min_compaction_interval: Duration::from_secs(3600),
            schedule_compaction_after_edit: false,
            ..Default::default()
        })
        .await;
    let region_id = RegionId::new(2, 1);
    let create = CreateRequestBuilder::new()
        .insert_option("compaction.type", "twcs")
        .insert_option("compaction.twcs.time_window", "7d")
        .insert_option("compaction.twcs.trigger_file_num", "2")
        .insert_option("sst_format", sst_format)
        .insert_option("memtable.type", memtable)
        .build();
    let schema = test_util::rows_schema(&create);
    engine
        .handle_request(region_id, RegionRequest::Create(create))
        .await
        .unwrap();
    let day_rows = |day: usize| {
        let mut rows = test_util::build_rows_for_key("a", 0, 1000, 0);
        for (minute, row) in rows.iter_mut().enumerate() {
            row.values[2].value_data = Some(ValueData::TimestampMillisecondValue(
                ((day * DAY_SECONDS + minute * 60) * 1000) as i64,
            ));
        }
        api::v1::Rows {
            schema: schema.clone(),
            rows,
        }
    };
    for day in 0..14 {
        test_util::put_rows(&engine, region_id, day_rows(day)).await;
        if day < 13 {
            engine
                .handle_request(
                    region_id,
                    RegionRequest::Flush(RegionFlushRequest::default()),
                )
                .await
                .unwrap();
        }
        if day == 6 {
            compact(&engine, region_id).await;
        }
    }

    // Ordinary scans are never split, even with the option enabled. Execute
    // the scan once to warm the footers before checking the split's I/O.
    let ordinary = ScanRequest::default();
    let mut scanner = engine
        .handle_query(region_id, ordinary.clone())
        .await
        .unwrap();
    assert!(scanner.take_statistics_split().is_none());
    assert_eq!(scanned_rows(scanner, ordinary).await, 14_000);

    // The residual scanner keeps the properties the metric engine sets after
    // Mito returns the scanner. This hinted scan also loads the files' metadata.
    let hinted = ScanRequest {
        metadata_aggr_hint: Some(MetadataAggrHint::row_count()),
        ..Default::default()
    };
    let mut scanner = engine
        .handle_query(region_id, hinted.clone())
        .await
        .unwrap();
    scanner.set_logical_region(true);
    scanner.set_query_load_region_id(RegionId::new(2, 7));
    let split = scanner.take_statistics_split().unwrap();
    assert_eq!(split.exact_rows(), splits.whole.map(|(exact, _)| exact));
    assert!(split.residual.properties().is_logical_region());
    assert_eq!(
        split.residual.properties().query_load_region_id(),
        Some(RegionId::new(2, 7))
    );
    assert_eq!(split.residual.properties().exact_num_rows(), None);
    drop(split);

    let mut scanner = engine
        .handle_query(region_id, hinted.clone())
        .await
        .unwrap();
    scanner
        .prepare(
            store_api::region_engine::PrepareRequest::default()
                .with_distinguish_partition_range(true),
        )
        .unwrap();
    assert!(scanner.take_statistics_split().is_none());

    // A rejected static filter preserves the prepared split; an accepted dynamic
    // predicate invalidates it.
    let mut scanner = engine
        .handle_query(region_id, hinted.clone())
        .await
        .unwrap();
    assert_eq!(
        scanner
            .add_dyn_filter_to_predicate(vec![datafusion::physical_plan::expressions::lit(true)]),
        vec![false]
    );
    let time = physical_col("ts", scanner.schema().arrow_schema()).unwrap();
    let dyn_filter = Arc::new(DynamicFilterPhysicalExpr::new(
        vec![time],
        physical_lit(true),
    ));
    assert_eq!(
        scanner.add_dyn_filter_to_predicate(vec![dyn_filter]),
        vec![true]
    );
    assert!(scanner.take_statistics_split().is_none());

    let ts = |day: i64| {
        lit(ScalarValue::TimestampMillisecond(
            Some(day * 86_400_000),
            None,
        ))
    };
    // (filters, count, exact count, metadata and residual rows of a split)
    for (filters, expected_count, exact, split) in [
        (vec![], 14_000, None, splits.whole),
        // The memtable lies outside the query range, so it is not scanned.
        (vec![col("ts").lt(ts(7))], 7_000, Some(7_000), None),
        (vec![col("ts").gt_eq(ts(7))], 7_000, None, splits.from_day_7),
        (
            vec![col("ts").gt_eq(ts(5)).and(col("ts").lt(ts(10)))],
            5_000,
            None,
            splits.days_5_to_10,
        ),
    ] {
        reads.lock().unwrap().clear();
        let request = ScanRequest {
            filters,
            ..hinted.clone()
        };
        let scanner = engine
            .handle_query(region_id, request.clone())
            .await
            .unwrap();
        assert_eq!(scanner.properties().exact_num_rows(), exact, "{request:?}");
        // The files' metadata is cached, so neither proof opens an SST.
        let paths = reads.lock().unwrap().clone();
        assert!(paths.is_empty(), "COUNT opened SSTs: {paths:?}");
        assert_eq!(
            split_rows(&engine, region_id, request.clone()).await,
            split,
            "{request:?}"
        );
        assert_eq!(
            plain_rows(&engine, region_id, request).await,
            expected_count
        );
    }

    for (timestamp, delete, expected, split) in [
        (15 * 86_400_000, false, 14_001, splits.after_put),
        (86_400_000, true, 14_000, splits.after_delete),
    ] {
        let mut rows = test_util::build_rows_for_key("a", 0, 1, 0);
        rows[0].values[2].value_data = Some(ValueData::TimestampMillisecondValue(timestamp));
        let rows = api::v1::Rows {
            schema: schema.clone(),
            rows,
        };
        let request = if delete {
            RegionRequest::Delete(RegionDeleteRequest {
                rows,
                hint: None,
                partition_expr_version: None,
            })
        } else {
            RegionRequest::Put(RegionPutRequest {
                rows,
                hint: None,
                partition_expr_version: None,
                skip_wal: false,
            })
        };
        engine.handle_request(region_id, request).await.unwrap();
        assert_eq!(split_rows(&engine, region_id, hinted.clone()).await, split);
        assert_eq!(
            plain_rows(&engine, region_id, hinted.clone()).await,
            expected
        );
    }
    engine.stop().await.unwrap();
}

/// A captured memtable range bounds its rows by its container, not by the
/// rows present when it was captured. File A holds `a@100`, file B holds
/// `b@0` and `b@200`, and the memtable holds `a@memtable_second` when the
/// split is prepared. `a@100` is written again before the split executes.
///
/// - A time-series range reads its live series set, so it sees the later
///   write. In the same daily partition A overlaps the container and stays
///   residual, although it is disjoint from the memtable's rows. In another
///   partition A is exact, and the later write lands in a partition the scan
///   never captured.
/// - A bulk range reads the parts captured with it, so A is exact even in the
///   same partition, and the later write lands in a part the scan never read.
#[rstest::rstest]
#[case::time_series_same_partition("primary_key", "time_series", 0, None)]
#[case::time_series_other_partition("primary_key", "time_series", 2 * 86_400, Some((1, 1)))]
#[case::bulk_same_partition("flat", "bulk", 0, Some((1, 1)))]
#[tokio::test]
async fn test_metadata_aggr_split_bounds_memtables_by_container(
    #[case] sst_format: &str,
    #[case] memtable: &str,
    #[case] memtable_second: usize,
    #[case] split: Option<(usize, usize)>,
) {
    let mut env = TestEnv::new().await;
    let engine = env
        .create_engine(MitoConfig {
            experimental_metadata_aggr: true,
            ..Default::default()
        })
        .await;
    let region_id = RegionId::new(1, 1);
    let create = CreateRequestBuilder::new()
        .insert_option("sst_format", sst_format)
        .insert_option("memtable.type", memtable)
        .build();
    let schema = test_util::rows_schema(&create);
    engine
        .handle_request(region_id, RegionRequest::Create(create))
        .await
        .unwrap();
    let rows = |key: &str, seconds: &[usize]| api::v1::Rows {
        schema: schema.clone(),
        rows: seconds
            .iter()
            .flat_map(|&second| test_util::build_rows_for_key(key, second, second + 1, 0))
            .collect(),
    };
    put_and_flush_rows(&engine, region_id, rows("a", &[100])).await;
    put_and_flush_rows(&engine, region_id, rows("b", &[0, 200])).await;
    test_util::put_rows(&engine, region_id, rows("a", &[memtable_second])).await;

    let request = ScanRequest {
        filters: vec![col("tag_0").eq(lit("a"))],
        metadata_aggr_hint: Some(MetadataAggrHint::row_count()),
        ..Default::default()
    };
    let mut scanner = engine
        .handle_query(region_id, request.clone())
        .await
        .unwrap();
    let prepared = scanner.take_statistics_split();
    // Written after the split is prepared, before it executes.
    test_util::put_rows(&engine, region_id, rows("a", &[100])).await;

    let actual = match prepared {
        Some(prepared) => Some((
            prepared.exact_rows().unwrap(),
            scanned_rows(prepared.residual, request.clone()).await,
        )),
        None => None,
    };
    assert_eq!(actual, split);
    // Whether or not the scan splits, `a@100` is counted once.
    assert_eq!(plain_rows(&engine, region_id, request).await, 2);
    engine.stop().await.unwrap();
}

async fn put_and_flush_rows(engine: &MitoEngine, region_id: RegionId, rows: api::v1::Rows) {
    test_util::put_rows(engine, region_id, rows).await;
    test_util::flush_region(engine, region_id, None).await;
}

/// The COUNT rule wraps the partial COUNT over a split scan and merges the
/// metadata rows once. Without a split the plan is unchanged.
#[tokio::test]
async fn test_metadata_aggr_exec_merges_metadata_rows() {
    use api::v1::value::ValueData;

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
    let day_rows = |day: i64, rows: usize| {
        let mut rows = test_util::build_rows_for_key("a", 0, rows, 0);
        for (second, row) in rows.iter_mut().enumerate() {
            row.values[2].value_data = Some(ValueData::TimestampMillisecondValue(
                day * 86_400_000 + second as i64 * 1000,
            ));
        }
        api::v1::Rows {
            schema: schema.clone(),
            rows,
        }
    };
    put_and_flush_rows(&engine, region_id, day_rows(0, 7)).await;
    put_and_flush_rows(&engine, region_id, day_rows(1, 5)).await;
    // The memtable partition of day 2 is disjoint from both files.
    test_util::put_rows(&engine, region_id, day_rows(2, 3)).await;

    let hinted = ScanRequest {
        metadata_aggr_hint: Some(MetadataAggrHint::row_count()),
        ..Default::default()
    };
    let (plan, count) = sql_count(&engine, region_id, hinted.clone()).await;
    assert!(
        plan.contains("PartialStatAggrExec: exact_rows=12"),
        "{plan}"
    );
    assert_eq!(count, 15);

    // Distributed planning uses the registered state wrapper; its final
    // aggregate returns a struct whose first field is the merged COUNT state.
    let (plan, state) = sql_aggregate(
        &engine,
        region_id,
        hinted.clone(),
        "SELECT __count_state(1) FROM t",
    )
    .await;
    assert!(
        plan.contains("PartialStatAggrExec: exact_rows=12"),
        "{plan}"
    );
    let ScalarValue::Struct(state) = state else {
        panic!("expected a COUNT state struct");
    };
    assert_eq!(
        ScalarValue::try_from_array(state.column(0), 0).unwrap(),
        ScalarValue::Int64(Some(15)),
    );

    // Without the hint the scan carries no split.
    let (plan, count) = sql_count(&engine, region_id, ScanRequest::default()).await;
    assert!(!plan.contains("PartialStatAggrExec"), "{plan}");
    assert_eq!(count, 15);

    // A row in the partition of day 1 overlaps the second file; the first
    // file is still exact.
    test_util::put_rows(&engine, region_id, day_rows(1, 1)).await;
    let (plan, count) = sql_count(&engine, region_id, hinted.clone()).await;
    assert!(plan.contains("PartialStatAggrExec: exact_rows=7"), "{plan}");
    assert_eq!(count, 15);

    // A row in the partition of day 0 leaves no exact file.
    test_util::put_rows(&engine, region_id, day_rows(0, 1)).await;
    let (plan, count) = sql_count(&engine, region_id, hinted).await;
    assert!(!plan.contains("PartialStatAggrExec"), "{plan}");
    assert_eq!(count, 15);
    engine.stop().await.unwrap();
}

struct CountingScanner {
    inner: RegionScannerRef,
    scan_calls: Arc<AtomicUsize>,
}

impl std::fmt::Debug for CountingScanner {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.inner.fmt(f)
    }
}

impl datafusion::physical_plan::DisplayAs for CountingScanner {
    fn fmt_as(
        &self,
        t: datafusion::physical_plan::DisplayFormatType,
        f: &mut std::fmt::Formatter,
    ) -> std::fmt::Result {
        self.inner.fmt_as(t, f)
    }
}

impl RegionScanner for CountingScanner {
    fn name(&self) -> &str {
        self.inner.name()
    }

    fn properties(&self) -> &store_api::region_engine::ScannerProperties {
        self.inner.properties()
    }

    fn schema(&self) -> datatypes::schema::SchemaRef {
        self.inner.schema()
    }

    fn metadata(&self) -> store_api::metadata::RegionMetadataRef {
        self.inner.metadata()
    }

    fn prepare(&mut self, request: PrepareRequest) -> Result<(), common_error::ext::BoxedError> {
        self.inner.prepare(request)
    }

    fn scan_partition(
        &self,
        ctx: &store_api::region_engine::QueryScanContext,
        metrics_set: &datafusion::physical_plan::metrics::ExecutionPlanMetricsSet,
        partition: usize,
    ) -> Result<common_recordbatch::SendableRecordBatchStream, common_error::ext::BoxedError> {
        self.scan_calls.fetch_add(1, Ordering::SeqCst);
        self.inner.scan_partition(ctx, metrics_set, partition)
    }

    fn has_predicate_without_region(&self) -> bool {
        self.inner.has_predicate_without_region()
    }

    fn add_dyn_filter_to_predicate(
        &mut self,
        filter_exprs: Vec<Arc<dyn datafusion::physical_plan::PhysicalExpr>>,
    ) -> Vec<bool> {
        self.inner.add_dyn_filter_to_predicate(filter_exprs)
    }

    fn dyn_filters(&self) -> Vec<Arc<dyn datafusion::physical_plan::PhysicalExpr>> {
        self.inner.dyn_filters()
    }

    fn reset_state(&mut self) {
        self.inner.reset_state();
    }

    fn set_logical_region(&mut self, logical_region: bool) {
        self.inner.set_logical_region(logical_region);
    }

    fn set_query_load_region_id(&mut self, region_id: RegionId) {
        self.inner.set_query_load_region_id(region_id);
    }

    fn take_split(&mut self, kind: ScanSplitKind) -> Option<ScanSplit> {
        self.inner.take_split(kind)
    }

    fn snapshot_sequence(&self) -> Option<store_api::storage::SequenceNumber> {
        self.inner.snapshot_sequence()
    }
}

fn find_region_scan_exec(plan: &Arc<dyn ExecutionPlan>) -> Option<Arc<dyn ExecutionPlan>> {
    if (plan.as_ref() as &dyn std::any::Any)
        .downcast_ref::<RegionScanExec>()
        .is_some()
    {
        return Some(plan.clone());
    }
    for child in plan.children() {
        if let Some(found) = find_region_scan_exec(child) {
            return Some(found);
        }
    }
    None
}

#[tokio::test]
async fn test_ordinary_scan_exact_zero_and_count_windows() {
    use api::v1::value::ValueData;

    let mut env = TestEnv::new().await;
    let engine = env
        .create_engine(MitoConfig {
            experimental_metadata_aggr: false,
            ..Default::default()
        })
        .await;
    let region_id = RegionId::new(1, 1);
    let create = CreateRequestBuilder::new()
        .insert_option("append_mode", "true")
        .build();
    let schema = test_util::rows_schema(&create);
    engine
        .handle_request(region_id, RegionRequest::Create(create))
        .await
        .unwrap();

    let mut rows = test_util::build_rows_for_key("a", 0, 3, 0);
    for (row, ts) in rows.iter_mut().zip([0_i64, 50, 99]) {
        row.values[2].value_data = Some(ValueData::TimestampMillisecondValue(ts));
    }
    put_and_flush_rows(
        &engine,
        region_id,
        api::v1::Rows {
            schema: schema.clone(),
            rows,
        },
    )
    .await;

    let ts = |ms: i64| lit(ScalarValue::TimestampMillisecond(Some(ms), None));
    let window = |start: i64, end: i64| vec![col("ts").gt_eq(ts(start)).and(col("ts").lt(ts(end)))];

    for (filters, expected_stats, folds, expected_count) in [
        (vec![], Precision::Exact(3), true, 3_i64),
        (window(50, 51), Precision::Absent, false, 1),
        (window(1, 40), Precision::Absent, false, 0),
        (window(100, 101), Precision::Exact(0), true, 0),
    ] {
        let request = ScanRequest {
            filters,
            metadata_aggr_hint: None,
            ..Default::default()
        };
        let scanner = engine
            .handle_query(region_id, request.clone())
            .await
            .unwrap();
        let scan_calls = Arc::new(AtomicUsize::new(0));
        let wrapped: RegionScannerRef = Box::new(CountingScanner {
            inner: scanner,
            scan_calls: scan_calls.clone(),
        });
        let exec = Arc::new(RegionScanExec::new(wrapped, request.clone(), None).unwrap());
        let stats = StatisticsContext::new()
            .compute(exec.as_ref(), &StatisticsArgs::new())
            .unwrap();
        assert_eq!(stats.num_rows, expected_stats, "{request:?}");

        let ctx = count_context();
        ctx.register_table("t", Arc::new(CountTable { plan: exec }))
            .unwrap();
        let physical = ctx
            .sql("SELECT count(*) FROM t")
            .await
            .unwrap()
            .create_physical_plan()
            .await
            .unwrap();
        let rendered = displayable(physical.as_ref()).indent(true).to_string();
        assert_eq!(rendered.contains("PlaceholderRowExec"), folds, "{rendered}");
        let batches = collect(physical, ctx.task_ctx()).await.unwrap();
        assert_eq!(
            ScalarValue::try_from_array(batches[0].column(0), 0).unwrap(),
            ScalarValue::Int64(Some(expected_count))
        );
        if folds {
            assert_eq!(scan_calls.load(Ordering::SeqCst), 0, "{rendered}");
        } else {
            assert!(scan_calls.load(Ordering::SeqCst) > 0, "{rendered}");
        }
    }

    // (a) Hint set (as ScanHintRule does) with flag = false still folds with zero scan_partition calls.
    let hinted_empty = ScanRequest {
        filters: window(100, 101),
        metadata_aggr_hint: Some(MetadataAggrHint::row_count()),
        ..Default::default()
    };
    let scanner = engine
        .handle_query(region_id, hinted_empty.clone())
        .await
        .unwrap();
    let scan_calls = Arc::new(AtomicUsize::new(0));
    let exec = Arc::new(
        RegionScanExec::new(
            Box::new(CountingScanner {
                inner: scanner,
                scan_calls: scan_calls.clone(),
            }),
            hinted_empty.clone(),
            None,
        )
        .unwrap(),
    );
    let ctx = count_context();
    ctx.register_table("t", Arc::new(CountTable { plan: exec }))
        .unwrap();
    let physical = ctx
        .sql("SELECT count(*) FROM t")
        .await
        .unwrap()
        .create_physical_plan()
        .await
        .unwrap();
    let batches = collect(physical, ctx.task_ctx()).await.unwrap();
    assert_eq!(
        ScalarValue::try_from_array(batches[0].column(0), 0).unwrap(),
        ScalarValue::Int64(Some(0))
    );
    assert_eq!(scan_calls.load(Ordering::SeqCst), 0);

    // (c) Ordinary SELECT over [100, 101) ms through full physical optimizer (FilterPushdown +
    // EnsureRequirements) retains Exact(0) on the leaf RegionScanExec.
    let ordinary_empty = ScanRequest {
        filters: window(100, 101),
        metadata_aggr_hint: None,
        ..Default::default()
    };
    let scanner = engine
        .handle_query(region_id, ordinary_empty.clone())
        .await
        .unwrap();
    let exec = Arc::new(RegionScanExec::new(scanner, ordinary_empty, None).unwrap());
    let ctx = count_context();
    ctx.register_table("t", Arc::new(CountTable { plan: exec }))
        .unwrap();
    let physical = ctx
        .sql("SELECT tag_0, ts FROM t ORDER BY ts")
        .await
        .unwrap()
        .create_physical_plan()
        .await
        .unwrap();
    let leaf = find_region_scan_exec(&physical).expect("leaf RegionScanExec");
    let leaf_stats = StatisticsContext::new()
        .compute(leaf.as_ref(), &StatisticsArgs::new())
        .unwrap();
    assert_eq!(leaf_stats.num_rows, Precision::Exact(0));
    engine.stop().await.unwrap();

    // (b) With flag = true and hint = true, an unsupported extra predicate rejected by AggrFilters
    // must not overwrite the empty-read-set proof's Some(0).
    let mut env_on = TestEnv::new().await;
    let engine_on = env_on
        .create_engine(MitoConfig {
            experimental_metadata_aggr: true,
            ..Default::default()
        })
        .await;
    let create_on = CreateRequestBuilder::new()
        .insert_option("append_mode", "true")
        .build();
    let schema_on = test_util::rows_schema(&create_on);
    engine_on
        .handle_request(region_id, RegionRequest::Create(create_on))
        .await
        .unwrap();
    put_and_flush(&engine_on, region_id, &schema_on, 0..1).await;
    let gated_empty_with_unsupported = ScanRequest {
        filters: vec![
            col("ts").gt_eq(ts(100_000)).and(col("ts").lt(ts(101_000))),
            col("field_0").gt(lit(10.0_f64)),
        ],
        metadata_aggr_hint: Some(MetadataAggrHint::row_count()),
        ..Default::default()
    };
    let scanner_on = engine_on
        .handle_query(region_id, gated_empty_with_unsupported)
        .await
        .unwrap();
    assert_eq!(scanner_on.properties().exact_num_rows(), Some(0));
    engine_on.stop().await.unwrap();
}

#[tokio::test]
async fn test_memtable_concurrent_write_and_partition_visibility() {
    use api::v1::value::ValueData;
    use partition::expr::col as partition_col;

    use crate::manifest::action::RegionEdit;
    use crate::memtable::time_series::TimeSeriesMemtableBuilder;
    use crate::memtable::{MemtableBuilder, RangesOptions};

    let mut env = TestEnv::new().await;
    let engine = env
        .create_engine(MitoConfig {
            experimental_metadata_aggr: false,
            ..Default::default()
        })
        .await;

    let row_at = |schema: &Vec<api::v1::ColumnSchema>, key: &str, ts_ms: i64| {
        let mut rows = test_util::build_rows_for_key(key, 0, 1, 0);
        rows[0].values[2].value_data = Some(ValueData::TimestampMillisecondValue(ts_ms));
        api::v1::Rows {
            schema: schema.clone(),
            rows,
        }
    };
    let row_count = |plan: &RegionScanExec| {
        StatisticsContext::new()
            .compute(plan, &StatisticsArgs::new())
            .unwrap()
            .num_rows
    };

    // 1. Concurrent write sequence on BulkMemtable (sst_format = flat) vs
    //    TimeSeriesMemtable (sst_format = primary_key, dense PK).
    for (region_num, sst_format, expected_stats, expected_emitted, expected_sql_count) in [
        (1_u32, "flat", Precision::Exact(2), 2_usize, 2_i64),
        (2_u32, "primary_key", Precision::Absent, 3_usize, 3_i64),
    ] {
        let region_id = RegionId::new(10, region_num);
        let create = CreateRequestBuilder::new()
            .insert_option("append_mode", "true")
            .insert_option("sst_format", sst_format)
            .build();
        let schema = test_util::rows_schema(&create);
        engine
            .handle_request(region_id, RegionRequest::Create(create))
            .await
            .unwrap();

        test_util::put_rows(&engine, region_id, row_at(&schema, "a", 0)).await;
        test_util::put_rows(&engine, region_id, row_at(&schema, "a", 99)).await;

        let scanner = engine
            .handle_query(region_id, ScanRequest::default())
            .await
            .unwrap();
        let exec = Arc::new(RegionScanExec::new(scanner, ScanRequest::default(), None).unwrap());
        assert_eq!(row_count(exec.as_ref()), expected_stats, "{sst_format}");

        // Concurrent insert after scanner construction, before execution.
        test_util::put_rows(&engine, region_id, row_at(&schema, "a", 50)).await;

        let ctx = count_context();
        let batches = collect(exec.clone(), ctx.task_ctx()).await.unwrap();
        let emitted: usize = batches.iter().map(|b| b.num_rows()).sum();
        assert_eq!(emitted, expected_emitted, "{sst_format}");

        // Verify COUNT(*) plan & result on a fresh scanner built before another concurrent insert.
        let region_id_count = RegionId::new(11, region_num);
        let create_count = CreateRequestBuilder::new()
            .insert_option("append_mode", "true")
            .insert_option("sst_format", sst_format)
            .build();
        let schema_count = test_util::rows_schema(&create_count);
        engine
            .handle_request(region_id_count, RegionRequest::Create(create_count))
            .await
            .unwrap();
        test_util::put_rows(&engine, region_id_count, row_at(&schema_count, "a", 0)).await;
        test_util::put_rows(&engine, region_id_count, row_at(&schema_count, "a", 99)).await;
        let scanner_count = engine
            .handle_query(region_id_count, ScanRequest::default())
            .await
            .unwrap();
        test_util::put_rows(&engine, region_id_count, row_at(&schema_count, "a", 50)).await;
        let exec_count =
            Arc::new(RegionScanExec::new(scanner_count, ScanRequest::default(), None).unwrap());
        ctx.register_table("t", Arc::new(CountTable { plan: exec_count }))
            .unwrap();
        let physical = ctx
            .sql("SELECT count(*) FROM t")
            .await
            .unwrap()
            .create_physical_plan()
            .await
            .unwrap();
        let rendered = displayable(physical.as_ref()).indent(true).to_string();
        assert_eq!(
            rendered.contains("PlaceholderRowExec"),
            sst_format == "flat",
            "{rendered}"
        );
        let count_batches = collect(physical, ctx.task_ctx()).await.unwrap();
        assert_eq!(
            ScalarValue::try_from_array(count_batches[0].column(0), 0).unwrap(),
            ScalarValue::Int64(Some(expected_sql_count))
        );
    }

    // BulkMemtable with sequence bound reports has_fixed_rows == false.
    {
        let region = engine.get_region(RegionId::new(10, 1)).unwrap();
        let memtables = region.version().memtables.list_memtables();
        let ranges = memtables[0]
            .ranges(
                None,
                RangesOptions::default()
                    .with_sequence(store_api::storage::SequenceRange::new(None, Some(1))),
            )
            .unwrap();
        assert!(ranges.ranges.values().all(|r| !r.has_fixed_rows()));
    }

    // AllocTracker::done_allocating without WriteBufferManager marks frozen TimeSeriesMemtable fixed.
    {
        let metadata = engine.get_region(RegionId::new(10, 2)).unwrap().metadata();
        let ts_mem =
            TimeSeriesMemtableBuilder::new(None, false, crate::region::options::MergeMode::LastRow)
                .build(1, &metadata);
        assert!(
            !ts_mem
                .ranges(None, RangesOptions::default())
                .unwrap()
                .ranges[&0]
                .has_fixed_rows()
        );
        ts_mem.freeze().unwrap();
        assert!(
            ts_mem
                .ranges(None, RangesOptions::default())
                .unwrap()
                .ranges[&0]
                .has_fixed_rows()
        );
    }

    // SimpleBulkMemtable (no primary key, sst_format = primary_key) captures fixed batches.
    {
        let region_id = RegionId::new(12, 1);
        let mut create = CreateRequestBuilder::new()
            .insert_option("append_mode", "true")
            .insert_option("sst_format", "primary_key")
            .build();
        create.primary_key.clear();
        for col_meta in &mut create.column_metadatas {
            if col_meta.semantic_type == api::v1::SemanticType::Tag {
                col_meta.semantic_type = api::v1::SemanticType::Field;
            }
        }
        let schema = test_util::rows_schema(&create);
        engine
            .handle_request(region_id, RegionRequest::Create(create))
            .await
            .unwrap();
        test_util::put_rows(&engine, region_id, row_at(&schema, "a", 0)).await;
        test_util::put_rows(&engine, region_id, row_at(&schema, "a", 99)).await;
        let scanner = engine
            .handle_query(region_id, ScanRequest::default())
            .await
            .unwrap();
        let exec = RegionScanExec::new(scanner, ScanRequest::default(), None).unwrap();
        assert_eq!(row_count(&exec), Precision::Exact(2));
    }

    // 2. Frozen TimeSeriesMemtable holding tag_0 = 'a' and 'z' under partition rule tag_0 < 'm'.
    {
        let region_id = RegionId::new(13, 1);
        let part_expr = partition_col("tag_0")
            .lt(datatypes::value::Value::from("m"))
            .as_json_str()
            .unwrap();
        let create = CreateRequestBuilder::new()
            .insert_option("append_mode", "true")
            .insert_option("sst_format", "primary_key")
            .partition_expr_json(Some(part_expr))
            .build();
        let schema = test_util::rows_schema(&create);
        engine
            .handle_request(region_id, RegionRequest::Create(create))
            .await
            .unwrap();
        test_util::put_rows(&engine, region_id, row_at(&schema, "a", 10)).await;
        test_util::put_rows(&engine, region_id, row_at(&schema, "z", 20)).await;

        let region = engine.get_region(region_id).unwrap();
        region.version_control.freeze_mutable().unwrap();
        assert_eq!(region.version().memtables.immutables().len(), 1);

        let scanner = engine
            .handle_query(region_id, ScanRequest::default())
            .await
            .unwrap();
        let exec = Arc::new(RegionScanExec::new(scanner, ScanRequest::default(), None).unwrap());
        assert_eq!(row_count(exec.as_ref()), Precision::Absent);

        let (plan, count) = sql_count(&engine, region_id, ScanRequest::default()).await;
        assert!(!plan.contains("PlaceholderRowExec"), "{plan}");
        assert_eq!(count, 1);
    }

    // 3. Non-empty read sets with contradictory tag filter or historical SST skipped only by Pruner.
    {
        let region_id = RegionId::new(14, 1);
        let part_expr = partition_col("tag_0")
            .lt(datatypes::value::Value::from("m"))
            .as_json_str()
            .unwrap();
        let create = CreateRequestBuilder::new()
            .insert_option("append_mode", "true")
            .partition_expr_json(Some(part_expr))
            .build();
        let table_dir = create.table_dir.clone();
        let path_type = create.path_type;
        let schema = test_util::rows_schema(&create);
        engine
            .handle_request(region_id, RegionRequest::Create(create))
            .await
            .unwrap();

        put_and_flush_rows(&engine, region_id, row_at(&schema, "a", 10)).await;
        // Contradictory non-time predicate over a non-empty SST read set must report Absent.
        let contradictory = ScanRequest {
            filters: vec![col("tag_0").eq(lit("a")).and(col("tag_0").eq(lit("b")))],
            ..Default::default()
        };
        let scanner = engine
            .handle_query(region_id, contradictory.clone())
            .await
            .unwrap();
        let exec = RegionScanExec::new(scanner, contradictory, None).unwrap();
        assert_eq!(row_count(&exec), Precision::Absent);

        // Build an SST holding tag_0 = 'z' without a matching partition_expr (historical shared SST).
        let donor_id = RegionId::new(14, 2);
        let mut donor_create = CreateRequestBuilder::new()
            .insert_option("append_mode", "true")
            .build();
        donor_create.table_dir = table_dir.clone();
        engine
            .handle_request(donor_id, RegionRequest::Create(donor_create))
            .await
            .unwrap();
        put_and_flush_rows(&engine, donor_id, row_at(&schema, "z", 30)).await;
        let donor_file = engine.get_region(donor_id).unwrap().version().ssts.levels()[0]
            .files
            .values()
            .next()
            .unwrap()
            .clone();
        let region = engine.get_region(region_id).unwrap();
        let existing_file = region.version().ssts.levels()[0]
            .files
            .values()
            .next()
            .unwrap()
            .meta_ref()
            .clone();
        let store = region.access_layer.object_store().clone();
        let bytes = store
            .read(&donor_file.file_path(&table_dir, path_type))
            .await
            .unwrap();
        let mut imported = donor_file.meta_ref().clone();
        imported.region_id = region_id;
        imported.partition_expr = None;
        store
            .write(&imported.file_path(&table_dir, path_type), bytes)
            .await
            .unwrap();
        engine
            .edit_region(
                region_id,
                RegionEdit {
                    files_to_add: vec![imported.into()],
                    files_to_remove: vec![existing_file],
                    ..Default::default()
                },
            )
            .await
            .unwrap();

        let hist_scan = engine
            .handle_query(region_id, ScanRequest::default())
            .await
            .unwrap();
        let hist_exec = RegionScanExec::new(hist_scan, ScanRequest::default(), None).unwrap();
        assert_eq!(row_count(&hist_exec), Precision::Absent);
        let (_, count) = sql_count(&engine, region_id, ScanRequest::default()).await;
        assert_eq!(count, 0);
    }

    engine.stop().await.unwrap();
}

#[tokio::test]
async fn test_frozen_time_series_memtable_sequence_fence() {
    use store_api::storage::SequenceRange;

    use crate::memtable::RangesOptions;

    let mut env = TestEnv::new().await;
    let engine = env
        .create_engine(MitoConfig {
            experimental_metadata_aggr: false,
            ..Default::default()
        })
        .await;
    let region_id = RegionId::new(1, 1);
    let create = CreateRequestBuilder::new()
        .insert_option("append_mode", "true")
        .insert_option("sst_format", "primary_key")
        .build();
    let schema = test_util::rows_schema(&create);
    engine
        .handle_request(region_id, RegionRequest::Create(create))
        .await
        .unwrap();

    let row_at = |ts| api::v1::Rows {
        schema: schema.clone(),
        rows: test_util::build_rows_for_key("a", ts, ts + 1, 0),
    };
    test_util::put_rows(&engine, region_id, row_at(0)).await;
    let region = engine.get_region(region_id).unwrap();
    let fence = region.find_committed_sequence();
    test_util::put_rows(&engine, region_id, row_at(1)).await;
    region.version_control.freeze_mutable().unwrap();

    let version = region.version();
    let immutables = version.memtables.immutables();
    assert_eq!(immutables.len(), 1);
    let (memtable, _) = &immutables[0];
    let ctx = count_context();
    for (max_sequence, expected_stats, expected_rows) in [
        (Some(fence), Precision::Absent, 1),
        (None, Precision::Exact(2), 2),
    ] {
        let ranges = memtable
            .ranges(
                None,
                RangesOptions::default().with_sequence(SequenceRange::new(None, max_sequence)),
            )
            .unwrap();
        let range = &ranges.ranges[&0];
        assert_eq!(range.stats().num_rows(), 2);
        assert_eq!(range.has_fixed_rows(), max_sequence.is_none());

        let request = ScanRequest {
            memtable_max_sequence: max_sequence,
            ..Default::default()
        };
        let scanner = engine
            .handle_query(region_id, request.clone())
            .await
            .unwrap();
        let exec = Arc::new(RegionScanExec::new(scanner, request.clone(), None).unwrap());
        let stats = StatisticsContext::new()
            .compute(exec.as_ref(), &StatisticsArgs::new())
            .unwrap();
        assert_eq!(stats.num_rows, expected_stats);
        let batches = collect(exec, ctx.task_ctx()).await.unwrap();
        assert_eq!(
            batches.iter().map(|batch| batch.num_rows()).sum::<usize>(),
            expected_rows
        );

        let (plan, count) = sql_count(&engine, region_id, request).await;
        assert_eq!(
            plan.contains("PlaceholderRowExec"),
            max_sequence.is_none(),
            "{plan}"
        );
        assert_eq!(count, expected_rows as i64);
    }

    engine.stop().await.unwrap();
}

#[rstest::rstest]
#[case::unordered("UnorderedScan", true, None)]
#[case::seq("SeqScan", false, None)]
#[case::series(
    "SeriesScan",
    false,
    Some(store_api::storage::TimeSeriesDistribution::PerSeries)
)]
#[tokio::test]
async fn test_scanner_dyn_filter_mask_and_reset_across_modes(
    #[case] expected_name: &str,
    #[case] append: bool,
    #[case] distribution: Option<store_api::storage::TimeSeriesDistribution>,
) {
    use datafusion::physical_plan::filter_pushdown::{
        ChildFilterPushdownResult, ChildPushdownResult, FilterPushdownPhase, PushedDown,
    };

    let mut env = TestEnv::new().await;
    let engine = env
        .create_engine(MitoConfig {
            experimental_metadata_aggr: true,
            schedule_compaction_after_edit: false,
            ..Default::default()
        })
        .await;
    let region_id = RegionId::new(20, 1);
    let create = CreateRequestBuilder::new()
        .insert_option("append_mode", if append { "true" } else { "false" })
        .build();
    let schema = test_util::rows_schema(&create);
    engine
        .handle_request(region_id, RegionRequest::Create(create))
        .await
        .unwrap();

    put_and_flush_rows(
        &engine,
        region_id,
        api::v1::Rows {
            schema: schema.clone(),
            rows: test_util::build_rows_for_key("a", 0, 2, 0),
        },
    )
    .await;
    put_and_flush_rows(
        &engine,
        region_id,
        api::v1::Rows {
            schema: schema.clone(),
            rows: test_util::build_rows_for_key("b", 10, 12, 0),
        },
    )
    .await;

    let request = ScanRequest {
        distribution,
        metadata_aggr_hint: (!append).then(MetadataAggrHint::row_count),
        ..Default::default()
    };
    let scanner = engine
        .handle_query(region_id, request.clone())
        .await
        .unwrap();
    assert_eq!(scanner.name(), expected_name);
    let plan = Arc::new(RegionScanExec::new(scanner, request, None).unwrap());
    let ranges = plan.get_partition_ranges();
    assert_eq!(ranges.len(), 2);

    let num_rows = |exec: &dyn ExecutionPlan| {
        StatisticsContext::new()
            .compute(exec, &StatisticsArgs::new())
            .unwrap()
            .num_rows
    };
    let pushdown =
        |exec: &RegionScanExec, filters: Vec<Arc<dyn datafusion::physical_plan::PhysicalExpr>>| {
            exec.handle_child_pushdown_result(
                FilterPushdownPhase::Post,
                ChildPushdownResult {
                    parent_filters: filters
                        .into_iter()
                        .map(|filter| ChildFilterPushdownResult {
                            filter,
                            child_results: vec![PushedDown::No],
                        })
                        .collect(),
                    self_filters: vec![],
                },
                &datafusion::config::ConfigOptions::default(),
            )
            .unwrap()
        };

    assert_eq!(num_rows(plan.as_ref()), Precision::Exact(4));

    // No-op FilterPushdown and rejected static filter preserve Exact(4).
    pushdown(&plan, vec![]);
    pushdown(&plan, vec![physical_lit(true)]);
    assert_eq!(num_rows(plan.as_ref()), Precision::Exact(4));

    // Accepted dynamic filter masks statistics to Absent and survives a later empty pushdown.
    let ts_col = physical_col("ts", plan.schema().as_ref()).unwrap();
    let dyn_filter = Arc::new(DynamicFilterPhysicalExpr::new(
        vec![ts_col],
        physical_lit(true),
    ));
    let res = pushdown(&plan, vec![dyn_filter.clone()]);
    assert!(matches!(res.filters.as_slice(), [PushedDown::Yes]));
    assert_eq!(num_rows(plan.as_ref()), Precision::Absent);
    pushdown(&plan, vec![]);
    assert_eq!(num_rows(plan.as_ref()), Precision::Absent);

    // Reordering whole-scan ranges and resetting restores Exact(4).
    let reordered = Arc::new(
        plan.with_new_partitions(vec![vec![ranges[1]], vec![ranges[0]]], 2)
            .unwrap(),
    );
    let reset = Arc::clone(&reordered).reset_state().unwrap();
    assert_eq!(num_rows(reset.as_ref()), Precision::Exact(4));

    // Subsetting ranges while filtered leaves reset_state() permanently Absent.
    pushdown(&reordered, vec![dyn_filter]);
    assert_eq!(num_rows(reordered.as_ref()), Precision::Absent);
    let narrowed = Arc::new(
        reordered
            .with_new_partitions(vec![vec![ranges[0]]], 1)
            .unwrap(),
    );
    let reset_narrowed = narrowed.reset_state().unwrap();
    assert_eq!(num_rows(reset_narrowed.as_ref()), Precision::Absent);

    engine.stop().await.unwrap();
}

#[rstest::rstest]
#[case::ordinary(false, 1)]
#[case::missing_group_count(true, 0)]
#[case::stale_group_count(true, 2)]
#[tokio::test]
async fn test_legacy_sst_zero_num_rows_contract(#[case] split: bool, #[case] manifest_groups: u64) {
    use crate::manifest::action::RegionEdit;

    let reads = Arc::new(AtomicUsize::new(0));
    let observed = reads.clone();
    let layer = MockLayerBuilder::default()
        .reader_factory(Arc::new(move |path, _, inner| {
            if path.ends_with(".parquet") {
                observed.fetch_add(1, Ordering::SeqCst);
            }
            inner
        }))
        .build()
        .unwrap();
    let mut env = TestEnv::new().await.with_mock_layer(layer);
    let engine = env
        .create_engine(MitoConfig {
            experimental_metadata_aggr: split,
            ..Default::default()
        })
        .await;
    let region_id = RegionId::new(30, 1);
    let create = CreateRequestBuilder::new()
        .insert_option("append_mode", "true")
        .build();
    let table_dir = create.table_dir.clone();
    let path_type = create.path_type;
    let schema = test_util::rows_schema(&create);
    engine
        .handle_request(region_id, RegionRequest::Create(create))
        .await
        .unwrap();
    put_and_flush(&engine, region_id, &schema, 0..3).await;

    let region = engine.get_region(region_id).unwrap();
    let old_handle = region.version().ssts.levels()[0]
        .files
        .values()
        .next()
        .unwrap()
        .clone();
    let store = region.access_layer.object_store().clone();
    let bytes = store
        .read(&old_handle.file_path(&table_dir, path_type))
        .await
        .unwrap();
    let mut legacy_file = old_handle.meta_ref().clone();
    legacy_file.file_id = store_api::storage::FileId::random();
    legacy_file.num_rows = 0;
    assert_eq!(legacy_file.num_row_groups, 1);
    legacy_file.num_row_groups = manifest_groups;
    store
        .write(&legacy_file.file_path(&table_dir, path_type), bytes)
        .await
        .unwrap();
    let legacy_file_id = legacy_file.file_id;
    engine
        .edit_region(
            region_id,
            RegionEdit {
                files_to_add: vec![legacy_file.into()],
                files_to_remove: vec![old_handle.meta_ref().clone()],
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(region.version().ssts.levels()[0].files.len(), 1);
    assert_eq!(
        region.version().ssts.levels()[0].files[&legacy_file_id].num_rows(),
        0
    );

    // Read every row before and after warming the footer, including when
    // the manifest omits both the row count and the row group count.
    let legacy_id = RegionFileId::new(region_id, legacy_file_id);
    for warm in [false, true] {
        let footer = engine
            .cache_manager()
            .get_parquet_meta_data_from_mem_cache(legacy_id)
            .await;
        assert_eq!(footer.is_some(), warm);
        assert_eq!(
            plain_rows(&engine, region_id, ScanRequest::default()).await,
            3,
            "warm={warm}"
        );
    }

    reads.store(0, Ordering::SeqCst);
    // Retained legacy SST reports Absent even when a decoded footer is cached, with zero reads.
    let retained_scan = engine
        .handle_query(region_id, ScanRequest::default())
        .await
        .unwrap();
    let retained_exec = RegionScanExec::new(retained_scan, ScanRequest::default(), None).unwrap();
    let retained_stats = StatisticsContext::new()
        .compute(&retained_exec, &StatisticsArgs::new())
        .unwrap();
    assert_eq!(retained_stats.num_rows, Precision::Absent);
    assert_eq!(reads.load(Ordering::SeqCst), 0);

    // When time-pruned out of an otherwise empty read set, empty-scan proof still yields Exact(0).
    let ts = |ms: i64| lit(ScalarValue::TimestampMillisecond(Some(ms), None));
    let pruned_req = ScanRequest {
        filters: vec![col("ts").gt_eq(ts(100_000)).and(col("ts").lt(ts(101_000)))],
        ..Default::default()
    };
    let pruned_scan = engine
        .handle_query(region_id, pruned_req.clone())
        .await
        .unwrap();
    let pruned_exec = RegionScanExec::new(pruned_scan, pruned_req, None).unwrap();
    let pruned_stats = StatisticsContext::new()
        .compute(&pruned_exec, &StatisticsArgs::new())
        .unwrap();
    assert_eq!(pruned_stats.num_rows, Precision::Exact(0));
    assert_eq!(reads.load(Ordering::SeqCst), 0);

    if split {
        let request = ScanRequest {
            metadata_aggr_hint: Some(MetadataAggrHint::row_count()),
            ..Default::default()
        };
        assert!(
            split_rows(&engine, region_id, request.clone())
                .await
                .is_none()
        );
        // A later file can supply an exact count. Never drop the legacy file
        // from the residual, regardless of its footer cache state.
        put_and_flush(&engine, region_id, &schema, 10..12).await;
        engine
            .cache_manager()
            .remove_parquet_meta_data(legacy_id)
            .await;
        for warm in [false, true] {
            let footer = engine
                .cache_manager()
                .get_parquet_meta_data_from_mem_cache(legacy_id)
                .await;
            assert_eq!(footer.is_some(), warm);
            assert_eq!(
                split_rows(&engine, region_id, request.clone()).await,
                Some((2, 3))
            );
        }
    }
    engine.stop().await.unwrap();
}

#[tokio::test]
async fn test_partitioned_bulk_memtable_decimal_and_signed_zero_float_pk() {
    use api::helper::{ColumnDataTypeWrapper, to_grpc_value};
    use api::v1::value::ValueData;
    use datatypes::prelude::ConcreteDataType;
    use partition::expr::col as partition_col;

    use crate::memtable::RangesOptions;

    let mut env = TestEnv::new().await;
    let engine = env
        .create_engine(MitoConfig {
            experimental_metadata_aggr: false,
            ..Default::default()
        })
        .await;

    let row_count = |plan: &RegionScanExec| {
        StatisticsContext::new()
            .compute(plan, &StatisticsArgs::new())
            .unwrap()
            .num_rows
    };

    // 1. DECIMAL(10, 2) leading primary key in partitioned BulkMemtable must never panic on
    //    `Value::Ord`, proves Exact(2) when within bounds, and reports Absent when straddling.
    let dec = |unscaled: i128| {
        datatypes::value::Value::try_from(ScalarValue::Decimal128(Some(unscaled), 10, 2)).unwrap()
    };
    let decimal_part_expr = partition_col("tag_0").lt(dec(5000)).as_json_str().unwrap();

    for (region_num, second_val, expected_stats, expected_count) in [
        (1_u32, 2000_i128, Precision::Exact(2), 2_i64),
        (2_u32, 9900_i128, Precision::Absent, 1_i64),
    ] {
        let region_id = RegionId::new(40, region_num);
        let mut create = CreateRequestBuilder::new()
            .insert_option("append_mode", "true")
            .partition_expr_json(Some(decimal_part_expr.clone()))
            .build();
        create.column_metadatas[0].column_schema.data_type =
            ConcreteDataType::decimal128_datatype(10, 2);
        let (datatype, datatype_ext) =
            ColumnDataTypeWrapper::try_from(ConcreteDataType::decimal128_datatype(10, 2))
                .unwrap()
                .to_parts();
        let mut schema = test_util::rows_schema(&create);
        schema[0].datatype = datatype as i32;
        schema[0].datatype_extension = datatype_ext;
        engine
            .handle_request(region_id, RegionRequest::Create(create))
            .await
            .unwrap();

        let dec_row = |unscaled: i128, ts_ms: i64| {
            let mut rows = test_util::build_rows_for_key("unused", 0, 1, 0);
            rows[0].values[0] = to_grpc_value(dec(unscaled));
            rows[0].values[2].value_data = Some(ValueData::TimestampMillisecondValue(ts_ms));
            api::v1::Rows {
                schema: schema.clone(),
                rows,
            }
        };
        test_util::put_rows(&engine, region_id, dec_row(1000, 10)).await;
        test_util::put_rows(&engine, region_id, dec_row(second_val, 20)).await;

        let scanner = engine
            .handle_query(region_id, ScanRequest::default())
            .await
            .unwrap();
        let exec = RegionScanExec::new(scanner, ScanRequest::default(), None).unwrap();
        assert_eq!(row_count(&exec), expected_stats);
        let (_, count) = sql_count(&engine, region_id, ScanRequest::default()).await;
        assert_eq!(count, expected_count);
    }

    // Non-append DECIMAL PK partitioned on `ts` skips PK bound decoding and keeps `has_fixed_rows == false`.
    {
        let region_id = RegionId::new(40, 3);
        let ts_part_expr = partition_col("ts")
            .gt_eq(datatypes::value::Value::Timestamp(
                common_time::Timestamp::new_millisecond(0),
            ))
            .as_json_str()
            .unwrap();
        let mut create = CreateRequestBuilder::new()
            .insert_option("append_mode", "false")
            .partition_expr_json(Some(ts_part_expr))
            .build();
        create.column_metadatas[0].column_schema.data_type =
            ConcreteDataType::decimal128_datatype(10, 2);
        let (datatype, datatype_ext) =
            ColumnDataTypeWrapper::try_from(ConcreteDataType::decimal128_datatype(10, 2))
                .unwrap()
                .to_parts();
        let mut schema = test_util::rows_schema(&create);
        schema[0].datatype = datatype as i32;
        schema[0].datatype_extension = datatype_ext;
        engine
            .handle_request(region_id, RegionRequest::Create(create))
            .await
            .unwrap();

        let mut rows = test_util::build_rows_for_key("unused", 0, 1, 0);
        rows[0].values[0] = to_grpc_value(dec(1000));
        rows[0].values[2].value_data = Some(ValueData::TimestampMillisecondValue(10));
        test_util::put_rows(&engine, region_id, api::v1::Rows { schema, rows }).await;
        let region = engine.get_region(region_id).unwrap();
        let memtables = region.version().memtables.list_memtables();
        let ranges = memtables[0].ranges(None, RangesOptions::default()).unwrap();
        assert!(ranges.ranges.values().all(|r| !r.has_fixed_rows()));
        let batches = common_recordbatch::RecordBatches::try_collect(
            engine
                .scan_to_stream(region_id, ScanRequest::default())
                .await
                .unwrap(),
        )
        .await
        .unwrap();
        assert_eq!(batches.iter().map(|b| b.num_rows()).sum::<usize>(), 1);
    }

    // 2. Float64 leading primary key with ±0.0 partition bounds must conservatively report
    //    Absent rather than publishing Exact(1) from normalized memcomparable key bytes.
    for (region_num, expr, expected_emitted) in [
        (
            4_u32,
            partition_col("tag_0").gt_eq(datatypes::value::Value::from(0.0_f64)),
            1_i64,
        ),
        (
            5_u32,
            partition_col("tag_0").gt(datatypes::value::Value::from(-0.0_f64)),
            0_i64,
        ),
    ] {
        let region_id = RegionId::new(40, region_num);
        let mut create = CreateRequestBuilder::new()
            .insert_option("append_mode", "true")
            .partition_expr_json(Some(expr.as_json_str().unwrap()))
            .build();
        create.column_metadatas[0].column_schema.data_type = ConcreteDataType::float64_datatype();
        let mut schema = test_util::rows_schema(&create);
        schema[0].datatype = api::v1::ColumnDataType::Float64 as i32;
        engine
            .handle_request(region_id, RegionRequest::Create(create))
            .await
            .unwrap();

        let mut rows = test_util::build_rows_for_key("unused", 0, 1, 0);
        rows[0].values[0].value_data = Some(ValueData::F64Value(-0.0_f64));
        rows[0].values[2].value_data = Some(ValueData::TimestampMillisecondValue(10));
        test_util::put_rows(&engine, region_id, api::v1::Rows { schema, rows }).await;

        let scanner = engine
            .handle_query(region_id, ScanRequest::default())
            .await
            .unwrap();
        let exec = RegionScanExec::new(scanner, ScanRequest::default(), None).unwrap();
        assert_eq!(row_count(&exec), Precision::Absent);
        let (plan, count) = sql_count(&engine, region_id, ScanRequest::default()).await;
        assert!(!plan.contains("PlaceholderRowExec"), "{plan}");
        assert_eq!(count, expected_emitted);
    }

    // 3. Frozen deduplicating TimeSeriesMemtable keeps `has_fixed_rows == false` while
    //    still recording `captured_time_range`.
    {
        let region_id = RegionId::new(40, 6);
        let create = CreateRequestBuilder::new()
            .insert_option("append_mode", "false")
            .insert_option("sst_format", "primary_key")
            .build();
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
                rows: test_util::build_rows_for_key("a", 0, 1, 0),
            },
        )
        .await;
        test_util::put_rows(
            &engine,
            region_id,
            api::v1::Rows {
                schema,
                rows: test_util::build_rows_for_key("a", 0, 1, 1),
            },
        )
        .await;
        let region = engine.get_region(region_id).unwrap();
        region.version_control.freeze_mutable().unwrap();
        let immutables = region.version().memtables.immutables().to_vec();
        let range = &immutables[0]
            .0
            .ranges(None, RangesOptions::default())
            .unwrap()
            .ranges[&0];
        assert!(!range.has_fixed_rows());
        assert!(range.captured_time_range().is_some());
    }

    engine.stop().await.unwrap();
}

/// Plans and runs a multi-column SQL aggregate over a Mito scan.
async fn sql_multi_aggregate(
    engine: &MitoEngine,
    region_id: RegionId,
    request: ScanRequest,
    sql: &str,
) -> (String, Vec<ScalarValue>) {
    let (ctx, plan) = plan_aggregate(engine, region_id, request, sql).await;
    collect_aggregate(ctx, plan).await
}

async fn collect_aggregate(
    ctx: SessionContext,
    plan: Arc<dyn ExecutionPlan>,
) -> (String, Vec<ScalarValue>) {
    let text = displayable(plan.as_ref()).indent(true).to_string();
    let batches = collect(plan, ctx.task_ctx()).await.unwrap();
    assert_eq!(
        batches.iter().map(|batch| batch.num_rows()).sum::<usize>(),
        1
    );
    let values = (0..batches[0].num_columns())
        .map(|col| ScalarValue::try_from_array(batches[0].column(col), 0).unwrap())
        .collect();
    (text, values)
}

#[tokio::test]
async fn test_metadata_aggr_min_max_ts_exact_empty_and_split() {
    use api::v1::value::ValueData;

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
    let engine = env
        .create_engine(MitoConfig {
            experimental_metadata_aggr: true,
            min_compaction_interval: Duration::from_secs(3600),
            schedule_compaction_after_edit: false,
            ..Default::default()
        })
        .await;
    let region_id = RegionId::new(1, 1);
    let create = CreateRequestBuilder::new()
        .insert_option("compaction.type", "twcs")
        .insert_option("compaction.twcs.trigger_file_num", "2")
        .build();
    let schema = test_util::rows_schema(&create);
    let region = engine;
    region
        .handle_request(region_id, RegionRequest::Create(create))
        .await
        .unwrap();
    let ts_id = region
        .get_metadata(region_id)
        .await
        .unwrap()
        .time_index_column()
        .column_id;
    let hint = MetadataAggrHint::row_count()
        .with_column(ts_id, ColumnStatFlags::min().union(ColumnStatFlags::max()));
    let hinted = ScanRequest {
        metadata_aggr_hint: Some(hint.clone()),
        ..Default::default()
    };

    // 1. Empty region: MIN(ts) and MAX(ts) must fold to typed NULLs, COUNT to 0.
    let (plan, empty_vals) = sql_multi_aggregate(
        &region,
        region_id,
        hinted.clone(),
        "SELECT count(*), min(ts), max(ts) FROM t",
    )
    .await;
    assert!(plan.contains("PlaceholderRowExec"), "{plan}");
    assert_eq!(
        empty_vals,
        vec![
            ScalarValue::Int64(Some(0)),
            ScalarValue::TimestampMillisecond(None, None),
            ScalarValue::TimestampMillisecond(None, None),
        ]
    );
    let (dist_plan, empty_states) = sql_multi_aggregate(
        &region,
        region_id,
        hinted.clone(),
        "SELECT __count_state(1), __min_state(ts), __max_state(ts) FROM t",
    )
    .await;
    assert!(dist_plan.contains("PlaceholderRowExec"), "{dist_plan}");
    for (idx, expected) in [
        ScalarValue::Int64(Some(0)),
        ScalarValue::TimestampMillisecond(None, None),
        ScalarValue::TimestampMillisecond(None, None),
    ]
    .into_iter()
    .enumerate()
    {
        let ScalarValue::Struct(state) = &empty_states[idx] else {
            panic!("expected struct state at {idx}");
        };
        assert_eq!(
            ScalarValue::try_from_array(state.column(0), 0).unwrap(),
            expected
        );
    }

    // 2. Settled daily files: full exact folding with 0 `.parquet` data reads.
    let day_rows = |day: i64, count: usize| {
        let mut rows = test_util::build_rows_for_key("a", 0, count, 0);
        for (second, row) in rows.iter_mut().enumerate() {
            row.values[2].value_data = Some(ValueData::TimestampMillisecondValue(
                day * 86_400_000 + second as i64 * 1000,
            ));
        }
        api::v1::Rows {
            schema: schema.clone(),
            rows,
        }
    };
    put_and_flush_rows(&region, region_id, day_rows(1, 3)).await;
    put_and_flush_rows(&region, region_id, day_rows(2, 4)).await;
    let manifest = region
        .get_region(region_id)
        .unwrap()
        .region_ctx
        .manifest()
        .await;
    assert_eq!(manifest.files.len(), 2);
    wait_for_sst_meta_prewarm(&region, &manifest).await;
    reads.store(0, Ordering::Relaxed);

    let (exact_plan, exact_vals) = sql_multi_aggregate(
        &region,
        region_id,
        hinted.clone(),
        "SELECT count(*), min(ts), max(ts) FROM t",
    )
    .await;
    assert!(exact_plan.contains("PlaceholderRowExec"), "{exact_plan}");
    assert_eq!(reads.load(Ordering::Relaxed), 0, "warm footers need 0 I/O");
    let (_, oracle_vals) = sql_multi_aggregate(
        &region,
        region_id,
        ScanRequest::default(),
        "SELECT count(*), min(ts), max(ts) FROM t",
    )
    .await;
    assert_eq!(exact_vals, oracle_vals);
    assert_eq!(
        exact_vals,
        vec![
            ScalarValue::Int64(Some(7)),
            ScalarValue::TimestampMillisecond(Some(86_400_000), None),
            ScalarValue::TimestampMillisecond(Some(2 * 86_400_000 + 3_000), None),
        ]
    );

    // 3a. Disjoint memtable rows on day 3 (newer max): MIN comes from SSTs,
    // MAX comes from residual memtable rows via PartialStatAggrExec.
    test_util::put_rows(&region, region_id, day_rows(3, 2)).await;
    let (split_plan, split_vals) = sql_multi_aggregate(
        &region,
        region_id,
        hinted.clone(),
        "SELECT count(*), min(ts), max(ts) FROM t",
    )
    .await;
    assert!(
        split_plan.contains("PartialStatAggrExec: exact_rows=7"),
        "{split_plan}"
    );
    let (_, split_oracle) = sql_multi_aggregate(
        &region,
        region_id,
        ScanRequest::default(),
        "SELECT count(*), min(ts), max(ts) FROM t",
    )
    .await;
    assert_eq!(split_vals, split_oracle);
    assert_eq!(
        split_vals,
        vec![
            ScalarValue::Int64(Some(9)),
            ScalarValue::TimestampMillisecond(Some(86_400_000), None),
            ScalarValue::TimestampMillisecond(Some(3 * 86_400_000 + 1_000), None),
        ]
    );

    // Distributed state functions over the same split scan.
    let (state_plan, dist_states) = sql_multi_aggregate(
        &region,
        region_id,
        hinted.clone(),
        "SELECT __count_state(1), __min_state(ts), __max_state(ts) FROM t",
    )
    .await;
    assert!(
        state_plan.contains("PartialStatAggrExec: exact_rows=7"),
        "{state_plan}"
    );
    for (idx, expected) in split_vals.into_iter().enumerate() {
        let ScalarValue::Struct(state) = &dist_states[idx] else {
            panic!("expected struct state at {idx}");
        };
        assert_eq!(
            ScalarValue::try_from_array(state.column(0), 0).unwrap(),
            expected
        );
    }

    // 3b. Flush day 3 into a settled SST, then insert disjoint memtable rows
    // on day 0 (older min): MIN comes from residual memtable rows while MAX
    // comes from SST metadata.
    test_util::flush_region(&region, region_id, None).await;
    let manifest = region
        .get_region(region_id)
        .unwrap()
        .region_ctx
        .manifest()
        .await;
    assert_eq!(manifest.files.len(), 3);
    wait_for_sst_meta_prewarm(&region, &manifest).await;

    test_util::put_rows(&region, region_id, day_rows(0, 2)).await;
    let (older_plan, older_vals) = sql_multi_aggregate(
        &region,
        region_id,
        hinted.clone(),
        "SELECT count(*), min(ts), max(ts) FROM t",
    )
    .await;
    assert!(
        older_plan.contains("PartialStatAggrExec: exact_rows=9"),
        "{older_plan}"
    );
    let (_, older_oracle) = sql_multi_aggregate(
        &region,
        region_id,
        ScanRequest::default(),
        "SELECT count(*), min(ts), max(ts) FROM t",
    )
    .await;
    assert_eq!(older_vals, older_oracle);
    assert_eq!(
        older_vals,
        vec![
            ScalarValue::Int64(Some(11)),
            ScalarValue::TimestampMillisecond(Some(0), None),
            ScalarValue::TimestampMillisecond(Some(3 * 86_400_000 + 1_000), None),
        ]
    );

    let (older_state_plan, older_dist_states) = sql_multi_aggregate(
        &region,
        region_id,
        hinted,
        "SELECT __count_state(1), __min_state(ts), __max_state(ts) FROM t",
    )
    .await;
    assert!(
        older_state_plan.contains("PartialStatAggrExec: exact_rows=9"),
        "{older_state_plan}"
    );
    for (idx, expected) in older_vals.into_iter().enumerate() {
        let ScalarValue::Struct(state) = &older_dist_states[idx] else {
            panic!("expected struct state at {idx}");
        };
        assert_eq!(
            ScalarValue::try_from_array(state.column(0), 0).unwrap(),
            expected
        );
    }

    region.stop().await.unwrap();
}

/// A covers [10, 20], B covers [2, 8]. The unflushed rows change both
/// extrema and repeat A's (key, timestamp) at 15 seconds.
#[tokio::test]
async fn test_metadata_aggr_unordered_split() {
    use common_base::readable_size::ReadableSize;

    let reads = Arc::new(Mutex::new(Vec::new()));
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
    let engine = env
        .create_engine(MitoConfig {
            experimental_metadata_aggr: true,
            enable_write_cache: false,
            page_cache_size: ReadableSize(0),
            vector_cache_size: ReadableSize(0),
            range_result_cache_size: ReadableSize(0),
            preload_index_cache: false,
            schedule_compaction_after_edit: false,
            ..Default::default()
        })
        .await;
    let region_id = RegionId::new(1, 1);
    let earlier = flush_disjoint_ssts(&engine, region_id, true).await;
    let metadata = engine.get_metadata(region_id).await.unwrap();
    let ts_id = metadata.time_index_column().column_id;
    let hint = MetadataAggrHint::row_count()
        .with_column(ts_id, ColumnStatFlags::min().union(ColumnStatFlags::max()));
    let filtered = partial_time_request();
    assert_eq!(
        split_rows(&engine, region_id, filtered.clone()).await,
        Some((3, 1))
    );
    let (plan, count) = sql_count(&engine, region_id, filtered.clone()).await;
    assert_eq!(count, 4);
    assert!(plan.contains("PartialStatAggrExec: exact_rows=3"), "{plan}");

    let rows = api::v1::Rows {
        schema: metadata
            .column_metadatas
            .iter()
            .map(test_util::column_metadata_to_column_schema)
            .collect(),
        rows: [1, 15, 30]
            .into_iter()
            .flat_map(|ts| test_util::build_rows_for_key("a", ts, ts + 1, 0))
            .collect(),
    };
    test_util::put_rows(&engine, region_id, rows).await;
    let count_request = ScanRequest {
        metadata_aggr_hint: Some(MetadataAggrHint::row_count()),
        ..Default::default()
    };
    let (plan, count) = sql_count(&engine, region_id, count_request).await;
    assert_eq!(count, 8);
    assert!(plan.contains("PlaceholderRowExec"), "{plan}");

    let ts = |ms| lit(ScalarValue::TimestampMillisecond(Some(ms), None));
    for (filters, exact, remaining, expected_file, (count, min, max)) in [
        (vec![], 5, 3, None, (8, 1_000, 30_000)),
        (filtered.filters, 3, 3, Some(earlier), (6, 8_000, 30_000)),
        (
            vec![col("ts").gt_eq(ts(2_000)).and(col("ts").lt_eq(ts(8_000)))],
            2,
            0,
            None,
            (2, 2_000, 8_000),
        ),
    ] {
        let request = ScanRequest {
            filters,
            metadata_aggr_hint: Some(hint.clone()),
            ..Default::default()
        };
        assert_eq!(
            split_rows(&engine, region_id, request.clone()).await,
            Some((exact, remaining))
        );

        let sql = "SELECT count(*), min(ts), max(ts) FROM t";
        let (ctx, plan) = plan_aggregate(&engine, region_id, request.clone(), sql).await;
        // Execution must never open the files whose state is in the plan.
        reads.lock().unwrap().clear();
        let (plan, values) = collect_aggregate(ctx, plan).await;
        assert!(
            plan.contains(&format!("PartialStatAggrExec: exact_rows={exact}")),
            "{plan}"
        );
        assert!(plan.contains("UnorderedScan:"), "{plan}");
        let paths = reads.lock().unwrap().clone();
        if let Some(file) = expected_file {
            assert!(!paths.is_empty());
            let expected_file = format!("{}.parquet", file.file_id());
            assert!(
                paths.iter().all(|path| path.ends_with(&expected_file)),
                "{paths:?}"
            );
        } else {
            assert!(paths.is_empty(), "{paths:?}");
        }

        let plain = ScanRequest {
            metadata_aggr_hint: None,
            ..request
        };
        let (_, oracle) = sql_multi_aggregate(&engine, region_id, plain, sql).await;
        assert_eq!(values, oracle);
        assert_eq!(
            values,
            [
                ScalarValue::Int64(Some(count)),
                ScalarValue::TimestampMillisecond(Some(min), None),
                ScalarValue::TimestampMillisecond(Some(max), None),
            ]
        );
    }

    // After excluding both files the fixed bulk rows must not be exposed
    // as an exact count for the whole aggregate, even on a second optimizer pass.
    let request = ScanRequest {
        metadata_aggr_hint: Some(
            MetadataAggrHint::default().with_column(ts_id, ColumnStatFlags::min()),
        ),
        ..Default::default()
    };
    let mut scanner = engine
        .handle_query(region_id, request.clone())
        .await
        .unwrap();
    assert!(scanner.properties().total_rows_is_exact());
    let counters = scanner.properties().query_stat_counters().unwrap();
    scanner.set_logical_region(true);
    scanner.set_query_load_region_id(RegionId::new(2, 7));
    let mut split = scanner.take_statistics_split().unwrap();
    assert!(split.residual.take_statistics_split().is_none());
    let props = split.residual.properties();
    assert_eq!(props.total_rows(), 3);
    assert!(!props.total_rows_is_exact());
    assert!(props.metadata_aggr_stats().is_none());
    assert!(props.is_logical_region());
    assert_eq!(props.query_load_region_id(), Some(RegionId::new(2, 7)));
    let residual_counters = props.query_stat_counters().unwrap();
    assert!(Arc::ptr_eq(
        &counters.query_scanned_bytes,
        &residual_counters.query_scanned_bytes
    ));
    let residual = RegionScanExec::new(split.residual, request.clone(), None).unwrap();
    let stats = StatisticsContext::new()
        .compute(&residual, &StatisticsArgs::new())
        .unwrap();
    assert_eq!(stats.num_rows, Precision::Absent);
    let (plan, min) = sql_aggregate(&engine, region_id, request, "SELECT min(ts) FROM t").await;
    assert!(plan.contains("PartialStatAggrExec: exact_rows=5"), "{plan}");
    assert_eq!(min, ScalarValue::TimestampMillisecond(Some(1_000), None));
    engine.stop().await.unwrap();
}

#[rstest::rstest]
#[case::bulk("flat", "bulk", 3)]
#[case::time_series("primary_key", "time_series", 4)]
#[tokio::test]
async fn test_metadata_aggr_unordered_memtable_visibility(
    #[case] format: &str,
    #[case] memtable: &str,
    #[case] expected_residual: usize,
) {
    let mut env = TestEnv::new().await;
    let engine = env.create_engine(MitoConfig::default()).await;
    let region_id = RegionId::new(1, 1);
    let create = CreateRequestBuilder::new()
        .insert_option("append_mode", "true")
        .insert_option("sst_format", format)
        .insert_option("memtable.type", memtable)
        .build();
    let schema = test_util::rows_schema(&create);
    engine
        .handle_request(region_id, RegionRequest::Create(create))
        .await
        .unwrap();
    let rows = |points: &[(&str, usize)]| api::v1::Rows {
        schema: schema.clone(),
        rows: points
            .iter()
            .flat_map(|&(key, time)| test_util::build_rows_for_key(key, time, time + 1, 0))
            .collect(),
    };
    // The first file is covered. The second still needs the tag filter.
    put_and_flush_rows(&engine, region_id, rows(&[("a", 10), ("a", 20)])).await;
    put_and_flush_rows(&engine, region_id, rows(&[("a", 20), ("b", 30)])).await;
    test_util::put_rows(&engine, region_id, rows(&[("a", 0), ("a", 30)])).await;
    let request = ScanRequest {
        projection: Some(vec![]),
        filters: vec![col("tag_0").eq(lit("a"))],
        ..Default::default()
    };
    let ordinary = engine
        .handle_query(region_id, request.clone())
        .await
        .unwrap();
    let mut hinted = engine
        .handle_query(
            region_id,
            ScanRequest {
                metadata_aggr_hint: Some(MetadataAggrHint::row_count()),
                ..request.clone()
            },
        )
        .await
        .unwrap();
    assert_eq!(hinted.name(), "UnorderedScan");
    assert!(hinted.statistics_split_stats().is_some());
    // The live time-series range sees this write. Bulk reads captured parts.
    test_util::put_rows(&engine, region_id, rows(&[("a", 10)])).await;
    test_util::flush_region(&engine, region_id, None).await;
    let split = hinted.take_statistics_split().unwrap();
    assert_eq!(split.exact_rows(), Some(2));
    assert_eq!(split.residual.schema(), ordinary.schema());
    assert!(split.residual.schema().column_schemas().is_empty());
    let residual = scanned_rows(split.residual, request.clone()).await;
    assert_eq!(residual, expected_residual);
    assert_eq!(scanned_rows(ordinary, request).await, 2 + residual);
    engine.stop().await.unwrap();
}

#[tokio::test]
async fn test_metadata_aggr_append_mode_unfiltered_min_max_ts() {
    let mut env = TestEnv::new().await;
    let engine = env
        .create_engine(MitoConfig {
            experimental_metadata_aggr: true,
            ..Default::default()
        })
        .await;
    let region_id = RegionId::new(1, 2);
    let create = CreateRequestBuilder::new()
        .insert_option("append_mode", "true")
        .build();
    let schema = test_util::rows_schema(&create);
    engine
        .handle_request(region_id, RegionRequest::Create(create))
        .await
        .unwrap();
    put_and_flush(&engine, region_id, &schema, 5..9).await;
    put_and_flush(&engine, region_id, &schema, 20..23).await;

    let ts_id = engine
        .get_metadata(region_id)
        .await
        .unwrap()
        .time_index_column()
        .column_id;
    let hinted = ScanRequest {
        metadata_aggr_hint: Some(
            MetadataAggrHint::row_count()
                .with_column(ts_id, ColumnStatFlags::min().union(ColumnStatFlags::max())),
        ),
        ..Default::default()
    };
    let (plan, vals) = sql_multi_aggregate(
        &engine,
        region_id,
        hinted,
        "SELECT count(*), min(ts), max(ts) FROM t",
    )
    .await;
    assert!(plan.contains("PlaceholderRowExec"), "{plan}");
    let (_, oracle) = sql_multi_aggregate(
        &engine,
        region_id,
        ScanRequest::default(),
        "SELECT count(*), min(ts), max(ts) FROM t",
    )
    .await;
    assert_eq!(vals, oracle);
    assert_eq!(
        vals,
        vec![
            ScalarValue::Int64(Some(7)),
            ScalarValue::TimestampMillisecond(Some(5_000), None),
            ScalarValue::TimestampMillisecond(Some(22_000), None),
        ]
    );
    engine.stop().await.unwrap();
}

/// Term counts come from the native postings of fully covered SSTs; the
/// memtable and other files are scanned with the full filter.
#[tokio::test]
async fn test_metadata_aggr_counts_term_postings() {
    use api::v1::value::ValueData;
    use datatypes::prelude::ConcreteDataType;
    use datatypes::schema::{ColumnSchema, FulltextBackend, FulltextOptions};

    use crate::test_util::{build_rows, flush_region, put_rows, rows_schema};

    let mut env = TestEnv::new().await;
    let listener = Arc::new(IndexBuildListener::default());
    let config = MitoConfig {
        experimental_metadata_aggr: true,
        ..async_build_mode_config(true)
    };
    let engine = env
        .create_engine_with(config, None, Some(listener.clone()), None)
        .await;
    let region_id = RegionId::new(1, 1);
    env.get_schema_metadata_manager()
        .register_region_table_info(
            region_id.table_id(),
            "term_count",
            "greptime",
            "public",
            None,
            env.get_kv_backend(),
        )
        .await;
    let mut request = CreateRequestBuilder::new()
        .insert_option("append_mode", "true")
        .build();
    request.column_metadatas[1].column_schema =
        ColumnSchema::new("field_0", ConcreteDataType::string_datatype(), true);
    request.column_metadatas[1]
        .column_schema
        .set_fulltext_options(&FulltextOptions {
            enable: true,
            backend: FulltextBackend::Tantivy,
            ..Default::default()
        })
        .unwrap();
    request.column_metadatas[0]
        .column_schema
        .set_inverted_index(true);
    let schema = rows_schema(&request);
    engine
        .handle_request(region_id, RegionRequest::Create(request))
        .await
        .unwrap();

    let texts = [
        "ERROR disk full",
        "error: terror",
        "warn disk",
        "error_code=7",
        // Second SST.
        "Error retry disk",
        "terror",
        "ok",
        "error error",
        // Memtable.
        "error disk",
        "fine",
    ];
    let put = async |start: usize, end: usize| {
        let mut rows = build_rows(start, end);
        for (row, text) in rows.iter_mut().zip(&texts[start..end]) {
            row.values[1] = api::v1::Value {
                value_data: Some(ValueData::StringValue(text.to_string())),
            };
        }
        put_rows(
            &engine,
            region_id,
            api::v1::Rows {
                schema: schema.clone(),
                rows,
            },
        )
        .await;
    };
    put(0, 4).await;
    flush_region(&engine, region_id, None).await;
    put(4, 8).await;
    flush_region(&engine, region_id, None).await;
    listener.wait_finish(2).await;
    put(8, 10).await;

    let udf = matches_term_udf();
    let term = |term: &str| udf.call(vec![lower().call(vec![col("field_0")]), lit(term)]);
    let ts = |millis: i64| lit(ScalarValue::TimestampMillisecond(Some(millis), None));
    // The test workers build index caches without pages, so the native blob
    // is read through a cache configured like a datanode's.
    let cache = Arc::new(
        CacheManager::builder()
            .index_metadata_size(1 << 20)
            .index_content_size(1 << 20)
            .index_content_page_size(64)
            .puffin_metadata_size(1 << 20)
            .build(),
    );
    let region = engine.get_region(region_id).unwrap();
    let count = async |filters: Vec<Expr>, sql: &str| {
        let request = ScanRequest {
            filters,
            metadata_aggr_hint: Some(MetadataAggrHint::row_count()),
            ..Default::default()
        };
        let scanner = ScanRegion::new(
            region.version(),
            region.access_layer.clone(),
            request.clone(),
            CacheStrategy::EnableAll(cache.clone()),
        )
        .with_experimental_metadata_aggr(true)
        .region_scanner()
        .await
        .unwrap();
        let (plan, count) = sql_aggregate_on(scanner, request, sql).await;
        let ScalarValue::Int64(Some(count)) = count else {
            unreachable!()
        };
        (plan, count)
    };
    let error = "matches_term(lower(field_0), 'error')";

    // Postings give 3 rows of the first SST and 2 of the second; the memtable
    // adds one.
    let (plan, rows) = count(
        vec![term("error")],
        &format!("SELECT count(*) FROM t WHERE {error}"),
    )
    .await;
    assert!(plan.contains("PartialStatAggrExec: exact_rows=5"), "{plan}");
    assert_eq!(rows, 6);

    let (plan, rows) = count(
        vec![term("error"), Expr::Not(Box::new(term("disk")))],
        &format!(
            "SELECT count(*) FROM t WHERE {error} AND NOT matches_term(lower(field_0), 'disk')"
        ),
    )
    .await;
    assert!(plan.contains("PartialStatAggrExec: exact_rows=3"), "{plan}");
    assert_eq!(rows, 3);

    let (plan, rows) = count(
        vec![term("error"), term("disk")],
        &format!("SELECT count(*) FROM t WHERE {error} AND matches_term(lower(field_0), 'disk')"),
    )
    .await;
    assert!(plan.contains("PartialStatAggrExec: exact_rows=2"), "{plan}");
    assert_eq!(rows, 3);

    let (plan, rows) = count(
        vec![term("missing")],
        "SELECT count(*) FROM t WHERE matches_term(lower(field_0), 'missing')",
    )
    .await;
    assert!(plan.contains("PartialStatAggrExec: exact_rows=0"), "{plan}");
    assert_eq!(rows, 0);

    // The time filter covers part of the second SST only, so every source is
    // scanned.
    let (plan, rows) = count(
        vec![term("error"), col("ts").gt_eq(ts(5000))],
        &format!("SELECT count(*) FROM t WHERE {error}"),
    )
    .await;
    assert!(!plan.contains("PartialStatAggrExec"), "{plan}");
    assert_eq!(rows, 2);

    // A filter condition the scan request doesn't hold, a counted column, and
    // a negation alone all keep the plain plan over every row.
    for (filters, sql, expected) in [
        (
            vec![term("error")],
            format!("SELECT count(*) FROM t WHERE {error} AND field_0 <> 'error error'"),
            5,
        ),
        (
            vec![term("error")],
            format!("SELECT count(field_0) FROM t WHERE {error}"),
            6,
        ),
        (
            vec![Expr::Not(Box::new(term("error")))],
            format!("SELECT count(*) FROM t WHERE NOT {error}"),
            4,
        ),
    ] {
        let (plan, rows) = count(filters, &sql).await;
        assert!(!plan.contains("PartialStatAggrExec"), "{sql}: {plan}");
        assert_eq!(rows, expected, "{sql}");
    }

    // With every source counted, the count is still only a split: the scan
    // itself yields rows the filter drops, so it must not report the count as
    // its row count.
    flush_region(&engine, region_id, None).await;
    listener.wait_finish(3).await;
    let region = engine.get_region(region_id).unwrap();
    let request = ScanRequest {
        filters: vec![term("error")],
        metadata_aggr_hint: Some(MetadataAggrHint::row_count()),
        ..Default::default()
    };
    let scanner = ScanRegion::new(
        region.version(),
        region.access_layer.clone(),
        request.clone(),
        CacheStrategy::EnableAll(cache.clone()),
    )
    .with_experimental_metadata_aggr(true)
    .region_scanner()
    .await
    .unwrap();
    let exec = RegionScanExec::new(scanner, request, None).unwrap();
    let stats = StatisticsContext::new()
        .compute(&exec, &StatisticsArgs::new())
        .unwrap();
    assert!(!stats.num_rows.is_exact().unwrap_or(false), "{stats:?}");
    let (plan, rows) = count(
        vec![term("error")],
        &format!("SELECT count(*) FROM t WHERE {error}"),
    )
    .await;
    assert!(plan.contains("PartialStatAggrExec: exact_rows=6"), "{plan}");
    assert_eq!(rows, 6);

    // Selecting the rows for other columns reads the proven files without
    // the text column.
    let metadata = region.version().metadata.clone();
    let text_id = metadata.column_by_name("field_0").unwrap().column_id;
    let select_request = ScanRequest {
        filters: vec![term("error")],
        projection: Some(vec![
            metadata.column_index_by_name("tag_0").unwrap(),
            metadata.column_index_by_name("ts").unwrap(),
        ]),
        select_term_rows: true,
        ..Default::default()
    };
    let scan_input = || async {
        ScanRegion::new(
            region.version(),
            region.access_layer.clone(),
            select_request.clone(),
            CacheStrategy::EnableAll(cache.clone()),
        )
        .with_experimental_metadata_aggr(true)
        .scan_input()
        .await
        .unwrap()
    };
    let input = scan_input().await;
    let Some(ScanSplitPlan::TermRows(selection)) = input.split else {
        unreachable!()
    };
    assert_eq!(selection.proven.files.len(), 3);
    assert!(
        !selection.proven.read_cols.column_ids().contains(&text_id),
        "{:?}",
        selection.proven.read_cols.column_ids()
    );
    let Some(FileRows::Proven(decision)) = &selection.proven.file_rows else {
        unreachable!()
    };
    let mut proven_rows = 0;
    for file in decision.files() {
        proven_rows += decision.rows(file).await.unwrap().len();
    }
    assert_eq!(proven_rows, 6);
    // The proven part has no predicate left, and its rows skip pages only
    // with the offset index.
    let range = selection
        .proven
        .prune_file(
            &decision.files()[0],
            PreFilterMode::All,
            &mut ReaderMetrics::default(),
        )
        .await
        .unwrap();
    let context = range.context().unwrap();
    assert!(
        context
            .reader_builder()
            .parquet_metadata()
            .offset_index()
            .is_some()
    );
    // The rows a part reads depend on postings reads, not on the file
    // metadata a fingerprint covers.
    let whole = (
        Timestamp::new_millisecond(i64::MIN),
        Timestamp::new_millisecond(i64::MAX),
    );
    assert_eq!(
        StreamContext::seq_scan_ctx(selection.proven).time_range_fingerprints(&[whole]),
        vec![TimeRangeRows::Unknown]
    );

    // The tag index still prunes the proven rows by the other filters: "1a"
    // sorts inside the keys of the first file but matches none of its rows.
    let input = ScanRegion::new(
        region.version(),
        region.access_layer.clone(),
        ScanRequest {
            filters: vec![term("error"), col("tag_0").eq(lit("1a"))],
            ..select_request.clone()
        },
        CacheStrategy::EnableAll(cache.clone()),
    )
    .with_experimental_metadata_aggr(true)
    .scan_input()
    .await
    .unwrap();
    let Some(ScanSplitPlan::TermRows(selection)) = input.split else {
        unreachable!()
    };
    let file = selection
        .proven
        .files
        .iter()
        .min_by_key(|file| file.time_range().0)
        .unwrap()
        .clone();
    let mut metrics = ReaderMetrics::default();
    selection
        .proven
        .prune_file(&file, PreFilterMode::All, &mut metrics)
        .await
        .unwrap();
    assert!(metrics.filter_metrics.rows_inverted_filtered > 0);

    // An older sst-replace can leave manifest bounds the footer contradicts
    // next to correct rebuilt postings. The Top-K reads such a file in full
    // rather than trust its bounds.
    let topk_request = ScanRequest {
        select_term_rows: false,
        time_topk: Some(TimeTopK {
            fetch: 1,
            descending: true,
        }),
        ..select_request.clone()
    };
    let mut input = scan_input().await;
    // The first flush holds more than `fetch` proven rows.
    let file = input
        .files
        .iter()
        .min_by_key(|file| file.time_range().0)
        .unwrap()
        .clone();
    let topk_select = async |input: &ScanInput, file: &FileHandle| {
        let topk = TimeTopKRows::new(input, &topk_request).unwrap();
        FileRows::TimeTopK(Arc::new(topk))
            .select(file, &mut Default::default())
            .await
    };
    input.files = vec![file.clone()];
    assert!(matches!(
        topk_select(&input, &file).await,
        FileSelection::Read { rows: Some(_), .. }
    ));
    // A file whose postings prove no row matches is not read at all.
    let absent = ScanRequest {
        filters: vec![term("absent")],
        ..topk_request.clone()
    };
    let topk = TimeTopKRows::new(&input, &absent).unwrap();
    assert!(matches!(
        FileRows::TimeTopK(Arc::new(topk))
            .select(&file, &mut Default::default())
            .await,
        FileSelection::Skip
    ));
    // Pruning ignores NOT, so a Top-K reads just the proven rows of a negated
    // word, even fewer than it keeps.
    let negated = ScanRequest {
        filters: vec![term("error"), Expr::Not(Box::new(term("disk")))],
        time_topk: Some(TimeTopK {
            fetch: 10,
            descending: true,
        }),
        ..topk_request.clone()
    };
    let topk = TimeTopKRows::new(&input, &negated).unwrap();
    assert!(matches!(
        FileRows::TimeTopK(Arc::new(topk))
            .select(&file, &mut Default::default())
            .await,
        FileSelection::Read {
            rows: Some(ProvenRows::Exact(_)),
            ..
        }
    ));
    let stale_keys = FileHandle::new_with_primary_key_range(
        file.meta_ref().clone(),
        file.file_purger(),
        Some((Bytes::from_static(b"stale"), Bytes::from_static(b"stale"))),
    );
    let mut stale_meta = file.meta_ref().clone();
    let (start, end) = stale_meta.time_range;
    stale_meta.time_range = (start, Timestamp::new(end.value() + 1, end.unit()));
    let stale_time = FileHandle::new(stale_meta, file.file_purger());
    for stale in [stale_keys, stale_time] {
        input.files = vec![stale.clone()];
        assert!(matches!(
            topk_select(&input, &stale).await,
            FileSelection::Read { rows: None, .. }
        ));
    }

    // The decision's footer read warms the metadata cache, so the proven part
    // still downloads a file whose footer missed it.
    let write_cache = env
        .create_write_cache_from_path(
            &env.data_home().join("refill").display().to_string(),
            ReadableSize::mb(32),
        )
        .await;
    let cold = Arc::new(
        CacheManager::builder()
            .sst_meta_cache_size(1 << 20)
            .index_metadata_size(1 << 20)
            .index_content_size(1 << 20)
            .index_content_page_size(64)
            .puffin_metadata_size(1 << 20)
            .write_cache(Some(write_cache.clone()))
            .build(),
    );
    let input = ScanRegion::new(
        region.version(),
        region.access_layer.clone(),
        select_request.clone(),
        CacheStrategy::EnableAll(cold),
    )
    .with_experimental_metadata_aggr(true)
    .scan_input()
    .await
    .unwrap();
    let Some(ScanSplitPlan::TermRows(selection)) = input.split else {
        unreachable!()
    };
    selection
        .proven
        .prune_file(&file, PreFilterMode::All, &mut ReaderMetrics::default())
        .await
        .unwrap();
    let key = IndexKey::new(region_id, file.file_id().file_id(), FileType::Parquet);
    tokio::time::timeout(Duration::from_secs(5), async {
        while !write_cache.file_cache().contains_key(&key) {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();

    // A footer read for metadata only, such as the evidence of a count, warms
    // the metadata cache too; the next read of the file downloads it.
    let write_cache = env
        .create_write_cache_from_path(
            &env.data_home().join("refill_footer").display().to_string(),
            ReadableSize::mb(32),
        )
        .await;
    let cold = CacheStrategy::EnableAll(Arc::new(
        CacheManager::builder()
            .sst_meta_cache_size(1 << 20)
            .write_cache(Some(write_cache.clone()))
            .build(),
    ));
    let fresh = FileHandle::new(file.meta_ref().clone(), file.file_purger());
    region
        .access_layer
        .read_sst(fresh.clone())
        .cache(cold.clone())
        .read_statistics()
        .await
        .unwrap();
    assert!(!write_cache.file_cache().contains_key(&key));
    region
        .access_layer
        .read_sst(fresh)
        .cache(cold)
        .build()
        .await
        .unwrap()
        .unwrap();
    tokio::time::timeout(Duration::from_secs(5), async {
        while !write_cache.file_cache().contains_key(&key) {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();

    // A count over a time range that covers the third file and cuts the
    // second counts the third from metadata and selects the rows of the
    // second; neither part reads the third.
    let request = ScanRequest {
        filters: vec![term("error"), col("ts").gt_eq(ts(5000))],
        projection: Some(vec![metadata.column_index_by_name("field_0").unwrap()]),
        metadata_aggr_hint: Some(MetadataAggrHint::row_count()),
        select_term_rows: true,
        ..Default::default()
    };
    let scan_region = || {
        crate::read::scan_region::ScanRegion::new(
            region.version(),
            region.access_layer.clone(),
            request.clone(),
            crate::cache::CacheStrategy::EnableAll(cache.clone()),
        )
        .with_experimental_metadata_aggr(true)
    };
    let input = scan_region().scan_input().await.unwrap();
    let Some(ScanSplitPlan::Statistics(split)) = input.split else {
        unreachable!()
    };
    assert_eq!(split.stats.exact_rows, Some(1));
    let [remaining] = split.remaining_file_indices[..] else {
        unreachable!("{:?}", split.remaining_file_indices)
    };
    let selection = split.term_selection.unwrap();
    let file_id = |file: &crate::sst::file::FileHandle| file.file_id();
    assert_eq!(
        selection
            .proven
            .files
            .iter()
            .map(file_id)
            .collect::<Vec<_>>(),
        vec![input.files[remaining].file_id()]
    );
    assert_eq!(
        selection
            .residual
            .files
            .iter()
            .map(file_id)
            .collect::<Vec<_>>(),
        vec![input.files[remaining].file_id()]
    );

    // The unordered scan hands the selection to its residual scan.
    let mut scanner = scan_region().region_scanner().await.unwrap();
    assert_eq!(scanner.name(), "UnorderedScan");
    let mut residual = scanner.take_statistics_split().unwrap().residual;
    assert!(residual.take_split(ScanSplitKind::TermRows).is_some());
}

/// A phrase is counted and selected from the file written with positions;
/// the file written before they were enabled is left to the residual scan.
#[tokio::test]
async fn test_metadata_aggr_phrase_in_mixed_files() {
    use api::v1::value::ValueData;
    use datatypes::prelude::ConcreteDataType;
    use datatypes::schema::{ColumnSchema, FulltextBackend, FulltextOptions};
    use store_api::region_request::{AlterKind, RegionAlterRequest, SetIndexOption};

    use crate::test_util::{build_rows, flush_region, put_rows, rows_schema};

    let mut env = TestEnv::new().await;
    let engine = env
        .create_engine(MitoConfig {
            experimental_metadata_aggr: true,
            ..Default::default()
        })
        .await;
    let region_id = RegionId::new(1, 1);
    env.get_schema_metadata_manager()
        .register_region_table_info(
            region_id.table_id(),
            "phrase_count",
            "greptime",
            "public",
            None,
            env.get_kv_backend(),
        )
        .await;
    let mut request = CreateRequestBuilder::new()
        .insert_option("append_mode", "true")
        .build();
    request.column_metadatas[1].column_schema =
        ColumnSchema::new("field_0", ConcreteDataType::string_datatype(), true);
    let options = FulltextOptions {
        enable: true,
        backend: FulltextBackend::Tantivy,
        ..Default::default()
    };
    request.column_metadatas[1]
        .column_schema
        .set_fulltext_options(&options)
        .unwrap();
    let schema = rows_schema(&request);
    engine
        .handle_request(region_id, RegionRequest::Create(request))
        .await
        .unwrap();

    let texts = [
        // Without positions.
        "could not connect",
        "could  not",
        "not could",
        // With positions.
        "Could Not open",
        "could-not",
        "x could not y",
        // Memtable.
        "could not",
        "fine",
    ];
    let put = async |start: usize, end: usize| {
        let mut rows = build_rows(start, end);
        for (row, text) in rows.iter_mut().zip(&texts[start..end]) {
            row.values[1] = api::v1::Value {
                value_data: Some(ValueData::StringValue(text.to_string())),
            };
        }
        put_rows(
            &engine,
            region_id,
            api::v1::Rows {
                schema: schema.clone(),
                rows,
            },
        )
        .await;
    };
    put(0, 3).await;
    flush_region(&engine, region_id, None).await;
    // Only the async build mode rebuilds existing files on ALTER, so with the
    // default the file above keeps its index without positions.
    engine
        .handle_request(
            region_id,
            RegionRequest::Alter(RegionAlterRequest {
                kind: AlterKind::SetIndexes {
                    options: vec![SetIndexOption::Fulltext {
                        column_name: "field_0".to_string(),
                        options: options.with_positions(true).unwrap(),
                    }],
                },
            }),
        )
        .await
        .unwrap();
    let phrase = matches_term_udf().call(vec![
        datafusion::functions::string::lower().call(vec![col("field_0")]),
        lit("could not"),
    ]);
    let cache = Arc::new(
        crate::cache::CacheManager::builder()
            .index_metadata_size(1 << 20)
            .index_content_size(1 << 20)
            .index_content_page_size(64)
            .puffin_metadata_size(1 << 20)
            .index_result_cache_size(1 << 20)
            .build(),
    );
    let region = engine.get_region(region_id).unwrap();
    let scan_region = |request: ScanRequest| {
        crate::read::scan_region::ScanRegion::new(
            region.version(),
            region.access_layer.clone(),
            request,
            crate::cache::CacheStrategy::EnableAll(cache.clone()),
        )
        .with_experimental_metadata_aggr(true)
    };

    let request = ScanRequest {
        filters: vec![phrase.clone()],
        metadata_aggr_hint: Some(MetadataAggrHint::row_count()),
        ..Default::default()
    };
    let count_sql = "SELECT count(*) FROM t WHERE matches_term(lower(field_0), 'could not')";

    // No file decides the phrase yet, so nothing is split off and the whole
    // scan is read without a merge.
    let scanner = scan_region(request.clone()).region_scanner().await.unwrap();
    assert_eq!(scanner.name(), "UnorderedScan");
    let (_, count) = sql_aggregate_on(scanner, request.clone(), count_sql).await;
    assert_eq!(count, ScalarValue::Int64(Some(1)));

    put(3, 6).await;
    flush_region(&engine, region_id, None).await;
    put(6, 8).await;

    let scanner = scan_region(request.clone()).region_scanner().await.unwrap();
    let (plan, count) = sql_aggregate_on(scanner, request, count_sql).await;
    assert!(plan.contains("PartialStatAggrExec: exact_rows=2"), "{plan}");
    // The append-only residual is read without a merge.
    assert!(plan.contains("UnorderedScan"), "{plan}");
    assert_eq!(count, ScalarValue::Int64(Some(4)));

    let metadata = region.version().metadata.clone();
    let input = scan_region(ScanRequest {
        filters: vec![phrase.clone()],
        projection: Some(vec![metadata.column_index_by_name("ts").unwrap()]),
        select_term_rows: true,
        ..Default::default()
    })
    .scan_input()
    .await
    .unwrap();
    let Some(ScanSplitPlan::TermRows(selection)) = input.split else {
        unreachable!()
    };
    let Some(FileRows::Proven(decision)) = &selection.proven.file_rows else {
        unreachable!()
    };
    // The file without positions is left to the residual part unread.
    let [file] = decision.files() else {
        unreachable!("{:?}", decision.files())
    };
    assert_eq!(decision.rows(file).await.map(|rows| rows.len()), Some(2));
    // A Top-K reads just the proven rows of a phrase, even fewer than it keeps:
    // pruning would keep the rows with the words apart.
    let topk_request = ScanRequest {
        filters: vec![phrase.clone()],
        time_topk: Some(TimeTopK {
            fetch: 10,
            descending: true,
        }),
        ..Default::default()
    };
    let input = scan_region(topk_request.clone())
        .scan_input()
        .await
        .unwrap();
    let topk = TimeTopKRows::new(&input, &topk_request).unwrap();
    assert!(matches!(
        FileRows::TimeTopK(Arc::new(topk))
            .select(file, &mut Default::default())
            .await,
        FileSelection::Read {
            rows: Some(ProvenRows::Exact(_)),
            ..
        }
    ));

    // A rebuild adds positions to the first file, which then counts too.
    engine
        .handle_request(
            region_id,
            RegionRequest::BuildIndex(store_api::region_request::RegionBuildIndexRequest::default()),
        )
        .await
        .unwrap();
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(10);
    while region
        .all_manifest_files()
        .await
        .0
        .iter()
        .all(|file| file.index_version == 0)
    {
        assert!(tokio::time::Instant::now() < deadline, "index not rebuilt");
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    let request = ScanRequest {
        filters: vec![phrase],
        metadata_aggr_hint: Some(MetadataAggrHint::row_count()),
        ..Default::default()
    };
    let scanner = scan_region(request.clone()).region_scanner().await.unwrap();
    let (plan, count) = sql_aggregate_on(scanner, request, count_sql).await;
    assert!(plan.contains("PartialStatAggrExec: exact_rows=3"), "{plan}");
    assert_eq!(count, ScalarValue::Int64(Some(4)));
}

/// A file whose postings fail to read once stays residual for the whole scan,
/// so the parts never both read it or both skip it; the union still returns
/// every matching row, and a proven file's text column is never fetched.
#[tokio::test]
async fn test_term_selection_keeps_failed_file_residual() {
    use api::v1::value::ValueData;
    use datatypes::prelude::ConcreteDataType;
    use datatypes::schema::{ColumnSchema, FulltextBackend, FulltextOptions};
    use object_store::layers::mock;

    use crate::test_util::{build_rows, flush_region, put_rows, rows_schema};

    struct FailingReader;
    impl mock::Read for FailingReader {
        async fn read(
            &self,
            _: mock::BytesRange,
        ) -> object_store::Result<(mock::RpRead, object_store::Buffer)> {
            Err(mock::Error::new(mock::ErrorKind::Unexpected, "injected"))
        }

        async fn open(
            &self,
            _: mock::BytesRange,
        ) -> object_store::Result<(mock::RpRead, Box<dyn mock::ReadStreamDyn>)> {
            Err(mock::Error::new(mock::ErrorKind::Unexpected, "injected"))
        }
    }

    struct RecordingReader {
        inner: mock::Reader,
        path: String,
        reads: Arc<Mutex<Vec<(String, mock::BytesRange)>>>,
    }
    impl mock::Read for RecordingReader {
        async fn read(
            &self,
            range: mock::BytesRange,
        ) -> object_store::Result<(mock::RpRead, object_store::Buffer)> {
            self.reads.lock().unwrap().push((self.path.clone(), range));
            self.inner.read(range).await
        }

        async fn open(
            &self,
            range: mock::BytesRange,
        ) -> object_store::Result<(mock::RpRead, Box<dyn mock::ReadStreamDyn>)> {
            self.reads.lock().unwrap().push((self.path.clone(), range));
            self.inner.open(range).await
        }
    }

    // The next read of this file's index fails; later reads succeed.
    let fail_next: Arc<Mutex<Option<String>>> = Arc::new(Mutex::new(None));
    let armed = fail_next.clone();
    let reads = Arc::new(Mutex::new(Vec::new()));
    let recorded = reads.clone();
    let layer = MockLayerBuilder::default()
        .reader_factory(Arc::new(move |path, _, inner| {
            if path.ends_with(".parquet") {
                return Box::new(RecordingReader {
                    inner,
                    path: path.to_string(),
                    reads: recorded.clone(),
                });
            }
            let mut armed = armed.lock().unwrap();
            if path.ends_with(".puffin")
                && armed
                    .as_ref()
                    .is_some_and(|file_id| path.contains(file_id.as_str()))
            {
                *armed = None;
                return Box::new(FailingReader);
            }
            inner
        }))
        .build()
        .unwrap();
    let mut env = TestEnv::new().await.with_mock_layer(layer);
    let listener = Arc::new(IndexBuildListener::default());
    let config = MitoConfig {
        experimental_metadata_aggr: true,
        ..async_build_mode_config(true)
    };
    let engine = env
        .create_engine_with(config, None, Some(listener.clone()), None)
        .await;
    let region_id = RegionId::new(1, 1);
    env.get_schema_metadata_manager()
        .register_region_table_info(
            region_id.table_id(),
            "term_select",
            "greptime",
            "public",
            None,
            env.get_kv_backend(),
        )
        .await;
    let mut request = CreateRequestBuilder::new()
        .insert_option("append_mode", "true")
        .build();
    request.column_metadatas[1].column_schema =
        ColumnSchema::new("field_0", ConcreteDataType::string_datatype(), true);
    request.column_metadatas[1]
        .column_schema
        .set_fulltext_options(&FulltextOptions {
            enable: true,
            backend: FulltextBackend::Tantivy,
            ..Default::default()
        })
        .unwrap();
    let schema = rows_schema(&request);
    engine
        .handle_request(region_id, RegionRequest::Create(request))
        .await
        .unwrap();
    let texts = [
        "error one",
        "fine",
        "error two",
        "Error three",
        "ok",
        "error",
    ];
    // Text chunks far above the parquet reader's 512 KiB merge gap, so a read
    // that skips the text column does not fetch its bytes as filler.
    let mut seed = 1u64;
    let mut filler = || {
        (0..400 * 1024)
            .map(|_| {
                seed = seed
                    .wrapping_mul(6364136223846793005)
                    .wrapping_add(1442695040888963407);
                char::from(b'a' + (seed >> 59) as u8)
            })
            .collect::<String>()
    };
    for (start, end) in [(0, 3), (3, 6)] {
        let mut rows = build_rows(start, end);
        for (row, text) in rows.iter_mut().zip(&texts[start..end]) {
            row.values[1] = api::v1::Value {
                value_data: Some(ValueData::StringValue(format!("{text} {}", filler()))),
            };
        }
        put_rows(
            &engine,
            region_id,
            api::v1::Rows {
                schema: schema.clone(),
                rows,
            },
        )
        .await;
        flush_region(&engine, region_id, None).await;
    }
    listener.wait_finish(2).await;

    let region = engine.get_region(region_id).unwrap();
    let mut files: Vec<_> = region
        .version()
        .ssts
        .levels()
        .iter()
        .flat_map(|level| level.files())
        .cloned()
        .collect();
    files.sort_by_key(|file| file.time_range().0);
    let failed = files[0].file_id().file_id().to_string();
    let term = matches_term_udf().call(vec![lower().call(vec![col("field_0")]), lit("error")]);
    let metadata = region.version().metadata.clone();
    let request = ScanRequest {
        filters: vec![term],
        projection: Some(vec![
            metadata.column_index_by_name("field_0").unwrap(),
            metadata.column_index_by_name("ts").unwrap(),
        ]),
        select_term_rows: true,
        ..Default::default()
    };
    let scan_region = |request: &ScanRequest| {
        // A cold cache so every decision reads the index files.
        let cache = Arc::new(
            CacheManager::builder()
                .index_metadata_size(1 << 20)
                .index_content_size(1 << 20)
                .index_content_page_size(64)
                .puffin_metadata_size(1 << 20)
                .build(),
        );
        ScanRegion::new(
            region.version(),
            region.access_layer.clone(),
            request.clone(),
            CacheStrategy::EnableAll(cache),
        )
        .with_experimental_metadata_aggr(true)
    };

    let input = scan_region(&request).scan_input().await.unwrap();
    let Some(ScanSplitPlan::TermRows(selection)) = input.split else {
        unreachable!()
    };
    let Some(FileRows::Proven(decision)) = &selection.proven.file_rows else {
        unreachable!()
    };
    *fail_next.lock().unwrap() = Some(failed.clone());
    assert!(decision.rows(&files[0]).await.is_none());
    assert!(fail_next.lock().unwrap().is_none());
    assert_eq!(decision.rows(&files[1]).await.unwrap().len(), 2);
    // The index reads now, but the decision stands.
    assert!(decision.rows(&files[0]).await.is_none());

    *fail_next.lock().unwrap() = Some(failed);
    reads.lock().unwrap().clear();
    let scanner = scan_region(&request).region_scanner().await.unwrap();
    let plan = Arc::new(RegionScanExec::new(scanner, request.clone(), None).unwrap());
    let ctx = count_context();
    ctx.register_table("t", Arc::new(CountTable { plan }))
        .unwrap();
    let plan = ctx
        .sql("SELECT ts FROM t WHERE matches_term(lower(field_0), 'error') ORDER BY ts")
        .await
        .unwrap()
        .create_physical_plan()
        .await
        .unwrap();
    let text = displayable(plan.as_ref()).indent(true).to_string();
    assert!(text.contains("UnionExec"), "{text}");
    // An append-mode scan keeps the unordered scanner for both parts.
    assert_eq!(text.matches("UnorderedScan:").count(), 2, "{text}");
    let batches = collect(plan, ctx.task_ctx()).await.unwrap();
    assert!(fail_next.lock().unwrap().is_none());
    let ts: Vec<_> = batches
        .iter()
        .flat_map(|batch| {
            (0..batch.num_rows())
                .map(|row| ScalarValue::try_from_array(batch.column(0), row).unwrap())
        })
        .collect();
    let expected: Vec<_> = [0, 2, 3, 5]
        .into_iter()
        .map(|i| ScalarValue::TimestampMillisecond(Some(i * 1000), None))
        .collect();
    assert_eq!(ts, expected);

    // Bytes of a file's `field_0` chunks fetched outside the footer prefetch,
    // which reads a fixed 64 KiB tail and may cover the text chunk's end.
    let store = region.access_layer.object_store().clone();
    let reads = reads.lock().unwrap().clone();
    let text_reads = async |file: &FileHandle| {
        let file_id = file.file_id().file_id().to_string();
        let file_reads: Vec<_> = reads
            .iter()
            .filter(|(path, _)| path.contains(file_id.as_str()))
            .collect();
        assert!(!file_reads.is_empty(), "no reads of {file_id}");
        let bytes = store.read(&file_reads[0].0).await.unwrap().to_bytes();
        let footer = ParquetMetaDataReader::new()
            .parse_and_finish(&bytes)
            .unwrap();
        let column = footer
            .file_metadata()
            .schema_descr()
            .columns()
            .iter()
            .position(|column| column.name() == "field_0")
            .unwrap();
        let text: Vec<_> = footer
            .row_groups()
            .iter()
            .map(|row_group| {
                let (start, len) = row_group.column(column).byte_range();
                assert!(len > 512 * 1024);
                start..start + len
            })
            .collect();
        let file_len = bytes.len() as u64;
        let text_bytes = |range: &mock::BytesRange| {
            let end = range.size().map_or(file_len, |size| range.offset() + size);
            text.iter()
                .map(|text| {
                    end.min(text.end)
                        .saturating_sub(range.offset().max(text.start))
                })
                .sum::<u64>()
        };
        let footer_start = file_len.saturating_sub(64 * 1024);
        let fetched = |range: &mock::BytesRange| {
            let footer = range.offset() == footer_start
                && range
                    .size()
                    .is_none_or(|size| footer_start + size == file_len);
            if footer { 0 } else { text_bytes(range) }
        };
        // Whole-file and open-ended reads still count.
        assert!(fetched(&mock::BytesRange::new(0, None)) > 0);
        assert!(fetched(&mock::BytesRange::new(text[0].start, None)) > 0);
        file_reads
            .iter()
            .map(|(_, range)| fetched(range))
            .sum::<u64>()
    };
    assert!(text_reads(&files[0]).await > 0);
    assert_eq!(text_reads(&files[1]).await, 0);

    // A file whose postings failed to count is left to the residual scan
    // without trying its postings again.
    *fail_next.lock().unwrap() = Some(files[1].file_id().file_id().to_string());
    let count_request = ScanRequest {
        metadata_aggr_hint: Some(MetadataAggrHint::row_count()),
        ..request.clone()
    };
    let input = scan_region(&count_request).scan_input().await.unwrap();
    assert!(fail_next.lock().unwrap().is_none());
    let Some(ScanSplitPlan::Statistics(split)) = input.split else {
        unreachable!()
    };
    assert_eq!(split.stats.exact_rows, Some(2));
    let [uncounted] = split.uncounted_file_indices[..] else {
        unreachable!("{:?}", split.uncounted_file_indices)
    };
    assert_eq!(input.files[uncounted].file_id(), files[1].file_id());
    assert_eq!(split.remaining_file_indices, [uncounted]);
    assert!(split.term_selection.is_none());

    // The same holds when no file is counted and the scan has no split.
    *fail_next.lock().unwrap() = Some(files[1].file_id().file_id().to_string());
    let count_request = ScanRequest {
        filters: vec![
            count_request.filters[0].clone(),
            col("ts").gt_eq(lit(ScalarValue::TimestampMillisecond(Some(3000), None))),
        ],
        ..count_request
    };
    let input = scan_region(&count_request).scan_input().await.unwrap();
    assert!(fail_next.lock().unwrap().is_none());
    assert!(input.split.is_none());
}

/// A covered SST without native postings is scanned with the full filter next to
/// one counted from its postings.
#[tokio::test]
async fn test_metadata_aggr_scans_sst_without_term_postings() {
    use api::v1::value::ValueData;
    use datatypes::prelude::ConcreteDataType;
    use datatypes::schema::{ColumnSchema, FulltextBackend, FulltextOptions};
    use store_api::region_request::RegionBuildIndexRequest;

    use crate::test_util::{build_rows, flush_region, put_rows, rows_schema};

    let mut env = TestEnv::new().await;
    let listener = Arc::new(IndexBuildListener::default());
    // Flushes build no index; only an explicit build does.
    let config = MitoConfig {
        experimental_metadata_aggr: true,
        ..async_build_mode_config(false)
    };
    let engine = env
        .create_engine_with(config, None, Some(listener.clone()), None)
        .await;
    let region_id = RegionId::new(1, 1);
    env.get_schema_metadata_manager()
        .register_region_table_info(
            region_id.table_id(),
            "term_count_mixed",
            "greptime",
            "public",
            None,
            env.get_kv_backend(),
        )
        .await;
    let mut request = CreateRequestBuilder::new()
        .insert_option("append_mode", "true")
        .build();
    request.column_metadatas[1].column_schema =
        ColumnSchema::new("field_0", ConcreteDataType::string_datatype(), true);
    request.column_metadatas[1]
        .column_schema
        .set_fulltext_options(&FulltextOptions {
            enable: true,
            backend: FulltextBackend::Tantivy,
            ..Default::default()
        })
        .unwrap();
    let schema = rows_schema(&request);
    engine
        .handle_request(region_id, RegionRequest::Create(request))
        .await
        .unwrap();

    let texts = [
        // Indexed SST: 3 matches.
        "ERROR disk full",
        "error: terror",
        "warn disk",
        "error_code=7",
        // SST without an index: 2 matches.
        "Error retry disk",
        "terror",
        "ok",
        "error error",
        // Memtable: 1 match.
        "error disk",
        "fine",
    ];
    let put = async |start: usize, end: usize| {
        let mut rows = build_rows(start, end);
        for (row, text) in rows.iter_mut().zip(&texts[start..end]) {
            row.values[1] = api::v1::Value {
                value_data: Some(ValueData::StringValue(text.to_string())),
            };
        }
        put_rows(
            &engine,
            region_id,
            api::v1::Rows {
                schema: schema.clone(),
                rows,
            },
        )
        .await;
    };
    let udf = matches_term_udf();
    let request = ScanRequest {
        filters: vec![udf.call(vec![lower().call(vec![col("field_0")]), lit("error")])],
        metadata_aggr_hint: Some(MetadataAggrHint::row_count()),
        ..Default::default()
    };
    let scan_region = |region: &crate::region::MitoRegionRef| {
        ScanRegion::new(
            region.version(),
            region.access_layer.clone(),
            request.clone(),
            CacheStrategy::Disabled,
        )
        .with_experimental_metadata_aggr(true)
    };

    put(0, 4).await;
    flush_region(&engine, region_id, None).await;
    // Without postings to split the count, the scan stays unordered.
    let region = engine.get_region(region_id).unwrap();
    assert!(matches!(
        scan_region(&region).scanner().await.unwrap(),
        crate::read::scan_region::Scanner::Unordered(_)
    ));
    engine
        .handle_request(
            region_id,
            RegionRequest::BuildIndex(RegionBuildIndexRequest::default()),
        )
        .await
        .unwrap();
    listener.wait_finish(1).await;
    put(4, 8).await;
    flush_region(&engine, region_id, None).await;
    put(8, 10).await;

    let region = engine.get_region(region_id).unwrap();
    let files = region.all_manifest_files().await.0;
    assert_eq!(files.len(), 2);
    assert_eq!(
        files.iter().filter(|file| file.index_file_size > 0).count(),
        1
    );

    let cache = Arc::new(
        CacheManager::builder()
            .index_metadata_size(1 << 20)
            .index_content_size(1 << 20)
            .index_content_page_size(64)
            .puffin_metadata_size(1 << 20)
            .build(),
    );
    let scanner = ScanRegion::new(
        region.version(),
        region.access_layer.clone(),
        request.clone(),
        CacheStrategy::EnableAll(cache),
    )
    .with_experimental_metadata_aggr(true)
    .region_scanner()
    .await
    .unwrap();
    // A split keeps the unordered scan, which has no limit on the files a
    // range reads at once.
    assert_eq!(scanner.name(), "UnorderedScan");
    let (plan, count) = sql_aggregate_on(
        scanner,
        request,
        "SELECT count(*) FROM t WHERE matches_term(lower(field_0), 'error')",
    )
    .await;
    assert!(plan.contains("PartialStatAggrExec: exact_rows=3"), "{plan}");
    assert_eq!(count, ScalarValue::Int64(Some(6)));
    engine.stop().await.unwrap();
}
