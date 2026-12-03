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
use std::time::{Duration, Instant};

use api::v1::helper::row;
use api::v1::value::ValueData;
use api::v1::{Row, Rows, SemanticType};
use async_trait::async_trait;
use common_base::readable_size::ReadableSize;
use datafusion::catalog::Session;
use datafusion::datasource::TableProvider;
use datafusion::logical_expr::{Expr, TableType};
use datafusion::physical_plan::expressions::Column;
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::physical_plan::{
    ExecutionPlan, StatisticsArgs, StatisticsContext, collect, displayable,
};
use datafusion::prelude::SessionContext;
use datafusion_common::ScalarValue;
use datafusion_common::stats::Precision;
use datafusion_expr::{col, lit};
use datatypes::arrow::datatypes::{
    DataType as ArrowDataType, SchemaRef, TimeUnit as ArrowTimeUnit,
};
use datatypes::value::Value;
use object_store::layers::mock::MockLayerBuilder;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use partition::expr::col as partition_col;
use store_api::region_engine::{
    ExpectedScanColumn, RegionEngine, RegionScanEstimateRequest, RemapManifestsRequest,
    ScanColumnBinding,
};
use store_api::region_request::{
    ApplyStagingManifestRequest, EnterStagingRequest, PathType, RegionRequest,
    StagingPartitionDirective,
};
use store_api::storage::{RegionId, ScanRequest};
use table::table::scan::RegionScanExec;

use crate::config::MitoConfig;
use crate::engine::MitoEngine;
use crate::sst::file::RegionFileId;
use crate::sst::location::sst_file_path;
use crate::test_util::{self, CreateRequestBuilder, TestEnv, flush_region, put_rows, rows_schema};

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

fn build_ms_rows(timestamps_ms: &[i64]) -> Vec<Row> {
    timestamps_ms
        .iter()
        .enumerate()
        .map(|(idx, ts_ms)| {
            row(vec![
                ValueData::StringValue(format!("k{idx}")),
                ValueData::F64Value(idx as f64),
                ValueData::TimestampMillisecondValue(*ts_ms),
            ])
        })
        .collect()
}

async fn wait_for_decoded_footer(engine: &MitoEngine, file_id: RegionFileId) {
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if engine
                .cache_manager()
                .get_parquet_meta_data_from_mem_cache(file_id)
                .await
                .is_some()
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("decoded footer cache should populate after flush");
}

fn whole_scan_stats(exec: &RegionScanExec) -> Arc<datafusion_common::Statistics> {
    StatisticsContext::new()
        .compute(exec, &StatisticsArgs::new())
        .unwrap()
}

async fn run_count_sql(scan_exec: Arc<dyn ExecutionPlan>) -> (String, i64) {
    let ctx = SessionContext::new();
    ctx.register_table("t", Arc::new(CountTable { plan: scan_exec }))
        .unwrap();
    let df = ctx.sql("SELECT count(*) FROM t").await.unwrap();
    let plan = df.create_physical_plan().await.unwrap();
    let plan_text = displayable(plan.as_ref()).indent(true).to_string();
    let batches = collect(plan, ctx.task_ctx()).await.unwrap();
    let ScalarValue::Int64(Some(count)) =
        ScalarValue::try_from_array(batches[0].column(0), 0).unwrap()
    else {
        panic!("unexpected count result scalar");
    };
    (plan_text, count)
}

#[tokio::test]
async fn test_scan_to_count_contract_and_empty_read_set_exact_zero() {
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
            experimental_metadata_aggr: false,
            schedule_compaction_after_edit: false,
            ..Default::default()
        })
        .await;

    let region_id = RegionId::new(10, 1);
    let create = CreateRequestBuilder::new()
        .insert_option("append_mode", "true")
        .build();
    let schema = rows_schema(&create);
    engine
        .handle_request(region_id, RegionRequest::Create(create))
        .await
        .unwrap();

    // Flush 3 rows at 0, 50, 99 ms into 1 SST (`D = 99 - 0 + 1 = 100` ticks).
    put_rows(
        &engine,
        region_id,
        Rows {
            schema,
            rows: build_ms_rows(&[0, 50, 99]),
        },
    )
    .await;
    flush_region(&engine, region_id, None).await;

    let files = engine.region_file_metas(region_id);
    assert_eq!(files.len(), 1);
    wait_for_decoded_footer(&engine, files[0].file_id()).await;

    let ts = |v| lit(ScalarValue::TimestampMillisecond(Some(v), None));

    // 1. `[50, 51) ms`: `round_half_up(3 * 1 / 100) = 0` -> `Inexact(0)`, never folded to 0!
    {
        let req = ScanRequest {
            filters: vec![col("ts").gt_eq(ts(50)).and(col("ts").lt(ts(51)))],
            ..Default::default()
        };
        let scanner = engine.handle_query(region_id, req.clone()).await.unwrap();
        let exec = Arc::new(RegionScanExec::new(scanner, req, None).unwrap());
        let stats = whole_scan_stats(&exec);
        assert_eq!(stats.num_rows, Precision::Inexact(0));
        assert_eq!(stats.total_byte_size, Precision::Absent);

        let (plan_text, actual_count) = run_count_sql(exec).await;
        assert!(
            !plan_text.contains("PlaceholderRowExec"),
            "Inexact(0) must never fold COUNT(*) to PlaceholderRowExec: {plan_text}"
        );
        assert_eq!(actual_count, 1);
    }

    // 2. `[1, 40) ms`: `round_half_up(3 * 39 / 100) = 1` -> `Inexact(1)`, actual SQL count is 0.
    {
        let req = ScanRequest {
            filters: vec![col("ts").gt_eq(ts(1)).and(col("ts").lt(ts(40)))],
            ..Default::default()
        };
        let scanner = engine.handle_query(region_id, req.clone()).await.unwrap();
        let exec = Arc::new(RegionScanExec::new(scanner, req, None).unwrap());
        let stats = whole_scan_stats(&exec);
        assert_eq!(stats.num_rows, Precision::Inexact(1));

        let (plan_text, actual_count) = run_count_sql(exec).await;
        assert!(
            !plan_text.contains("PlaceholderRowExec"),
            "Inexact(1) must retain RegionScanExec: {plan_text}"
        );
        assert_eq!(actual_count, 0);
    }

    // 3. `[100, 101) ms`: disjoint from SST `[0, 99]` and empty memtable -> `Exact(0)` even with
    // `experimental_metadata_aggr == false`, folding COUNT(*) with zero Parquet I/O.
    {
        reads.store(0, Ordering::Relaxed);
        let req = ScanRequest {
            filters: vec![col("ts").gt_eq(ts(100)).and(col("ts").lt(ts(101)))],
            ..Default::default()
        };
        let scanner = engine.handle_query(region_id, req.clone()).await.unwrap();
        let exec = Arc::new(RegionScanExec::new(scanner, req, None).unwrap());
        let stats = whole_scan_stats(&exec);
        assert_eq!(stats.num_rows, Precision::Exact(0));

        let (plan_text, actual_count) = run_count_sql(exec).await;
        assert!(
            plan_text.contains("PlaceholderRowExec"),
            "Exact(0) should fold COUNT(*) to PlaceholderRowExec: {plan_text}"
        );
        assert_eq!(actual_count, 0);
        assert_eq!(reads.load(Ordering::Relaxed), 0);
    }

    // 4. Contradictory time window `ts >= 30ms AND ts < 20ms`: `Exact(0)` -> folds COUNT(*).
    {
        reads.store(0, Ordering::Relaxed);
        let req = ScanRequest {
            filters: vec![col("ts").gt_eq(ts(30)).and(col("ts").lt(ts(20)))],
            ..Default::default()
        };
        let scanner = engine.handle_query(region_id, req.clone()).await.unwrap();
        let exec = Arc::new(RegionScanExec::new(scanner, req, None).unwrap());
        let stats = whole_scan_stats(&exec);
        assert_eq!(stats.num_rows, Precision::Exact(0));

        let (plan_text, actual_count) = run_count_sql(exec).await;
        assert!(plan_text.contains("PlaceholderRowExec"), "{plan_text}");
        assert_eq!(actual_count, 0);
        assert_eq!(reads.load(Ordering::Relaxed), 0);
    }

    engine.stop().await.unwrap();
}

#[tokio::test]
async fn test_scan_estimate_guards_memtable_partition_and_zero_io() {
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
        experimental_metadata_aggr: false,
        schedule_compaction_after_edit: false,
        sst_meta_cache_size: ReadableSize(0),
        ..Default::default()
    };
    let engine = env.create_engine(config.clone()).await;

    let region_id = RegionId::new(11, 1);
    let init_part_expr = partition_col("field_0")
        .gt_eq(Value::Float64(0.0.into()))
        .and(partition_col("field_0").lt(Value::Float64(100.0.into())))
        .as_json_str()
        .unwrap();
    let create = CreateRequestBuilder::new()
        .insert_option("append_mode", "true")
        .partition_expr_json(Some(init_part_expr.clone()))
        .build();
    let schema = rows_schema(&create);
    let table_dir = create.table_dir.clone();
    let options = create.options.clone();
    engine
        .handle_request(region_id, RegionRequest::Create(create))
        .await
        .unwrap();

    put_rows(
        &engine,
        region_id,
        Rows {
            schema: schema.clone(),
            rows: build_ms_rows(&(0..10).collect::<Vec<_>>()),
        },
    )
    .await;
    flush_region(&engine, region_id, None).await;

    // 1. Cold-cache reopen: zero `.parquet` reads during reopen, `handle_query` statistics, and
    // `estimate_scan_rows`.
    let engine = env.reopen_engine(engine, config).await;
    reads.store(0, Ordering::Relaxed);
    test_util::reopen_region(&engine, region_id, table_dir, true, options).await;
    let files = engine.region_file_metas(region_id);
    assert_eq!(files.len(), 1);
    assert!(
        engine
            .cache_manager()
            .get_parquet_meta_data_from_mem_cache(files[0].file_id())
            .await
            .is_none()
    );

    let ts = |v| lit(ScalarValue::TimestampMillisecond(Some(v), None));
    let half_window = vec![col("ts").gt_eq(ts(0)).and(col("ts").lt(ts(5)))];
    let scanner = engine
        .handle_query(
            region_id,
            ScanRequest {
                filters: half_window.clone(),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(scanner.properties().estimated_num_rows(), Some(5));
    drop(scanner);

    let est_req = RegionScanEstimateRequest {
        filters: half_window.clone(),
        limit: Some(3),
        expected_columns: vec![
            ExpectedScanColumn {
                name: "tag_0".to_string(),
                binding: ScanColumnBinding {
                    column_id: 0,
                    semantic_type: SemanticType::Tag,
                },
                data_type: ArrowDataType::Dictionary(
                    Box::new(ArrowDataType::UInt32),
                    Box::new(ArrowDataType::Utf8),
                ),
                is_nullable: true,
            },
            ExpectedScanColumn {
                name: "ts".to_string(),
                binding: ScanColumnBinding {
                    column_id: 2,
                    semantic_type: SemanticType::Timestamp,
                },
                data_type: ArrowDataType::Timestamp(ArrowTimeUnit::Millisecond, None),
                is_nullable: false,
            },
        ],
        deadline: Some(Instant::now() + Duration::from_secs(5)),
        max_work_units: Some(16),
        consumed_work_units: None,
    };
    assert_eq!(
        engine
            .estimate_scan_rows(region_id, est_req.clone())
            .await
            .unwrap(),
        Some(3),
        "limit cap and Dictionary(UInt32, Utf8) Tag schema check must succeed on cold cache"
    );
    assert_eq!(
        reads.load(Ordering::Relaxed),
        0,
        "cold-cache estimation must perform zero Parquet I/O"
    );

    // Schema mismatch, zero budget, and expired deadline on `estimate_scan_rows` return `Ok(None)`.
    assert_eq!(
        engine
            .estimate_scan_rows(
                region_id,
                RegionScanEstimateRequest {
                    expected_columns: vec![ExpectedScanColumn {
                        data_type: ArrowDataType::Int64,
                        ..est_req.expected_columns[0].clone()
                    }],
                    ..est_req.clone()
                },
            )
            .await
            .unwrap(),
        None
    );
    assert_eq!(
        engine
            .estimate_scan_rows(
                region_id,
                RegionScanEstimateRequest {
                    max_work_units: Some(0),
                    ..est_req.clone()
                },
            )
            .await
            .unwrap(),
        None
    );
    assert_eq!(
        engine
            .estimate_scan_rows(
                region_id,
                RegionScanEstimateRequest {
                    deadline: Some(Instant::now() - Duration::from_secs(1)),
                    ..est_req
                },
            )
            .await
            .unwrap(),
        None
    );

    // 2. Memtable window guard: unflushed rows at `[500, 502] ms` do NOT block `[0, 5) ms`,
    // but DO block `[0, 600) ms` and unfiltered `estimate_scan_rows`.
    put_rows(
        &engine,
        region_id,
        Rows {
            schema: schema.clone(),
            rows: build_ms_rows(&[500, 501, 502]),
        },
    )
    .await;

    let disjoint_scanner = engine
        .handle_query(
            region_id,
            ScanRequest {
                filters: half_window.clone(),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(disjoint_scanner.properties().estimated_num_rows(), Some(5));
    assert_eq!(
        engine
            .estimate_scan_rows(
                region_id,
                RegionScanEstimateRequest {
                    filters: half_window.clone(),
                    ..Default::default()
                },
            )
            .await
            .unwrap(),
        Some(5)
    );

    let overlapping_window = vec![col("ts").gt_eq(ts(0)).and(col("ts").lt(ts(600)))];
    let overlapping_scanner = engine
        .handle_query(
            region_id,
            ScanRequest {
                filters: overlapping_window.clone(),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(overlapping_scanner.properties().estimated_num_rows(), None);
    assert_eq!(
        engine
            .estimate_scan_rows(
                region_id,
                RegionScanEstimateRequest {
                    filters: overlapping_window,
                    ..Default::default()
                },
            )
            .await
            .unwrap(),
        None
    );
    assert_eq!(
        engine
            .estimate_scan_rows(region_id, RegionScanEstimateRequest::default())
            .await
            .unwrap(),
        None,
        "unfiltered estimate_scan_rows must return None when memtable has rows"
    );

    flush_region(&engine, region_id, None).await;

    let original_stats = engine.get_region_statistic(region_id).unwrap();
    assert!(original_stats.has_complete_row_count);

    // 3. Repartition reuses the source ID and its SSTs under a narrower predicate.
    let narrower_part_expr = partition_col("field_0")
        .gt_eq(Value::Float64(5.0.into()))
        .and(partition_col("field_0").lt(Value::Float64(100.0.into())))
        .as_json_str()
        .unwrap();
    engine
        .handle_request(
            region_id,
            RegionRequest::EnterStaging(EnterStagingRequest {
                partition_directive: StagingPartitionDirective::UpdatePartitionExpr(
                    narrower_part_expr.clone(),
                ),
            }),
        )
        .await
        .unwrap();
    let remap = engine
        .remap_manifests(RemapManifestsRequest {
            validate_only: false,
            region_id,
            input_regions: vec![region_id],
            region_mapping: [(region_id, vec![region_id])].into_iter().collect(),
            new_partition_exprs: [(region_id, narrower_part_expr.clone())]
                .into_iter()
                .collect(),
        })
        .await
        .unwrap();
    engine
        .handle_request(
            region_id,
            RegionRequest::ApplyStagingManifest(ApplyStagingManifestRequest {
                partition_expr: narrower_part_expr,
                central_region_id: region_id,
                manifest_path: remap.manifest_paths[&region_id].clone(),
            }),
        )
        .await
        .unwrap();

    let remapped_stats = engine.get_region_statistic(region_id).unwrap();
    assert!(remapped_stats.num_rows > 0);
    assert!(!remapped_stats.has_complete_row_count);

    let mismatch_scanner = engine
        .handle_query(
            region_id,
            ScanRequest {
                filters: half_window.clone(),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(
        mismatch_scanner.properties().estimated_num_rows(),
        None,
        "shared SST whose FileMeta.partition_expr differs from region_partition_expr must return Absent"
    );
    assert_eq!(
        engine
            .estimate_scan_rows(
                region_id,
                RegionScanEstimateRequest {
                    filters: half_window,
                    ..Default::default()
                },
            )
            .await
            .unwrap(),
        None
    );

    engine.stop().await.unwrap();
}

#[tokio::test]
async fn test_scan_estimate_stale_manifest_bounds_contradiction_returns_absent() {
    let mut env = TestEnv::new().await;
    let engine = env
        .create_engine(MitoConfig {
            experimental_metadata_aggr: false,
            schedule_compaction_after_edit: false,
            ..Default::default()
        })
        .await;

    let region_id = RegionId::new(12, 1);
    let helper_region_id = RegionId::new(12, 2);
    let create = CreateRequestBuilder::new()
        .table_dir("stale_bounds_target")
        .insert_option("append_mode", "true")
        .build();
    let schema = rows_schema(&create);
    engine
        .handle_request(region_id, RegionRequest::Create(create))
        .await
        .unwrap();

    put_rows(
        &engine,
        region_id,
        Rows {
            schema: schema.clone(),
            rows: build_ms_rows(&(0..10).collect::<Vec<_>>()),
        },
    )
    .await;
    flush_region(&engine, region_id, None).await;

    let files = engine.region_file_metas(region_id);
    assert_eq!(files.len(), 1);
    let orig_meta = files[0].clone();
    wait_for_decoded_footer(&engine, orig_meta.file_id()).await;

    // Produce a 10-row SST with wider `[0, 18] ms` row-group bounds in a helper region, then
    // install its decoded ParquetMetaData under `orig_meta.file_id()` to simulate an out-of-band
    // `sst-replace` leaving resident footer bounds wider than `region_id`'s manifest `[0, 9] ms`.
    let helper_create = CreateRequestBuilder::new()
        .table_dir("stale_bounds_helper")
        .insert_option("append_mode", "true")
        .build();
    engine
        .handle_request(helper_region_id, RegionRequest::Create(helper_create))
        .await
        .unwrap();
    put_rows(
        &engine,
        helper_region_id,
        Rows {
            schema,
            rows: build_ms_rows(&(0..10).map(|i| i * 2).collect::<Vec<_>>()),
        },
    )
    .await;
    flush_region(&engine, helper_region_id, None).await;
    let helper_file = engine.region_file_metas(helper_region_id).remove(0);
    let helper_bytes = env
        .get_object_store()
        .unwrap()
        .read(&sst_file_path(
            "stale_bounds_helper",
            helper_file.file_id(),
            PathType::Bare,
        ))
        .await
        .unwrap()
        .to_bytes();
    let wider_parquet = ParquetRecordBatchReaderBuilder::try_new(helper_bytes)
        .unwrap()
        .metadata()
        .clone();
    let target_region_meta = engine.get_metadata(region_id).await.unwrap();
    engine
        .cache_manager()
        .remove_parquet_meta_data(orig_meta.file_id())
        .await;
    engine
        .cache_manager()
        .put_parquet_meta_data(orig_meta.file_id(), wider_parquet, Some(target_region_meta))
        .await;

    assert_eq!(engine.region_file_metas(region_id).len(), 1);
    let ts = |v| lit(ScalarValue::TimestampMillisecond(Some(v), None));
    let filters = vec![col("ts").gt_eq(ts(0)).and(col("ts").lt(ts(5)))];
    let scanner = engine
        .handle_query(
            region_id,
            ScanRequest {
                filters: filters.clone(),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(scanner.properties().exact_num_rows(), None);
    assert_eq!(
        scanner.properties().estimated_num_rows(),
        None,
        "resident footer exceeding manifest time_range must invalidate estimation"
    );
    assert_eq!(
        engine
            .estimate_scan_rows(
                region_id,
                RegionScanEstimateRequest {
                    filters,
                    ..Default::default()
                },
            )
            .await
            .unwrap(),
        None
    );

    engine.stop().await.unwrap();
}
