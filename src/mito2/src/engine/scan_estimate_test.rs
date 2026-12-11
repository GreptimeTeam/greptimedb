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
use api::v1::{ArrowIpc, Row, Rows, SemanticType};
use common_base::readable_size::ReadableSize;
use common_recordbatch::DfRecordBatch;
use common_test_util::flight::encode_to_flight_data;
use datafusion_common::ScalarValue;
use datafusion_expr::{col, lit};
use datatypes::arrow::array::{ArrayRef, Float64Array, StringArray, TimestampMillisecondArray};
use datatypes::arrow::datatypes::{
    DataType as ArrowDataType, Field, Schema, TimeUnit as ArrowTimeUnit,
};
use datatypes::value::Value;
use object_store::layers::mock::MockLayerBuilder;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use partition::expr::col as partition_col;
use store_api::metadata::ColumnMetadata;
use store_api::region_engine::{
    ExpectedScanColumn, RegionEngine, RegionScanBounds, RegionScanBoundsOutcome,
    RegionScanBoundsRequest, RemapManifestsRequest, ScanColumnBinding,
};
use store_api::region_request::{
    AddColumn, AlterKind, ApplyStagingManifestRequest, EnterStagingRequest, PathType,
    RegionAlterRequest, RegionBulkInsertsRequest, RegionRequest, StagingPartitionDirective,
};
use store_api::storage::RegionId;

use crate::config::MitoConfig;
use crate::engine::MitoEngine;
use crate::sst::file::RegionFileId;
use crate::sst::location::sst_file_path;
use crate::test_util::{self, CreateRequestBuilder, TestEnv, flush_region, put_rows, rows_schema};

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

fn build_bulk_insert_request(
    region_id: RegionId,
    timestamps_ms: &[i64],
) -> RegionBulkInsertsRequest {
    let schema = Arc::new(Schema::new(vec![
        Field::new("tag_0", ArrowDataType::Utf8, true),
        Field::new("field_0", ArrowDataType::Float64, true),
        Field::new(
            "ts",
            ArrowDataType::Timestamp(ArrowTimeUnit::Millisecond, None),
            false,
        ),
    ]));
    let tag = Arc::new(StringArray::from_iter_values(
        timestamps_ms
            .iter()
            .enumerate()
            .map(|(i, _)| format!("k{i}")),
    )) as ArrayRef;
    let field = Arc::new(Float64Array::from_iter_values(
        timestamps_ms.iter().enumerate().map(|(i, _)| i as f64),
    )) as ArrayRef;
    let ts = Arc::new(TimestampMillisecondArray::from_iter_values(
        timestamps_ms.iter().copied(),
    )) as ArrayRef;
    let payload = DfRecordBatch::try_new(schema, vec![tag, field, ts]).unwrap();
    let (schema_flight, batch_flight) = encode_to_flight_data(payload.clone());

    RegionBulkInsertsRequest {
        skip_wal: false,
        region_id,
        payload,
        raw_data: ArrowIpc {
            schema: schema_flight.data_header,
            data_header: batch_flight.data_header,
            payload: batch_flight.data_body,
        },
        partition_expr_version: None,
        aligned_schema_version: None,
    }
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

#[tokio::test]
async fn test_scan_bounds_contract_column_binding_and_empty_windows() {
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
    let sst_size = files[0].file_size;
    wait_for_decoded_footer(&engine, files[0].file_id()).await;

    let ts = |v| lit(ScalarValue::TimestampMillisecond(Some(v), None));

    // 1. Partial window `[50, 51) ms` inside `[0, 99] ms` (where 1 row matches) must NOT
    // publish a rounded `0` expected count as `max_rows`.
    let partial_single_tick = engine
        .scan_bounds(
            region_id,
            &RegionScanBoundsRequest {
                filters: vec![col("ts").gt_eq(ts(50)).and(col("ts").lt(ts(51)))],
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(
        partial_single_tick.bounds, None,
        "partial tick overlap must never publish a rounded zero bound"
    );

    // Covering window `[0, 100) ms` publishes exact physical `(3, sst_size)`.
    let covering = engine
        .scan_bounds(
            region_id,
            &RegionScanBoundsRequest {
                filters: vec![col("ts").gt_eq(ts(0)).and(col("ts").lt(ts(100)))],
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(
        covering.bounds,
        Some(RegionScanBounds {
            max_rows: 3,
            max_storage_bytes: sst_size,
        })
    );

    // 2. Disjoint time window `[100, 101) ms` and contradictory window `ts >= 30 AND ts < 20`
    // both return `(0, 0)` with zero Parquet object-store I/O.
    reads.store(0, Ordering::Relaxed);
    let disjoint = engine
        .scan_bounds(
            region_id,
            &RegionScanBoundsRequest {
                filters: vec![col("ts").gt_eq(ts(100)).and(col("ts").lt(ts(101)))],
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(
        disjoint.bounds,
        Some(RegionScanBounds {
            max_rows: 0,
            max_storage_bytes: 0,
        })
    );
    assert!(disjoint.consumed_work_units > 0);

    let contradictory = engine
        .scan_bounds(
            region_id,
            &RegionScanBoundsRequest {
                filters: vec![col("ts").gt_eq(ts(30)).and(col("ts").lt(ts(20)))],
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(
        contradictory.bounds,
        Some(RegionScanBounds {
            max_rows: 0,
            max_storage_bytes: 0,
        })
    );
    assert_eq!(reads.load(Ordering::Relaxed), 0);

    // 3. Dropping and recreating `field_0` with the same name, type, and nullability changes
    // its `column_id`; stale `ScanColumnBinding` from before the DDL must be rejected.
    let before_meta = engine.get_metadata(region_id).await.unwrap();
    let old_field = before_meta.column_by_name("field_0").unwrap().clone();
    let stale_field_expectation = ExpectedScanColumn {
        name: "field_0".to_string(),
        binding: ScanColumnBinding {
            column_id: old_field.column_id,
            semantic_type: old_field.semantic_type,
        },
        data_type: ArrowDataType::Float64,
        is_nullable: old_field.column_schema.is_nullable(),
    };

    engine
        .handle_request(
            region_id,
            RegionRequest::Alter(RegionAlterRequest {
                kind: AlterKind::DropColumns {
                    names: vec!["field_0".to_string()],
                },
            }),
        )
        .await
        .unwrap();
    engine
        .handle_request(
            region_id,
            RegionRequest::Alter(RegionAlterRequest {
                kind: AlterKind::AddColumns {
                    columns: vec![AddColumn {
                        column_metadata: ColumnMetadata {
                            column_schema: old_field.column_schema.clone(),
                            semantic_type: SemanticType::Field,
                            column_id: old_field.column_id + 100,
                        },
                        location: None,
                    }],
                },
            }),
        )
        .await
        .unwrap();

    let recreated_meta = engine.get_metadata(region_id).await.unwrap();
    let new_field = recreated_meta.column_by_name("field_0").unwrap();
    assert_ne!(new_field.column_id, old_field.column_id);

    let stale_outcome = engine
        .scan_bounds(
            region_id,
            &RegionScanBoundsRequest {
                expected_columns: vec![stale_field_expectation],
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(
        stale_outcome,
        RegionScanBoundsOutcome {
            bounds: None,
            consumed_work_units: 0,
        },
        "drop-and-recreated column with stale ColumnId must be rejected"
    );

    let fresh_outcome = engine
        .scan_bounds(
            region_id,
            &RegionScanBoundsRequest {
                expected_columns: vec![ExpectedScanColumn {
                    name: "field_0".to_string(),
                    binding: ScanColumnBinding {
                        column_id: new_field.column_id,
                        semantic_type: new_field.semantic_type,
                    },
                    data_type: ArrowDataType::Float64,
                    is_nullable: new_field.column_schema.is_nullable(),
                }],
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert!(fresh_outcome.bounds.is_some());

    engine.stop().await.unwrap();
}

#[tokio::test]
async fn test_scan_bounds_guards_memtable_partition_budget_and_zero_io() {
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
        .partition_expr_json(Some(init_part_expr))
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

    // 1. Cold-cache reopen: zero `.parquet` reads during reopen and `scan_bounds`.
    let engine = env.reopen_engine(engine, config).await;
    reads.store(0, Ordering::Relaxed);
    test_util::reopen_region(&engine, region_id, table_dir, true, options).await;
    let files = engine.region_file_metas(region_id);
    assert_eq!(files.len(), 1);
    let sst_size = files[0].file_size;
    assert!(sst_size > 0);
    assert!(
        engine
            .cache_manager()
            .get_parquet_meta_data_from_mem_cache(files[0].file_id())
            .await
            .is_none()
    );

    let region_meta = engine.get_metadata(region_id).await.unwrap();
    let tag_col = region_meta.column_by_name("tag_0").unwrap();
    let ts_col = region_meta.column_by_name("ts").unwrap();

    let ts = |v| lit(ScalarValue::TimestampMillisecond(Some(v), None));
    let partial_window = vec![col("ts").gt_eq(ts(0)).and(col("ts").lt(ts(5)))];
    let covering_sst_window = vec![col("ts").gt_eq(ts(0)).and(col("ts").lt(ts(10)))];

    // Partial window on cold cache refuses to publish an interpolated row bound.
    assert_eq!(
        engine
            .scan_bounds(
                region_id,
                &RegionScanBoundsRequest {
                    filters: partial_window,
                    ..Default::default()
                },
            )
            .await
            .unwrap()
            .bounds,
        None
    );

    let req = RegionScanBoundsRequest {
        filters: covering_sst_window.clone(),
        expected_columns: vec![
            ExpectedScanColumn {
                name: "tag_0".to_string(),
                binding: ScanColumnBinding {
                    column_id: tag_col.column_id,
                    semantic_type: SemanticType::Tag,
                },
                data_type: ArrowDataType::Dictionary(
                    Box::new(ArrowDataType::UInt32),
                    Box::new(ArrowDataType::Utf8),
                ),
                is_nullable: tag_col.column_schema.is_nullable(),
            },
            ExpectedScanColumn {
                name: "ts".to_string(),
                binding: ScanColumnBinding {
                    column_id: ts_col.column_id,
                    semantic_type: SemanticType::Timestamp,
                },
                data_type: ArrowDataType::Timestamp(ArrowTimeUnit::Millisecond, None),
                is_nullable: ts_col.column_schema.is_nullable(),
            },
        ],
        deadline: Some(Instant::now() + Duration::from_secs(5)),
        max_work_units: Some(16),
    };
    let outcome = engine.scan_bounds(region_id, &req).await.unwrap();
    assert_eq!(
        outcome,
        RegionScanBoundsOutcome {
            bounds: Some(RegionScanBounds {
                max_rows: 10,
                max_storage_bytes: sst_size,
            }),
            // Empty active memtable is omitted by `list_memtables()`, so only the 1 SST is charged.
            consumed_work_units: 1,
        },
        "Dictionary(UInt32, Utf8) Tag schema check and work-unit accounting must succeed on cold cache"
    );
    assert_eq!(
        reads.load(Ordering::Relaxed),
        0,
        "cold-cache scan_bounds must perform zero Parquet I/O"
    );

    // Schema mismatch, zero budget, and expired deadline return `bounds = None`.
    assert_eq!(
        engine
            .scan_bounds(
                region_id,
                &RegionScanBoundsRequest {
                    expected_columns: vec![ExpectedScanColumn {
                        name: "tag_0".to_string(),
                        binding: ScanColumnBinding {
                            column_id: tag_col.column_id,
                            semantic_type: SemanticType::Tag,
                        },
                        data_type: ArrowDataType::Int64,
                        is_nullable: tag_col.column_schema.is_nullable(),
                    }],
                    ..req.clone()
                },
            )
            .await
            .unwrap()
            .bounds,
        None
    );
    assert_eq!(
        engine
            .scan_bounds(
                region_id,
                &RegionScanBoundsRequest {
                    max_work_units: Some(0),
                    ..req.clone()
                },
            )
            .await
            .unwrap(),
        RegionScanBoundsOutcome {
            bounds: None,
            consumed_work_units: 0,
        }
    );
    assert_eq!(
        engine
            .scan_bounds(
                region_id,
                &RegionScanBoundsRequest {
                    deadline: Some(Instant::now() - Duration::from_secs(1)),
                    ..req.clone()
                },
            )
            .await
            .unwrap(),
        RegionScanBoundsOutcome {
            bounds: None,
            consumed_work_units: 0,
        }
    );

    // 2. Memtable window guard (prior to Step 3 memtable inclusion): unflushed rows at
    // `[500, 502] ms` do NOT block `[0, 10) ms`, and charge `1 + stats.num_ranges` units.
    put_rows(
        &engine,
        region_id,
        Rows {
            schema: schema.clone(),
            rows: build_ms_rows(&[500, 501, 502]),
        },
    )
    .await;

    // With 1 live memtable (`num_ranges == 1`) + 1 SST, a budget of 1 work unit charges
    // the memtable entry and aborts in `bounded_stats` before inspecting ranges or SSTs.
    assert_eq!(
        engine
            .scan_bounds(
                region_id,
                &RegionScanBoundsRequest {
                    max_work_units: Some(1),
                    ..req
                },
            )
            .await
            .unwrap(),
        RegionScanBoundsOutcome {
            bounds: None,
            consumed_work_units: 1,
        }
    );

    let disjoint_memtable = engine
        .scan_bounds(
            region_id,
            &RegionScanBoundsRequest {
                filters: covering_sst_window.clone(),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(
        disjoint_memtable.bounds,
        Some(RegionScanBounds {
            max_rows: 10,
            max_storage_bytes: sst_size,
        })
    );
    assert!(disjoint_memtable.consumed_work_units >= 2);

    let overlapping_window = vec![col("ts").gt_eq(ts(0)).and(col("ts").lt(ts(600)))];
    assert_eq!(
        engine
            .scan_bounds(
                region_id,
                &RegionScanBoundsRequest {
                    filters: overlapping_window,
                    ..Default::default()
                },
            )
            .await
            .unwrap()
            .bounds,
        None
    );

    flush_region(&engine, region_id, None).await;

    // 3. Shared SST `partition_expr` mismatch guard after repartition staging manifest apply.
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

    assert_eq!(
        engine
            .scan_bounds(
                region_id,
                &RegionScanBoundsRequest {
                    filters: covering_sst_window,
                    ..Default::default()
                },
            )
            .await
            .unwrap()
            .bounds,
        None
    );

    engine.stop().await.unwrap();
}

#[tokio::test]
async fn test_scan_bounds_multipart_bulk_memtable_and_row_group_budget_reservation() {
    let mut env = TestEnv::new().await;
    let engine = env
        .create_engine(MitoConfig {
            experimental_metadata_aggr: false,
            schedule_compaction_after_edit: false,
            ..Default::default()
        })
        .await;

    let region_id = RegionId::new(13, 1);
    let create = CreateRequestBuilder::new()
        .insert_option("append_mode", "true")
        .insert_option("max_row_group_row_count", "3")
        .insert_option("memtable.type", "bulk")
        .insert_option("memtable.bulk.merge_threshold", "16")
        .insert_option("memtable.bulk.encode_row_threshold", "1")
        .build();
    let schema = rows_schema(&create);
    engine
        .handle_request(region_id, RegionRequest::Create(create))
        .await
        .unwrap();

    // Flush 10 rows (`[0..10] ms`) with `max_row_group_size = 3` -> 1 SST with 4 row groups (`3+3+3+1`).
    put_rows(
        &engine,
        region_id,
        Rows {
            schema,
            rows: build_ms_rows(&(0..10).collect::<Vec<_>>()),
        },
    )
    .await;
    flush_region(&engine, region_id, None).await;
    let files = engine.region_file_metas(region_id);
    assert_eq!(files.len(), 1);
    let sst_size = files[0].file_size;
    wait_for_decoded_footer(&engine, files[0].file_id()).await;
    let cached_rg_count = engine
        .cache_manager()
        .get_parquet_meta_data_from_mem_cache(files[0].file_id())
        .await
        .unwrap()
        .row_groups()
        .len();
    assert_eq!(cached_rg_count, 4);

    let ts = |v| lit(ScalarValue::TimestampMillisecond(Some(v), None));
    let covering_sst_window = vec![col("ts").gt_eq(ts(0)).and(col("ts").lt(ts(10)))];

    // 1. Row-group reservation before reconciliation: after `flush_region`, `list_memtables()`
    // holds 1 empty forked partition (`1` unit) + 1 SST (`1` unit). Budget `3` leaves `1` unit
    // (`< 4` row groups), aborting upfront at `consumed_work_units = 2` without walking row groups.
    assert_eq!(
        engine
            .scan_bounds(
                region_id,
                &RegionScanBoundsRequest {
                    filters: covering_sst_window.clone(),
                    max_work_units: Some(3),
                    ..Default::default()
                },
            )
            .await
            .unwrap(),
        RegionScanBoundsOutcome {
            bounds: None,
            consumed_work_units: 2,
        }
    );

    // Budget `6` (`1` empty forked memtable + `1` SST + `4` row groups) succeeds.
    assert_eq!(
        engine
            .scan_bounds(
                region_id,
                &RegionScanBoundsRequest {
                    filters: covering_sst_window.clone(),
                    max_work_units: Some(6),
                    ..Default::default()
                },
            )
            .await
            .unwrap(),
        RegionScanBoundsOutcome {
            bounds: Some(RegionScanBounds {
                max_rows: 10,
                max_storage_bytes: sst_size,
            }),
            consumed_work_units: 6,
        }
    );

    // 2. Append 4 distinct `BulkPart`s (`[1000..4000] ms`, disjoint from `[0, 10) ms`) into the
    // active `BulkMemtable` without merging (`merge_threshold = 16`).
    for part_idx in 0..4_i64 {
        let base = 1000 + part_idx * 100;
        let bulk_req = build_bulk_insert_request(region_id, &[base, base + 1]);
        engine
            .handle_request(region_id, RegionRequest::BulkInserts(bulk_req))
            .await
            .unwrap();
    }

    // Budget `3` (`1` memtable entry + `2` remaining < `4` parts) rejects inside `bounded_stats`
    // before traversing `BulkParts::held_bytes()` and charges only the 1 memtable entry unit.
    assert_eq!(
        engine
            .scan_bounds(
                region_id,
                &RegionScanBoundsRequest {
                    filters: covering_sst_window.clone(),
                    max_work_units: Some(3),
                    ..Default::default()
                },
            )
            .await
            .unwrap(),
        RegionScanBoundsOutcome {
            bounds: None,
            consumed_work_units: 1,
        }
    );

    // Budget `10` (`1` memtable + `4` parts + `1` SST + `4` row groups = `10`) succeeds.
    assert_eq!(
        engine
            .scan_bounds(
                region_id,
                &RegionScanBoundsRequest {
                    filters: covering_sst_window,
                    max_work_units: Some(10),
                    ..Default::default()
                },
            )
            .await
            .unwrap(),
        RegionScanBoundsOutcome {
            bounds: Some(RegionScanBounds {
                max_rows: 10,
                max_storage_bytes: sst_size,
            }),
            consumed_work_units: 10,
        }
    );

    engine.stop().await.unwrap();
}

#[tokio::test]
async fn test_scan_bounds_stale_manifest_bounds_contradiction_returns_none() {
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
    let wider_rg_count = wider_parquet.row_groups().len();
    assert!(wider_rg_count >= 1);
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
    let filters = vec![col("ts").gt_eq(ts(0)).and(col("ts").lt(ts(10)))];
    assert_eq!(
        engine
            .scan_bounds(
                region_id,
                &RegionScanBoundsRequest {
                    filters,
                    ..Default::default()
                },
            )
            .await
            .unwrap(),
        RegionScanBoundsOutcome {
            bounds: None,
            // 1 empty forked memtable + 1 SST + `wider_rg_count` row groups reserved before reconciliation.
            consumed_work_units: 2 + wider_rg_count,
        }
    );

    engine.stop().await.unwrap();
}
