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

use std::error::Error;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use api::v1::helper::row;
use api::v1::value::ValueData;
use api::v1::{ArrowIpc, ColumnDataType, Mutation, OpType, Row, Rows, SemanticType, WriteHint};
use common_recordbatch::DfRecordBatch;
use common_test_util::flight::encode_to_flight_data;
use common_time::Timestamp;
use datafusion_common::ScalarValue;
use datafusion_expr::{Cast, Expr, col, lit};
use datatypes::arrow::array::{ArrayRef, Float64Array, StringArray, TimestampMillisecondArray};
use datatypes::arrow::datatypes::{
    DataType as ArrowDataType, Field, Schema, TimeUnit as ArrowTimeUnit,
};
use datatypes::prelude::{ConcreteDataType, DataType, Value};
use datatypes::schema::{ColumnDefaultConstraint, ColumnSchema};
use object_store::layers::mock::MockLayerBuilder;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use store_api::codec::PrimaryKeyEncoding;
use store_api::metadata::ColumnMetadata;
use store_api::metric_engine_consts::{DATA_SCHEMA_TABLE_ID_COLUMN_NAME, PRIMARY_KEY_ENCODING};
use store_api::region_engine::{
    ExpectedScanColumn, FirstKeyRange, RegionEngine, RegionScanBounds, RegionScanBoundsOutcome,
    RegionScanBoundsRequest, ScanColumnBinding,
};
use store_api::region_request::{
    AddColumn, AlterKind, PathType, RegionAlterRequest, RegionBulkInsertsRequest, RegionPutRequest,
    RegionRequest,
};
use store_api::storage::consts::PRIMARY_KEY_COLUMN_NAME;
use store_api::storage::{FileId, RegionId};

use crate::cache::CacheStrategy;
use crate::config::MitoConfig;
use crate::engine::MitoEngine;
#[cfg(feature = "enterprise")]
use crate::engine::MitoEngineBuilder;
use crate::manifest::action::RegionEdit;
use crate::memtable::KeyValues;
use crate::memtable::bulk::BulkMemtableBuilder;
use crate::memtable::time_partition::TimePartitions;
use crate::read::scan_region::bounds::scan_version_bounds;
use crate::region::options::MergeMode;
use crate::region::version::VersionBuilder;
use crate::sst::file::{FileMeta, RegionFileId};
use crate::sst::location::sst_file_path;
use crate::test_util::memtable_util::{build_key_values_with_ts_seq_values, metadata_for_test};
use crate::test_util::sst_util::{new_sparse_primary_key, sst_region_metadata_with_encoding};
use crate::test_util::{CreateRequestBuilder, TestEnv, flush_region, put_rows, rows_schema};

#[tokio::test]
async fn test_scan_bounds_counts_shared_dictionary_once() -> Result<(), Box<dyn Error>> {
    let metadata = metadata_for_test();
    let partitions = TimePartitions::new(
        metadata.clone(),
        Arc::new(BulkMemtableBuilder::new(None, true, MergeMode::LastRow)),
        0,
        Some(Duration::from_secs(1)),
    );
    let rows = build_key_values_with_ts_seq_values(
        &metadata,
        "k".repeat(4096),
        1,
        [1000, 2000].into_iter(),
        [Some(1.0); 2].into_iter(),
        100,
    );
    partitions.write(&rows)?;
    let version = VersionBuilder::new(metadata, partitions).build();
    let tables = version.memtables.list_memtables();
    assert_eq!(2, tables.len());
    let held = version.memtables.mutable_usage();
    assert!(
        tables
            .iter()
            .map(|t| t.stats().estimated_bytes)
            .sum::<usize>()
            >= held + 4096
    );
    let result = scan_version_bounds(
        &version,
        &CacheStrategy::Disabled,
        false,
        &RegionScanBoundsRequest::default(),
    )
    .await;
    assert_eq!(
        result.bounds,
        Some(RegionScanBounds {
            max_rows: 2,
            scan_cost_bytes: held as u64
        })
    );
    Ok(())
}

fn ts_ms(v: i64) -> Expr {
    lit(ScalarValue::TimestampMillisecond(Some(v), None))
}

fn region_file_metas(engine: &MitoEngine, region_id: RegionId) -> Vec<FileMeta> {
    let region = engine.get_region(region_id).unwrap();
    let version = region.version();
    version
        .ssts
        .levels()
        .iter()
        .flat_map(|level| level.files.values().map(|f| f.meta_ref().clone()))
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

/// Builds 300 rows on `(host STRING TAG, sub STRING TAG, val DOUBLE FIELD, status INT64 FIELD, ts TIMESTAMP)`:
/// - 100 rows with `host = 'a'`, `sub in {'0','1'}`, `ts in [0, 49] ms` (`rg0`)
/// - 200 rows with `host = 'b'`, `sub in {'0'..'3'}`, `ts in [50, 99] ms` (`rg1`, `rg2` when flushed with `row_group_size = 100`)
fn build_matrix_rows() -> Vec<Row> {
    let mut out = Vec::with_capacity(300);
    for sub in 0..2 {
        for ts in 0..50_i64 {
            out.push(row(vec![
                ValueData::StringValue("a".to_string()),
                ValueData::StringValue(format!("s{sub}")),
                ValueData::F64Value(ts as f64),
                ValueData::I64Value(200),
                ValueData::TimestampMillisecondValue(ts),
            ]));
        }
    }
    for sub in 0..4 {
        for ts in 50..100_i64 {
            out.push(row(vec![
                ValueData::StringValue("b".to_string()),
                ValueData::StringValue(format!("s{sub}")),
                ValueData::F64Value(ts as f64),
                ValueData::I64Value(503),
                ValueData::TimestampMillisecondValue(ts),
            ]));
        }
    }
    out
}

fn create_dense_matrix_request(
    table_dir: &str,
    append_mode: bool,
) -> store_api::region_request::RegionCreateRequest {
    let mut req = CreateRequestBuilder::new()
        .table_dir(table_dir)
        .tag_num(2)
        .field_num(2)
        .insert_option("append_mode", if append_mode { "true" } else { "false" })
        .build();
    req.column_metadatas[0].column_schema.name = "host".to_string();
    req.column_metadatas[1].column_schema.name = "sub".to_string();
    req.column_metadatas[2].column_schema.name = "val".to_string();
    req.column_metadatas[3].column_schema =
        ColumnSchema::new("status", ConcreteDataType::int64_datatype(), true);
    req
}

#[tokio::test]
async fn test_rfc_11016_cold_and_hot_dense_matrix_and_memtable_non_append() {
    let parquet_reads = Arc::new(AtomicUsize::new(0));
    let observed = parquet_reads.clone();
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

    // Non-append region (`append_mode = false`) so the same 300-row SST exercises
    // rows 1, 2, 3, 4, 6, 7 (Dense), 8, and 9 (with live memtable added).
    let region_id = RegionId::new(100, 1);
    let create = create_dense_matrix_request("dense_matrix", false);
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
            rows: build_matrix_rows(),
        },
    )
    .await;
    flush_region(&engine, region_id, Some(100)).await;

    let files = region_file_metas(&engine, region_id);
    assert_eq!(files.len(), 1);
    let file_id = files[0].file_id();
    let b_file = files[0].file_size;
    wait_for_decoded_footer(&engine, file_id).await;

    let sst_bytes = env
        .get_object_store()
        .unwrap()
        .read(&sst_file_path("dense_matrix", file_id, PathType::Bare))
        .await
        .unwrap()
        .to_bytes();
    let parquet_meta = ParquetRecordBatchReaderBuilder::try_new(sst_bytes)
        .unwrap()
        .metadata()
        .clone();
    assert_eq!(parquet_meta.row_groups().len(), 3);
    assert_eq!(parquet_meta.row_groups()[0].num_rows(), 100);
    let b_0 = u64::try_from(parquet_meta.row_groups()[0].compressed_size())
        .unwrap()
        .min(b_file);
    assert!(b_0 > 0 && b_0 <= b_file);
    let region_meta = engine.get_metadata(region_id).await.unwrap();

    let check_cold_and_hot = |filters: Vec<Expr>,
                              expected_cold: Option<(u64, u64)>,
                              expected_hot: Option<(u64, u64)>| {
        let engine = engine.clone();
        let parquet_meta = parquet_meta.clone();
        let region_meta = region_meta.clone();
        let parquet_reads = parquet_reads.clone();
        async move {
            // Cold cache: evict decoded footer and verify zero `.parquet` object-store reads.
            engine
                .cache_manager()
                .remove_parquet_meta_data(file_id)
                .await;
            assert!(
                engine
                    .cache_manager()
                    .get_parquet_meta_data_from_mem_cache(file_id)
                    .await
                    .is_none()
            );
            parquet_reads.store(0, Ordering::Relaxed);
            let req = RegionScanBoundsRequest {
                filters,
                ..Default::default()
            };
            let cold_out = engine.scan_bounds(region_id, &req).await.unwrap();
            assert_eq!(
                parquet_reads.load(Ordering::Relaxed),
                0,
                "cold scan_bounds must perform zero Parquet I/O"
            );
            assert_eq!(
                cold_out.bounds,
                expected_cold.map(|(max_rows, scan_cost_bytes)| RegionScanBounds {
                    max_rows,
                    scan_cost_bytes,
                }),
                "cold mismatch for {:?}",
                req.filters
            );

            // Hot cache: restore decoded footer and verify row-group pruning & scan cost <= cold.
            engine
                .cache_manager()
                .put_parquet_meta_data(file_id, parquet_meta, Some(region_meta))
                .await;
            assert!(
                engine
                    .cache_manager()
                    .get_parquet_meta_data_from_mem_cache(file_id)
                    .await
                    .is_some(),
                "hot cache must hold decoded footer"
            );
            parquet_reads.store(0, Ordering::Relaxed);
            let hot_out = engine.scan_bounds(region_id, &req).await.unwrap();
            assert_eq!(parquet_reads.load(Ordering::Relaxed), 0);
            assert_eq!(
                hot_out.bounds,
                expected_hot.map(|(max_rows, scan_cost_bytes)| RegionScanBounds {
                    max_rows,
                    scan_cost_bytes,
                }),
                "hot mismatch for {:?}",
                req.filters
            );
            if let (Some(c), Some(h)) = (cold_out.bounds, hot_out.bounds) {
                assert!(h.max_rows <= c.max_rows);
                assert!(h.scan_cost_bytes <= c.scan_cost_bytes);
            }
        }
    };

    // Row 1: Unfiltered -> Cold `(300, B_file)`, Hot `(300, B_file)`
    check_cold_and_hot(vec![], Some((300, b_file)), Some((300, b_file))).await;

    // Row 2: `ts >= 10 AND ts < 20` (10 of 50 ticks in rg0) -> Cold `(300, B_file)`, Hot `(100, min(B_0, B_file))`
    check_cold_and_hot(
        vec![col("ts").gt_eq(ts_ms(10)).and(col("ts").lt(ts_ms(20)))],
        Some((300, b_file)),
        Some((100, b_0)),
    )
    .await;

    // Row 3: `ts >= 100 AND ts < 101` (disjoint, no ExtensionRangeProvider) -> Cold `(0, 0)`, Hot `(0, 0)`
    check_cold_and_hot(
        vec![col("ts").gt_eq(ts_ms(100)).and(col("ts").lt(ts_ms(101)))],
        Some((0, 0)),
        Some((0, 0)),
    )
    .await;

    // Row 4: Empty local sources with `ExtensionRangeProvider` configured -> Cold `None`, Hot `None`
    {
        let empty_region_id = RegionId::new(100, 99);
        let empty_create = create_dense_matrix_request("empty_ext_region", true);
        engine
            .handle_request(empty_region_id, RegionRequest::Create(empty_create))
            .await
            .unwrap();
        let region = engine.get_region(empty_region_id).unwrap();
        let version = region.version();
        let cache_strategy = CacheStrategy::EnableAll(engine.cache_manager());
        let without_ext = scan_version_bounds(
            &version,
            &cache_strategy,
            false,
            &RegionScanBoundsRequest::default(),
        )
        .await;
        assert_eq!(
            without_ext.bounds,
            Some(RegionScanBounds {
                max_rows: 0,
                scan_cost_bytes: 0,
            })
        );
        let with_ext = scan_version_bounds(
            &version,
            &cache_strategy,
            true,
            &RegionScanBoundsRequest::default(),
        )
        .await;
        assert_eq!(with_ext.bounds, None);
    }

    // Row 6: `host = 'a'` (plain Utf8, Dictionary(UInt32, Utf8), and lossless CAST(host AS Utf8))
    check_cold_and_hot(
        vec![col("host").eq(lit("a"))],
        Some((300, b_file)),
        Some((100, b_0)),
    )
    .await;
    let dict_a = ScalarValue::Dictionary(
        Box::new(ArrowDataType::UInt32),
        Box::new(ScalarValue::Utf8(Some("a".to_string()))),
    );
    check_cold_and_hot(
        vec![col("host").eq(lit(dict_a))],
        Some((300, b_file)),
        Some((100, b_0)),
    )
    .await;
    let cast_host = Expr::Cast(Cast::new(Box::new(col("host")), ArrowDataType::Utf8));
    check_cold_and_hot(
        vec![cast_host.eq(lit("a"))],
        Some((300, b_file)),
        Some((100, b_0)),
    )
    .await;

    // Row 7 (Dense half): Disjoint leading key `host = 'z'` -> Cold `(0, 0)`, Hot `(0, 0)`
    check_cold_and_hot(vec![col("host").eq(lit("z"))], Some((0, 0)), Some((0, 0))).await;

    // Row 8: `ts >= 10 AND ts < 20 AND status >= 500` (unknown AND conjunct ignored safely)
    check_cold_and_hot(
        vec![
            col("ts")
                .gt_eq(ts_ms(10))
                .and(col("ts").lt(ts_ms(20)))
                .and(col("status").gt_eq(lit(500_i64))),
        ],
        Some((300, b_file)),
        Some((100, b_0)),
    )
    .await;

    // Row 9: Live memtable (50 rows, B_mem > 0 bytes in `[10, 30] ms`) + non-append region
    let mut mem_rows = Vec::with_capacity(50);
    for i in 0..50_i64 {
        let ts = 10 + (i * 20) / 49;
        mem_rows.push(row(vec![
            ValueData::StringValue("a".to_string()),
            ValueData::StringValue(format!("m{i}")),
            ValueData::F64Value(i as f64),
            ValueData::I64Value(200),
            ValueData::TimestampMillisecondValue(ts),
        ]));
    }
    put_rows(
        &engine,
        region_id,
        Rows {
            schema,
            rows: mem_rows,
        },
    )
    .await;
    let b_mem = {
        let region = engine.get_region(region_id).unwrap();
        let version = region.version();
        let active_stats: Vec<_> = version
            .memtables
            .list_memtables()
            .into_iter()
            .map(|m| m.stats())
            .filter(|s| s.num_rows > 0)
            .collect();
        assert_eq!(active_stats.len(), 1);
        assert_eq!(active_stats[0].num_rows, 50);
        assert!(active_stats[0].estimated_bytes > 0);
        u64::try_from(active_stats[0].estimated_bytes).unwrap()
    };
    check_cold_and_hot(
        vec![col("ts").gt_eq(ts_ms(10)).and(col("ts").lt(ts_ms(20)))],
        Some((350, b_file + b_mem)),
        Some((150, b_0 + b_mem)),
    )
    .await;

    engine.stop().await.unwrap();
}

#[tokio::test]
async fn test_rfc_11016_sparse_fieldless_legacy_and_stale_manifest_rows() {
    let parquet_reads = Arc::new(AtomicUsize::new(0));
    let observed = parquet_reads.clone();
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

    // Row 5: Fieldless timestamp-only `SimpleBulkMemtable` (`n > 0` rows, `0` bytes) -> Cold & Hot `None`
    {
        let ts_only_region = RegionId::new(200, 1);
        let ts_only_create = CreateRequestBuilder::new()
            .table_dir("ts_only_simple_bulk")
            .tag_num(0)
            .field_num(0)
            .insert_option("append_mode", "true")
            .insert_option("sst_format", "primary_key")
            .insert_option("memtable.type", "time_series")
            .build();
        let ts_schema = rows_schema(&ts_only_create);
        engine
            .handle_request(ts_only_region, RegionRequest::Create(ts_only_create))
            .await
            .unwrap();
        {
            let region = engine.get_region(ts_only_region).unwrap();
            let kvs = KeyValues::new(
                &region.metadata(),
                Mutation {
                    op_type: OpType::Put as i32,
                    sequence: 1,
                    rows: Some(Rows {
                        schema: ts_schema,
                        rows: vec![
                            row(vec![ValueData::TimestampMillisecondValue(10)]),
                            row(vec![ValueData::TimestampMillisecondValue(20)]),
                        ],
                    }),
                    write_hint: None,
                },
            )
            .unwrap();
            let version = region.version();
            version.memtables.mutable.write(&kvs).unwrap();
            let stats: Vec<_> = version
                .memtables
                .list_memtables()
                .into_iter()
                .map(|m| m.stats())
                .filter(|s| s.num_rows > 0)
                .collect();
            assert_eq!(stats.len(), 1);
            assert_eq!(stats[0].num_rows, 2);
            assert_eq!(stats[0].estimated_bytes, 0);
        }
        let outcome = engine
            .scan_bounds(ts_only_region, &RegionScanBoundsRequest::default())
            .await
            .unwrap();
        assert_eq!(outcome.bounds, None);
    }

    // Row 7 (Sparse half): Disjoint leading key `__table_id = 9999`
    // Cold: `(300, B_file)` (conservative retention matching cold scan); Hot: `(0, 0)`!
    {
        let sparse_region = RegionId::new(200, 2);
        let sparse_meta = Arc::new(sst_region_metadata_with_encoding(
            PrimaryKeyEncoding::Sparse,
        ));
        let mut sparse_create = CreateRequestBuilder::new()
            .table_dir("sparse_matrix")
            .insert_option("append_mode", "true")
            .build();
        sparse_create.column_metadatas = sparse_meta.column_metadatas.clone();
        sparse_create.primary_key = sparse_meta.primary_key.clone();
        sparse_create
            .options
            .insert(PRIMARY_KEY_ENCODING.to_string(), "sparse".to_string());
        sparse_create
            .options
            .insert("memtable.type".to_string(), "bulk".to_string());
        sparse_create
            .options
            .insert("sst_format".to_string(), "flat".to_string());
        let full_row_schema = rows_schema(&sparse_create);
        let mut encoded_pk_schema = full_row_schema[0].clone();
        encoded_pk_schema.column_name = PRIMARY_KEY_COLUMN_NAME.to_string();
        encoded_pk_schema.datatype = ColumnDataType::Binary.into();
        encoded_pk_schema.semantic_type = SemanticType::Tag.into();
        let row_schema = vec![
            encoded_pk_schema,
            full_row_schema[5].clone(),
            full_row_schema[4].clone(),
        ];

        engine
            .handle_request(sparse_region, RegionRequest::Create(sparse_create))
            .await
            .unwrap();

        let mut sparse_rows = Vec::with_capacity(300);
        for i in 0..300_i64 {
            sparse_rows.push(row(vec![
                ValueData::BinaryValue(new_sparse_primary_key(
                    &["a", "x"],
                    &sparse_meta,
                    1024,
                    i as u64,
                )),
                ValueData::TimestampMillisecondValue(i),
                ValueData::U64Value(i as u64),
            ]));
        }
        engine
            .handle_request(
                sparse_region,
                RegionRequest::Put(RegionPutRequest {
                    skip_wal: false,
                    rows: Rows {
                        schema: row_schema,
                        rows: sparse_rows,
                    },
                    hint: Some(WriteHint {
                        primary_key_encoding: api::v1::PrimaryKeyEncoding::Sparse.into(),
                    }),
                    partition_expr_version: None,
                }),
            )
            .await
            .unwrap();
        flush_region(&engine, sparse_region, Some(100)).await;

        let files = region_file_metas(&engine, sparse_region);
        assert_eq!(files.len(), 1);
        let sparse_file_id = files[0].file_id();
        let b_sparse = files[0].file_size;
        wait_for_decoded_footer(&engine, sparse_file_id).await;
        let sparse_bytes = env
            .get_object_store()
            .unwrap()
            .read(&sst_file_path(
                "sparse_matrix",
                sparse_file_id,
                PathType::Bare,
            ))
            .await
            .unwrap()
            .to_bytes();
        let sparse_parquet = ParquetRecordBatchReaderBuilder::try_new(sparse_bytes)
            .unwrap()
            .metadata()
            .clone();
        let sparse_region_meta = engine.get_metadata(sparse_region).await.unwrap();

        let disjoint_table_req = RegionScanBoundsRequest {
            filters: vec![col(DATA_SCHEMA_TABLE_ID_COLUMN_NAME).eq(lit(9999_u32))],
            ..Default::default()
        };

        // Cold Sparse: retains `(300, B_file)`
        engine
            .cache_manager()
            .remove_parquet_meta_data(sparse_file_id)
            .await;
        parquet_reads.store(0, Ordering::Relaxed);
        let cold_sparse = engine
            .scan_bounds(sparse_region, &disjoint_table_req)
            .await
            .unwrap();
        assert_eq!(parquet_reads.load(Ordering::Relaxed), 0);
        assert_eq!(
            cold_sparse.bounds,
            Some(RegionScanBounds {
                max_rows: 300,
                scan_cost_bytes: b_sparse,
            })
        );

        // Hot Sparse: prunes disjoint `__table_id = 9999` to `(0, 0)`
        engine
            .cache_manager()
            .put_parquet_meta_data(sparse_file_id, sparse_parquet, Some(sparse_region_meta))
            .await;
        let hot_sparse = engine
            .scan_bounds(sparse_region, &disjoint_table_req)
            .await
            .unwrap();
        assert_eq!(
            hot_sparse.bounds,
            Some(RegionScanBounds {
                max_rows: 0,
                scan_cost_bytes: 0,
            })
        );
    }

    // Row 10: Legacy SST (`num_rows == 0`) retained vs time-pruned
    {
        let legacy_region = RegionId::new(200, 3);
        let legacy_create = create_dense_matrix_request("legacy_sst_region", true);
        engine
            .handle_request(legacy_region, RegionRequest::Create(legacy_create))
            .await
            .unwrap();
        let legacy_file_meta = FileMeta {
            region_id: legacy_region,
            file_id: FileId::random(),
            time_range: (
                Timestamp::new_millisecond(0),
                Timestamp::new_millisecond(99),
            ),
            level: 0,
            file_size: 4096,
            num_rows: 0,
            num_row_groups: 1,
            ..Default::default()
        };
        let legacy_file_id = legacy_file_meta.file_id();
        engine
            .edit_region(
                legacy_region,
                RegionEdit {
                    files_to_add: vec![legacy_file_meta.into()],
                    ..Default::default()
                },
            )
            .await
            .unwrap();

        let retained_req = RegionScanBoundsRequest {
            filters: vec![col("ts").gt_eq(ts_ms(10)).and(col("ts").lt(ts_ms(20)))],
            ..Default::default()
        };
        let pruned_req = RegionScanBoundsRequest {
            filters: vec![col("ts").gt_eq(ts_ms(100)).and(col("ts").lt(ts_ms(101)))],
            ..Default::default()
        };

        // Cold retained -> None; Cold time-pruned -> (0, 0)
        parquet_reads.store(0, Ordering::Relaxed);
        assert_eq!(
            engine
                .scan_bounds(legacy_region, &retained_req)
                .await
                .unwrap()
                .bounds,
            None
        );
        assert_eq!(
            engine
                .scan_bounds(legacy_region, &pruned_req)
                .await
                .unwrap()
                .bounds,
            Some(RegionScanBounds {
                max_rows: 0,
                scan_cost_bytes: 0,
            })
        );
        assert_eq!(parquet_reads.load(Ordering::Relaxed), 0);

        // Install a real 10-row Parquet footer under `legacy_file_id` (Hot cache):
        // Hot retained -> None (manifest `num_rows == 0` != footer `num_rows == 10`); Hot time-pruned -> (0, 0).
        let donor_region = RegionId::new(200, 4);
        let donor_create = create_dense_matrix_request("legacy_donor", true);
        let donor_schema = rows_schema(&donor_create);
        engine
            .handle_request(donor_region, RegionRequest::Create(donor_create))
            .await
            .unwrap();
        put_rows(
            &engine,
            donor_region,
            Rows {
                schema: donor_schema,
                rows: build_matrix_rows().into_iter().take(10).collect(),
            },
        )
        .await;
        flush_region(&engine, donor_region, None).await;
        let donor_file = region_file_metas(&engine, donor_region).remove(0);
        wait_for_decoded_footer(&engine, donor_file.file_id()).await;
        let donor_bytes = env
            .get_object_store()
            .unwrap()
            .read(&sst_file_path(
                "legacy_donor",
                donor_file.file_id(),
                PathType::Bare,
            ))
            .await
            .unwrap()
            .to_bytes();
        let donor_parquet = ParquetRecordBatchReaderBuilder::try_new(donor_bytes)
            .unwrap()
            .metadata()
            .clone();
        let legacy_meta = engine.get_metadata(legacy_region).await.unwrap();
        engine
            .cache_manager()
            .put_parquet_meta_data(legacy_file_id, donor_parquet, Some(legacy_meta))
            .await;

        assert_eq!(
            engine
                .scan_bounds(legacy_region, &retained_req)
                .await
                .unwrap()
                .bounds,
            None
        );
        assert_eq!(
            engine
                .scan_bounds(legacy_region, &pruned_req)
                .await
                .unwrap()
                .bounds,
            Some(RegionScanBounds {
                max_rows: 0,
                scan_cost_bytes: 0,
            })
        );
    }

    // Row 11: Stale manifest time OR primary-key bounds contradicted by resident footer -> Hot `None`
    {
        let target_region = RegionId::new(200, 5);
        let target_create = create_dense_matrix_request("stale_target", true);
        let target_schema = rows_schema(&target_create);
        engine
            .handle_request(target_region, RegionRequest::Create(target_create))
            .await
            .unwrap();
        // Target SST: 10 rows with `host = 'b'`, `ts in [10, 19] ms`
        let target_rows: Vec<Row> = (10..20_i64)
            .map(|ts| {
                row(vec![
                    ValueData::StringValue("b".to_string()),
                    ValueData::StringValue("s0".to_string()),
                    ValueData::F64Value(1.0),
                    ValueData::I64Value(200),
                    ValueData::TimestampMillisecondValue(ts),
                ])
            })
            .collect();
        put_rows(
            &engine,
            target_region,
            Rows {
                schema: target_schema.clone(),
                rows: target_rows,
            },
        )
        .await;
        flush_region(&engine, target_region, None).await;
        let orig_file = region_file_metas(&engine, target_region).remove(0);
        wait_for_decoded_footer(&engine, orig_file.file_id()).await;
        let target_meta = engine.get_metadata(target_region).await.unwrap();

        // Donor 1: wider time `[0, 19] ms` (10 rows) -> contradicts manifest `[10, 19] ms`
        let time_donor = RegionId::new(200, 6);
        engine
            .handle_request(
                time_donor,
                RegionRequest::Create(create_dense_matrix_request("stale_time_donor", true)),
            )
            .await
            .unwrap();
        put_rows(
            &engine,
            time_donor,
            Rows {
                schema: target_schema.clone(),
                rows: (0..10_i64)
                    .map(|i| {
                        row(vec![
                            ValueData::StringValue("b".to_string()),
                            ValueData::StringValue("s0".to_string()),
                            ValueData::F64Value(1.0),
                            ValueData::I64Value(200),
                            ValueData::TimestampMillisecondValue(i * 2),
                        ])
                    })
                    .collect(),
            },
        )
        .await;
        flush_region(&engine, time_donor, None).await;
        let td_file = region_file_metas(&engine, time_donor).remove(0);
        let td_bytes = env
            .get_object_store()
            .unwrap()
            .read(&sst_file_path(
                "stale_time_donor",
                td_file.file_id(),
                PathType::Bare,
            ))
            .await
            .unwrap()
            .to_bytes();
        let td_parquet = ParquetRecordBatchReaderBuilder::try_new(td_bytes)
            .unwrap()
            .metadata()
            .clone();
        engine
            .cache_manager()
            .put_parquet_meta_data(orig_file.file_id(), td_parquet, Some(target_meta.clone()))
            .await;
        assert_eq!(
            engine
                .scan_bounds(target_region, &RegionScanBoundsRequest::default())
                .await
                .unwrap()
                .bounds,
            None,
            "resident footer time bounds wider than manifest must return None"
        );

        // Donor 2: same time `[10, 19] ms` & 10 rows, but wider PK (`host = 'z'`) -> contradicts manifest PK `'b'..'b'`
        let pk_donor = RegionId::new(200, 7);
        engine
            .handle_request(
                pk_donor,
                RegionRequest::Create(create_dense_matrix_request("stale_pk_donor", true)),
            )
            .await
            .unwrap();
        put_rows(
            &engine,
            pk_donor,
            Rows {
                schema: target_schema,
                rows: (10..20_i64)
                    .map(|ts| {
                        row(vec![
                            ValueData::StringValue("z".to_string()),
                            ValueData::StringValue("s0".to_string()),
                            ValueData::F64Value(1.0),
                            ValueData::I64Value(200),
                            ValueData::TimestampMillisecondValue(ts),
                        ])
                    })
                    .collect(),
            },
        )
        .await;
        flush_region(&engine, pk_donor, None).await;
        let pd_file = region_file_metas(&engine, pk_donor).remove(0);
        let pd_bytes = env
            .get_object_store()
            .unwrap()
            .read(&sst_file_path(
                "stale_pk_donor",
                pd_file.file_id(),
                PathType::Bare,
            ))
            .await
            .unwrap()
            .to_bytes();
        let pd_parquet = ParquetRecordBatchReaderBuilder::try_new(pd_bytes)
            .unwrap()
            .metadata()
            .clone();
        engine
            .cache_manager()
            .put_parquet_meta_data(orig_file.file_id(), pd_parquet, Some(target_meta))
            .await;
        assert_eq!(
            engine
                .scan_bounds(target_region, &RegionScanBoundsRequest::default())
                .await
                .unwrap()
                .bounds,
            None,
            "resident footer PK bounds wider than manifest must return None even without PK filter"
        );
    }

    engine.stop().await.unwrap();
}

#[rstest::rstest]
#[case::unordered("1000000", 1)]
#[case::separate_parts("1", 4)]
#[tokio::test]
async fn test_scan_bounds_column_binding_validation_and_multipart_bulk_budget(
    #[case] encode_bytes_threshold: &str,
    #[case] num_ranges: usize,
) {
    let mut env = TestEnv::new().await;
    let engine = env
        .create_engine(MitoConfig {
            experimental_metadata_aggr: false,
            schedule_compaction_after_edit: false,
            ..Default::default()
        })
        .await;

    let region_id = RegionId::new(300, 1);
    let create = CreateRequestBuilder::new()
        .insert_option("append_mode", "true")
        .insert_option("max_row_group_row_count", "3")
        .insert_option("memtable.type", "bulk")
        .insert_option("memtable.bulk.merge_threshold", "16")
        .insert_option(
            "memtable.bulk.encode_bytes_threshold",
            encode_bytes_threshold,
        )
        .build();
    let schema = rows_schema(&create);
    engine
        .handle_request(region_id, RegionRequest::Create(create))
        .await
        .unwrap();

    let rows: Vec<Row> = (0..10_i64)
        .map(|ts| {
            row(vec![
                ValueData::StringValue(format!("k{ts}")),
                ValueData::F64Value(ts as f64),
                ValueData::TimestampMillisecondValue(ts),
            ])
        })
        .collect();
    put_rows(&engine, region_id, Rows { schema, rows }).await;
    flush_region(&engine, region_id, None).await;
    let file = region_file_metas(&engine, region_id).remove(0);
    wait_for_decoded_footer(&engine, file.file_id()).await;

    let meta = engine.get_metadata(region_id).await.unwrap();
    let tag_col = meta.column_by_name("tag_0").unwrap();

    // Valid Dictionary(UInt32, Utf8) binding on Utf8 tag column succeeds.
    let valid_dict_binding = ExpectedScanColumn {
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
    };
    assert_eq!(
        engine
            .scan_bounds(
                region_id,
                &RegionScanBoundsRequest {
                    expected_columns: vec![valid_dict_binding.clone()],
                    ..Default::default()
                },
            )
            .await
            .unwrap()
            .bounds
            .map(|b| b.max_rows),
        Some(10)
    );

    // ColumnId mismatch (e.g. drop + re-add column under a new ColumnId) returns None.
    let mut wrong_id = valid_dict_binding;
    wrong_id.binding.column_id += 999;
    assert_eq!(
        engine
            .scan_bounds(
                region_id,
                &RegionScanBoundsRequest {
                    expected_columns: vec![wrong_id],
                    ..Default::default()
                },
            )
            .await
            .unwrap()
            .bounds,
        None
    );

    // Expired deadline returns None immediately with 0 consumed units.
    assert_eq!(
        engine
            .scan_bounds(
                region_id,
                &RegionScanBoundsRequest {
                    deadline: Some(Instant::now() - Duration::from_millis(1)),
                    ..Default::default()
                },
            )
            .await
            .unwrap(),
        RegionScanBoundsOutcome {
            bounds: None,
            consumed_work_units: 0,
            first_key_range: None,
        }
    );

    // ALTER TABLE ADD COLUMN does not break scan_bounds when expected_columns binds the new ColumnId.
    engine
        .handle_request(
            region_id,
            RegionRequest::Alter(RegionAlterRequest {
                kind: AlterKind::AddColumns {
                    columns: vec![AddColumn {
                        column_metadata: ColumnMetadata {
                            column_schema: ColumnSchema::new(
                                "extra_field",
                                ConcreteDataType::int64_datatype(),
                                true,
                            ),
                            semantic_type: SemanticType::Field,
                            column_id: 99,
                        },
                        location: None,
                    }],
                },
            }),
        )
        .await
        .unwrap();

    // Four writes outside the query window can share a single unordered range.
    let arrow_schema = Arc::new(Schema::new(vec![
        Field::new("tag_0", ArrowDataType::Utf8, true),
        Field::new("field_0", ArrowDataType::Float64, true),
        Field::new(
            "ts",
            ArrowDataType::Timestamp(ArrowTimeUnit::Millisecond, None),
            false,
        ),
    ]));
    for part_idx in 0..4_i64 {
        let base = 1000 + part_idx * 100;
        let payload = DfRecordBatch::try_new(
            arrow_schema.clone(),
            vec![
                Arc::new(StringArray::from_iter_values(["k0", "k1"])) as ArrayRef,
                Arc::new(Float64Array::from_iter_values([1.0, 2.0])) as ArrayRef,
                Arc::new(TimestampMillisecondArray::from_iter_values([
                    base,
                    base + 1,
                ])) as ArrayRef,
            ],
        )
        .unwrap();
        let (schema_flight, batch_flight) = encode_to_flight_data(payload.clone());
        engine
            .handle_request(
                region_id,
                RegionRequest::BulkInserts(RegionBulkInsertsRequest {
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
                }),
            )
            .await
            .unwrap();
    }

    let region = engine.get_region(region_id).unwrap();
    let memtables = region.version().memtables.list_memtables();
    assert_eq!(memtables.len(), 1);
    assert_eq!(memtables[0].stats().num_ranges, num_ranges);

    // Charge the ranges returned by stats() even for a disjoint memtable.
    // One unit lets us inspect the memtable but not proceed to the SST.
    assert_eq!(
        engine
            .scan_bounds(
                region_id,
                &RegionScanBoundsRequest {
                    filters: vec![col("ts").gt_eq(ts_ms(0)).and(col("ts").lt(ts_ms(10)))],
                    max_work_units: Some(1),
                    ..Default::default()
                },
            )
            .await
            .unwrap(),
        RegionScanBoundsOutcome {
            bounds: None,
            consumed_work_units: 1 + num_ranges,
            first_key_range: None,
        }
    );

    // One memtable, its reported ranges, one SST and four cached row groups.
    let budget = 1 + num_ranges + 1 + 4;
    assert_eq!(
        engine
            .scan_bounds(
                region_id,
                &RegionScanBoundsRequest {
                    filters: vec![col("ts").gt_eq(ts_ms(0)).and(col("ts").lt(ts_ms(10)))],
                    max_work_units: Some(budget),
                    ..Default::default()
                },
            )
            .await
            .unwrap(),
        RegionScanBoundsOutcome {
            bounds: Some(RegionScanBounds {
                max_rows: 10,
                scan_cost_bytes: file.file_size,
            }),
            consumed_work_units: budget,
            first_key_range: None,
        }
    );

    engine.stop().await.unwrap();
}

fn expected_column(column: &ColumnMetadata) -> ExpectedScanColumn {
    ExpectedScanColumn {
        name: column.column_schema.name.clone(),
        binding: ScanColumnBinding {
            column_id: column.column_id,
            semantic_type: column.semantic_type,
        },
        data_type: column.column_schema.data_type.as_arrow_type(),
        is_nullable: column.column_schema.is_nullable(),
    }
}

fn first_key_hint(outcome: RegionScanBoundsOutcome) -> Option<(ScalarValue, ScalarValue)> {
    outcome
        .first_key_range
        .map(|FirstKeyRange { min, max }| (min, max))
}

fn first_key_hint_rows(hosts: [&str; 2], ts_base: i64) -> Vec<Row> {
    hosts
        .iter()
        .enumerate()
        .map(|(idx, host)| {
            row(vec![
                ValueData::StringValue((*host).to_string()),
                ValueData::StringValue(format!("s{idx}")),
                ValueData::F64Value(idx as f64),
                ValueData::TimestampMillisecondValue(ts_base + idx as i64),
            ])
        })
        .collect()
}

fn utf8(text: &str) -> ScalarValue {
    ScalarValue::Utf8(Some(text.to_string()))
}

#[tokio::test]
async fn test_scan_bounds_first_key_range_hint() {
    let parquet_reads = Arc::new(AtomicUsize::new(0));
    let observed = parquet_reads.clone();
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

    let region_id = RegionId::new(400, 1);
    let mut create = CreateRequestBuilder::new()
        .table_dir("first_key_hint")
        .tag_num(2)
        .field_num(1)
        .insert_option("append_mode", "true")
        .build();
    create.column_metadatas[0].column_schema.name = "host".to_string();
    create.column_metadatas[1].column_schema.name = "sub".to_string();
    let schema = rows_schema(&create);
    engine
        .handle_request(region_id, RegionRequest::Create(create))
        .await
        .unwrap();

    // SST 1 holds `host` in [b, d] during [0, 4) ms and SST 2 holds [a, c] during
    // [100, 104) ms, so no single SST covers the aggregate `host` range.
    put_rows(
        &engine,
        region_id,
        Rows {
            schema: schema.clone(),
            rows: first_key_hint_rows(["b", "d"], 0),
        },
    )
    .await;
    flush_region(&engine, region_id, None).await;
    put_rows(
        &engine,
        region_id,
        Rows {
            schema,
            rows: first_key_hint_rows(["a", "c"], 100),
        },
    )
    .await;
    flush_region(&engine, region_id, None).await;

    let files = region_file_metas(&engine, region_id);
    assert_eq!(files.len(), 2);
    for file in &files {
        wait_for_decoded_footer(&engine, file.file_id()).await;
    }
    let all_rows = RegionScanBounds {
        max_rows: 4,
        scan_cost_bytes: files.iter().map(|file| file.file_size).sum(),
    };

    let meta = engine.get_metadata(region_id).await.unwrap();
    let host = meta.column_by_name("host").unwrap();
    let sub = meta.column_by_name("sub").unwrap();
    let host_column = expected_column(host);
    let hint_request = |filters: Vec<Expr>| RegionScanBoundsRequest {
        expected_columns: vec![host_column.clone()],
        filters,
        first_key_column_id: Some(host.column_id),
        ..Default::default()
    };

    // The hint stays off unless the request names the first key column.
    let off = engine
        .scan_bounds(
            region_id,
            &RegionScanBoundsRequest {
                expected_columns: vec![host_column.clone()],
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(off.bounds, Some(all_rows));
    assert_eq!(first_key_hint(off), None);

    // Overlapping SST key ranges aggregate into one hint.
    let all = engine
        .scan_bounds(region_id, &hint_request(vec![]))
        .await
        .unwrap();
    assert_eq!(all.bounds, Some(all_rows));
    let full_units = all.consumed_work_units;
    assert_eq!(first_key_hint(all), Some((utf8("a"), utf8("d"))));

    // Charging the hint work never decides the bound: one unit short keeps the
    // bound and drops only the hint.
    let short = engine
        .scan_bounds(
            region_id,
            &RegionScanBoundsRequest {
                max_work_units: Some(full_units - 1),
                ..hint_request(vec![])
            },
        )
        .await
        .unwrap();
    assert_eq!(short.bounds, Some(all_rows));
    assert_eq!(first_key_hint(short), None);

    // Endpoints come from the manifest, so a cold cache keeps the hint without
    // decoding any footer.
    for file in &files {
        engine
            .cache_manager()
            .remove_parquet_meta_data(file.file_id())
            .await;
        assert!(
            engine
                .cache_manager()
                .get_parquet_meta_data_from_mem_cache(file.file_id())
                .await
                .is_none()
        );
    }
    parquet_reads.store(0, Ordering::Relaxed);
    let cold = engine
        .scan_bounds(region_id, &hint_request(vec![]))
        .await
        .unwrap();
    assert_eq!(
        parquet_reads.load(Ordering::Relaxed),
        0,
        "the hint must not read a footer"
    );
    assert_eq!(cold.bounds, Some(all_rows));
    assert_eq!(first_key_hint(cold), Some((utf8("a"), utf8("d"))));

    // Time pruning keeps the hint to the SSTs it selects.
    let early = engine
        .scan_bounds(
            region_id,
            &hint_request(vec![col("ts").gt_eq(ts_ms(0)).and(col("ts").lt(ts_ms(50)))]),
        )
        .await
        .unwrap();
    assert_eq!(early.bounds.map(|bounds| bounds.max_rows), Some(2));
    assert_eq!(first_key_hint(early), Some((utf8("b"), utf8("d"))));

    let late = engine
        .scan_bounds(
            region_id,
            &hint_request(vec![
                col("ts").gt_eq(ts_ms(100)).and(col("ts").lt(ts_ms(200))),
            ]),
        )
        .await
        .unwrap();
    assert_eq!(late.bounds.map(|bounds| bounds.max_rows), Some(2));
    assert_eq!(first_key_hint(late), Some((utf8("a"), utf8("c"))));

    let pruned_all = engine
        .scan_bounds(region_id, &hint_request(vec![col("ts").gt_eq(ts_ms(1000))]))
        .await
        .unwrap();
    assert_eq!(
        pruned_all.bounds,
        Some(RegionScanBounds {
            max_rows: 0,
            scan_cost_bytes: 0,
        })
    );
    assert_eq!(first_key_hint(pruned_all), None);

    // The first key must be one of the columns the request binds.
    let unbound = engine
        .scan_bounds(
            region_id,
            &RegionScanBoundsRequest {
                first_key_column_id: Some(host.column_id),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(unbound.bounds, Some(all_rows));
    assert_eq!(first_key_hint(unbound), None);

    // A later primary key column is not the first key.
    let later_key = engine
        .scan_bounds(
            region_id,
            &RegionScanBoundsRequest {
                expected_columns: vec![host_column.clone(), expected_column(sub)],
                first_key_column_id: Some(sub.column_id),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(later_key.bounds, Some(all_rows));
    assert_eq!(first_key_hint(later_key), None);

    // An unknown column id stays without a hint.
    let unknown = engine
        .scan_bounds(
            region_id,
            &RegionScanBoundsRequest {
                expected_columns: vec![host_column.clone()],
                first_key_column_id: Some(host.column_id + 1000),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(unknown.bounds, Some(all_rows));
    assert_eq!(first_key_hint(unknown), None);

    engine.stop().await.unwrap();
}

#[tokio::test]
async fn test_scan_bounds_first_key_range_hint_limits_key_types() {
    let mut env = TestEnv::new().await;
    let engine = env
        .create_engine(MitoConfig {
            experimental_metadata_aggr: false,
            schedule_compaction_after_edit: false,
            ..Default::default()
        })
        .await;

    // A float first key is outside the hint's key types.
    let float_region = RegionId::new(401, 1);
    let mut float_create = CreateRequestBuilder::new()
        .table_dir("float_first_key")
        .tag_num(1)
        .field_num(1)
        .insert_option("append_mode", "true")
        .build();
    float_create.column_metadatas[0].column_schema =
        ColumnSchema::new("host", ConcreteDataType::float64_datatype(), true);
    let float_schema = rows_schema(&float_create);
    engine
        .handle_request(float_region, RegionRequest::Create(float_create))
        .await
        .unwrap();
    put_rows(
        &engine,
        float_region,
        Rows {
            schema: float_schema,
            rows: (0..3_i64)
                .map(|i| {
                    row(vec![
                        ValueData::F64Value(i as f64),
                        ValueData::F64Value(i as f64),
                        ValueData::TimestampMillisecondValue(i),
                    ])
                })
                .collect(),
        },
    )
    .await;
    flush_region(&engine, float_region, None).await;
    for file in region_file_metas(&engine, float_region) {
        wait_for_decoded_footer(&engine, file.file_id()).await;
    }
    let float_meta = engine.get_metadata(float_region).await.unwrap();
    let float_host = float_meta.column_by_name("host").unwrap();
    let float_out = engine
        .scan_bounds(
            float_region,
            &RegionScanBoundsRequest {
                expected_columns: vec![expected_column(float_host)],
                first_key_column_id: Some(float_host.column_id),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(float_out.bounds.map(|bounds| bounds.max_rows), Some(3));
    assert_eq!(first_key_hint(float_out), None);

    // A string first key wider than 256 bytes stays without an endpoint hint.
    let long_region = RegionId::new(401, 2);
    let mut long_create = CreateRequestBuilder::new()
        .table_dir("long_first_key")
        .tag_num(1)
        .field_num(1)
        .insert_option("append_mode", "true")
        .build();
    long_create.column_metadatas[0].column_schema.name = "host".to_string();
    let long_schema = rows_schema(&long_create);
    engine
        .handle_request(long_region, RegionRequest::Create(long_create))
        .await
        .unwrap();
    put_rows(
        &engine,
        long_region,
        Rows {
            schema: long_schema,
            rows: vec![
                row(vec![
                    ValueData::StringValue(format!("a{}", "x".repeat(400))),
                    ValueData::F64Value(1.0),
                    ValueData::TimestampMillisecondValue(1),
                ]),
                row(vec![
                    ValueData::StringValue(format!("b{}", "y".repeat(400))),
                    ValueData::F64Value(2.0),
                    ValueData::TimestampMillisecondValue(2),
                ]),
            ],
        },
    )
    .await;
    flush_region(&engine, long_region, None).await;
    for file in region_file_metas(&engine, long_region) {
        wait_for_decoded_footer(&engine, file.file_id()).await;
    }
    let long_meta = engine.get_metadata(long_region).await.unwrap();
    let long_host = long_meta.column_by_name("host").unwrap();
    let long_out = engine
        .scan_bounds(
            long_region,
            &RegionScanBoundsRequest {
                expected_columns: vec![expected_column(long_host)],
                first_key_column_id: Some(long_host.column_id),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(long_out.bounds.map(|bounds| bounds.max_rows), Some(2));
    assert_eq!(first_key_hint(long_out), None);

    engine.stop().await.unwrap();
}

/// Appends a nullable tag with a default, so keys written before the ALTER are a
/// strict prefix of the region's current dense schema.
async fn append_tag_with_default(
    engine: &MitoEngine,
    region_id: RegionId,
    name: &str,
    column_id: u32,
) {
    engine
        .handle_request(
            region_id,
            RegionRequest::Alter(RegionAlterRequest {
                kind: AlterKind::AddColumns {
                    columns: vec![AddColumn {
                        column_metadata: ColumnMetadata {
                            column_schema: ColumnSchema::new(
                                name,
                                ConcreteDataType::string_datatype(),
                                true,
                            )
                            .with_default_constraint(Some(ColumnDefaultConstraint::Value(
                                Value::from("z"),
                            )))
                            .unwrap(),
                            semantic_type: SemanticType::Tag,
                            column_id,
                        },
                        location: None,
                    }],
                },
            }),
        )
        .await
        .unwrap();
}

/// Returns the row bound and first-key hint for `column_name` as the first key.
async fn scan_bounds_hint(
    engine: &MitoEngine,
    region_id: RegionId,
    column_name: &str,
) -> (Option<u64>, Option<(ScalarValue, ScalarValue)>) {
    let meta = engine.get_metadata(region_id).await.unwrap();
    let column = meta.column_by_name(column_name).unwrap();
    let outcome = engine
        .scan_bounds(
            region_id,
            &RegionScanBoundsRequest {
                expected_columns: vec![expected_column(column)],
                first_key_column_id: Some(column.column_id),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    (
        outcome.bounds.map(|bounds| bounds.max_rows),
        outcome
            .first_key_range
            .map(|FirstKeyRange { min, max }| (min, max)),
    )
}

#[tokio::test]
async fn test_scan_bounds_first_key_range_hint_appended_and_overlong_keys() {
    let mut env = TestEnv::new().await;
    let engine = env
        .create_engine(MitoConfig {
            experimental_metadata_aggr: false,
            schedule_compaction_after_edit: false,
            ..Default::default()
        })
        .await;

    // A long composite payload after the first key must neither break the hint
    // nor make the fold rebuild or copy the whole key once a column is appended.
    let region = RegionId::new(402, 1);
    let mut create = CreateRequestBuilder::new()
        .table_dir("appended_composite_key")
        .tag_num(2)
        .field_num(1)
        .insert_option("append_mode", "true")
        .build();
    create.column_metadatas[0].column_schema.name = "host".to_string();
    create.column_metadatas[1].column_schema.name = "sub".to_string();
    let schema = rows_schema(&create);
    engine
        .handle_request(region, RegionRequest::Create(create))
        .await
        .unwrap();
    put_rows(
        &engine,
        region,
        Rows {
            schema,
            rows: vec![
                row(vec![
                    ValueData::StringValue("a".to_string()),
                    ValueData::StringValue("x".repeat(400)),
                    ValueData::F64Value(1.0),
                    ValueData::TimestampMillisecondValue(1),
                ]),
                row(vec![
                    ValueData::StringValue("b".to_string()),
                    ValueData::StringValue("y".repeat(400)),
                    ValueData::F64Value(2.0),
                    ValueData::TimestampMillisecondValue(2),
                ]),
            ],
        },
    )
    .await;
    flush_region(&engine, region, None).await;
    append_tag_with_default(&engine, region, "extra", 99).await;
    assert_eq!(
        scan_bounds_hint(&engine, region, "host").await,
        (Some(2), Some((utf8("a"), utf8("b"))))
    );

    // Exactly 256 UTF-8 bytes is a legal hint end even after an appended column.
    let boundary_region = RegionId::new(402, 2);
    let mut boundary_create = CreateRequestBuilder::new()
        .table_dir("boundary_first_key")
        .tag_num(1)
        .field_num(1)
        .insert_option("append_mode", "true")
        .build();
    boundary_create.column_metadatas[0].column_schema.name = "host".to_string();
    let boundary_schema = rows_schema(&boundary_create);
    engine
        .handle_request(boundary_region, RegionRequest::Create(boundary_create))
        .await
        .unwrap();
    let boundary_low = format!("a{}", "x".repeat(255));
    let boundary_high = format!("b{}", "y".repeat(255));
    assert_eq!((boundary_low.len(), boundary_high.len()), (256, 256));
    put_rows(
        &engine,
        boundary_region,
        Rows {
            schema: boundary_schema,
            rows: vec![
                row(vec![
                    ValueData::StringValue(boundary_low.clone()),
                    ValueData::F64Value(1.0),
                    ValueData::TimestampMillisecondValue(1),
                ]),
                row(vec![
                    ValueData::StringValue(boundary_high.clone()),
                    ValueData::F64Value(2.0),
                    ValueData::TimestampMillisecondValue(2),
                ]),
            ],
        },
    )
    .await;
    flush_region(&engine, boundary_region, None).await;
    append_tag_with_default(&engine, boundary_region, "extra", 99).await;
    assert_eq!(
        scan_bounds_hint(&engine, boundary_region, "host").await,
        (Some(2), Some((utf8(&boundary_low), utf8(&boundary_high))))
    );

    // One byte past the logical limit is overlong: the hint is dropped before
    // the endpoint is copied or decoded, even with an appended column.
    let overlong_region = RegionId::new(402, 3);
    let mut overlong_create = CreateRequestBuilder::new()
        .table_dir("overlong_first_key")
        .tag_num(1)
        .field_num(1)
        .insert_option("append_mode", "true")
        .build();
    overlong_create.column_metadatas[0].column_schema.name = "host".to_string();
    let overlong_schema = rows_schema(&overlong_create);
    engine
        .handle_request(overlong_region, RegionRequest::Create(overlong_create))
        .await
        .unwrap();
    put_rows(
        &engine,
        overlong_region,
        Rows {
            schema: overlong_schema,
            rows: vec![
                row(vec![
                    ValueData::StringValue(format!("a{}", "x".repeat(256))),
                    ValueData::F64Value(1.0),
                    ValueData::TimestampMillisecondValue(1),
                ]),
                row(vec![
                    ValueData::StringValue(format!("b{}", "y".repeat(256))),
                    ValueData::F64Value(2.0),
                    ValueData::TimestampMillisecondValue(2),
                ]),
            ],
        },
    )
    .await;
    flush_region(&engine, overlong_region, None).await;
    append_tag_with_default(&engine, overlong_region, "extra", 99).await;
    assert_eq!(
        scan_bounds_hint(&engine, overlong_region, "host").await,
        (Some(2), None)
    );

    engine.stop().await.unwrap();
}

#[cfg(feature = "enterprise")]
#[tokio::test]
async fn test_scan_bounds_returns_none_with_extension_range_provider() {
    use common_base::Plugins;

    use crate::extension::{
        BoxedExtensionRangeProvider, ExtensionRangeProvider, ExtensionRangeProviderFactory,
    };
    use crate::region::MitoRegionRef;
    use crate::sst::file_ref::FileReferenceManager;
    use crate::test_util::{
        LogStoreImpl, mock_schema_metadata_manager, noop_partition_expr_fetcher,
    };

    struct DummyExtensionProvider;
    impl ExtensionRangeProvider for DummyExtensionProvider {}

    struct DummyExtensionFactory;
    impl ExtensionRangeProviderFactory for DummyExtensionFactory {
        fn create_extension_range_provider(
            &self,
            _region: MitoRegionRef,
        ) -> BoxedExtensionRangeProvider {
            Box::new(DummyExtensionProvider)
        }
    }

    let mut env = TestEnv::new().await;
    let first_engine = env.create_engine(MitoConfig::default()).await;
    first_engine.stop().await.unwrap();

    let data_home = env.data_home().display().to_string();
    let object_store_manager = env.get_object_store_manager().unwrap();
    let (schema_metadata_manager, _) = mock_schema_metadata_manager();
    let file_ref_manager = Arc::new(FileReferenceManager::new(None));
    let partition_expr_fetcher = noop_partition_expr_fetcher();
    let engine = match env.log_store.as_ref().unwrap().clone() {
        LogStoreImpl::RaftEngine(log_store) => MitoEngineBuilder::new(
            &data_home,
            MitoConfig::default(),
            log_store,
            object_store_manager,
            schema_metadata_manager,
            file_ref_manager,
            partition_expr_fetcher,
            Plugins::new(),
        )
        .with_extension_range_provider_factory(Some(Box::new(DummyExtensionFactory)))
        .try_build()
        .await
        .unwrap(),
        LogStoreImpl::Kafka(log_store) => MitoEngineBuilder::new(
            &data_home,
            MitoConfig::default(),
            log_store,
            object_store_manager,
            schema_metadata_manager,
            file_ref_manager,
            partition_expr_fetcher,
            Plugins::new(),
        )
        .with_extension_range_provider_factory(Some(Box::new(DummyExtensionFactory)))
        .try_build()
        .await
        .unwrap(),
    };

    let region_id = RegionId::new(901, 1);
    let create = CreateRequestBuilder::new()
        .table_dir("ext_range_guard")
        .insert_option("append_mode", "true")
        .build();
    let schema = rows_schema(&create);
    engine
        .handle_request(region_id, RegionRequest::Create(create))
        .await
        .unwrap();

    // Row 4: Empty local sources with ExtensionRangeProvider configured -> None (blocks false (0, 0)).
    assert_eq!(
        engine
            .scan_bounds(region_id, &RegionScanBoundsRequest::default())
            .await
            .unwrap()
            .bounds,
        None
    );

    put_rows(
        &engine,
        region_id,
        Rows {
            schema,
            rows: vec![row(vec![
                ValueData::StringValue("a".to_string()),
                ValueData::F64Value(1.0),
                ValueData::TimestampMillisecondValue(100),
            ])],
        },
    )
    .await;
    flush_region(&engine, region_id, Some(10)).await;

    let outcome = engine
        .scan_bounds(region_id, &RegionScanBoundsRequest::default())
        .await
        .unwrap();
    assert_eq!(outcome.bounds, None);

    engine.stop().await.unwrap();
}
