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

use api::v1::Rows;
use common_recordbatch::RecordBatches;
use datafusion_common::ScalarValue;
use datafusion_expr::expr::Expr;
use datafusion_expr::{col, lit};
use store_api::region_engine::RegionEngine;
use store_api::region_request::RegionRequest;
use store_api::storage::{RegionId, ScanRequest};

use crate::config::MitoConfig;
use crate::test_util::batch_util::sort_batches_and_print;
use crate::test_util::{
    CreateRequestBuilder, TestEnv, build_delete_rows, build_rows, delete_rows, delete_rows_schema,
    flush_region, put_rows, rows_schema,
};

async fn check_prune_row_groups(exprs: Vec<Expr>, expected: &str, flat_format: bool) {
    let mut env = TestEnv::new().await;
    let engine = env
        .create_engine(MitoConfig {
            default_flat_format: flat_format,
            ..Default::default()
        })
        .await;

    let region_id = RegionId::new(1, 1);
    let request = CreateRequestBuilder::new().build();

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
            rows: build_rows(0, 15),
        },
    )
    .await;
    flush_region(&engine, region_id, Some(5)).await;

    let stream = engine
        .scan_to_stream(
            region_id,
            ScanRequest {
                filters: exprs,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let batches = RecordBatches::try_collect(stream).await.unwrap();
    assert_eq!(expected, batches.pretty_print().unwrap());
}

#[tokio::test]
async fn test_read_parquet_stats() {
    test_read_parquet_stats_with_format(false).await;
    test_read_parquet_stats_with_format(true).await;
}

async fn test_read_parquet_stats_with_format(flat_format: bool) {
    common_telemetry::init_default_ut_logging();

    check_prune_row_groups(
        vec![
            datafusion_expr::col("ts").gt(lit(ScalarValue::TimestampMillisecond(Some(4000), None))),
        ],
        "\
+-------+---------+---------------------+
| tag_0 | field_0 | ts                  |
+-------+---------+---------------------+
| 10    | 10.0    | 1970-01-01T00:00:10 |
| 11    | 11.0    | 1970-01-01T00:00:11 |
| 12    | 12.0    | 1970-01-01T00:00:12 |
| 13    | 13.0    | 1970-01-01T00:00:13 |
| 14    | 14.0    | 1970-01-01T00:00:14 |
| 5     | 5.0     | 1970-01-01T00:00:05 |
| 6     | 6.0     | 1970-01-01T00:00:06 |
| 7     | 7.0     | 1970-01-01T00:00:07 |
| 8     | 8.0     | 1970-01-01T00:00:08 |
| 9     | 9.0     | 1970-01-01T00:00:09 |
+-------+---------+---------------------+",
        flat_format,
    )
    .await;
}

#[tokio::test]
async fn test_prune_tag() {
    test_prune_tag_with_format(false).await;
    test_prune_tag_with_format(true).await;
}

async fn test_prune_tag_with_format(flat_format: bool) {
    // prune result: only row group 1&2
    check_prune_row_groups(
        vec![datafusion_expr::col("tag_0").gt(lit(ScalarValue::Utf8(Some("4".to_string()))))],
        "\
+-------+---------+---------------------+
| tag_0 | field_0 | ts                  |
+-------+---------+---------------------+
| 5     | 5.0     | 1970-01-01T00:00:05 |
| 6     | 6.0     | 1970-01-01T00:00:06 |
| 7     | 7.0     | 1970-01-01T00:00:07 |
| 8     | 8.0     | 1970-01-01T00:00:08 |
| 9     | 9.0     | 1970-01-01T00:00:09 |
+-------+---------+---------------------+",
        flat_format,
    )
    .await;
}

#[tokio::test]
async fn test_prune_tag_and_field() {
    test_prune_tag_and_field_with_format(false).await;
    test_prune_tag_and_field_with_format(true).await;
}

async fn test_prune_tag_and_field_with_format(flat_format: bool) {
    common_telemetry::init_default_ut_logging();
    check_prune_row_groups(
        vec![
            col("tag_0").gt(lit(ScalarValue::Utf8(Some("4".to_string())))),
            col("field_0").lt(lit(8.0)),
        ],
        "\
+-------+---------+---------------------+
| tag_0 | field_0 | ts                  |
+-------+---------+---------------------+
| 5     | 5.0     | 1970-01-01T00:00:05 |
| 6     | 6.0     | 1970-01-01T00:00:06 |
| 7     | 7.0     | 1970-01-01T00:00:07 |
+-------+---------+---------------------+",
        flat_format,
    )
    .await;
}

/// Creates a time range `[start_sec, end_sec)`
fn time_range_expr(start_sec: i64, end_sec: i64) -> Expr {
    col("ts")
        .gt_eq(lit(ScalarValue::TimestampMillisecond(
            Some(start_sec * 1000),
            None,
        )))
        .and(col("ts").lt(lit(ScalarValue::TimestampMillisecond(
            Some(end_sec * 1000),
            None,
        ))))
}

#[tokio::test]
async fn test_prune_memtable() {
    test_prune_memtable_with_format(false).await;
    test_prune_memtable_with_format(true).await;
}

async fn test_prune_memtable_with_format(flat_format: bool) {
    let mut env = TestEnv::new().await;
    let engine = env
        .create_engine(MitoConfig {
            default_flat_format: flat_format,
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
        .handle_request(region_id, RegionRequest::Create(request))
        .await
        .unwrap();

    // 5 ~ 10 in SST
    put_rows(
        &engine,
        region_id,
        Rows {
            schema: column_schemas.clone(),
            rows: build_rows(5, 10),
        },
    )
    .await;
    flush_region(&engine, region_id, Some(5)).await;

    // 20 ~ 30 in memtable
    put_rows(
        &engine,
        region_id,
        Rows {
            schema: column_schemas.clone(),
            rows: build_rows(20, 30),
        },
    )
    .await;

    let stream = engine
        .scan_to_stream(
            region_id,
            ScanRequest {
                filters: vec![time_range_expr(0, 20)],
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let batches = RecordBatches::try_collect(stream).await.unwrap();
    let expected = "\
+-------+---------+---------------------+
| tag_0 | field_0 | ts                  |
+-------+---------+---------------------+
| 5     | 5.0     | 1970-01-01T00:00:05 |
| 6     | 6.0     | 1970-01-01T00:00:06 |
| 7     | 7.0     | 1970-01-01T00:00:07 |
| 8     | 8.0     | 1970-01-01T00:00:08 |
| 9     | 9.0     | 1970-01-01T00:00:09 |
+-------+---------+---------------------+";
    assert_eq!(expected, batches.pretty_print().unwrap());
}

#[tokio::test]
async fn test_prune_memtable_complex_expr() {
    test_prune_memtable_complex_expr_with_format(false).await;
    test_prune_memtable_complex_expr_with_format(true).await;
}

async fn test_prune_memtable_complex_expr_with_format(flat_format: bool) {
    let mut env = TestEnv::new().await;
    let engine = env
        .create_engine(MitoConfig {
            default_flat_format: flat_format,
            ..Default::default()
        })
        .await;

    let region_id = RegionId::new(1, 1);
    let request = CreateRequestBuilder::new().build();

    let column_schemas = rows_schema(&request);

    engine
        .handle_request(region_id, RegionRequest::Create(request))
        .await
        .unwrap();
    // 0 ~ 10 in memtable
    put_rows(
        &engine,
        region_id,
        Rows {
            schema: column_schemas.clone(),
            rows: build_rows(0, 10),
        },
    )
    .await;

    // Both the compound time range and the tag predicate are evaluated during the scan.
    let filters = vec![time_range_expr(4, 7), col("tag_0").lt(lit("6"))];

    let stream = engine
        .scan_to_stream(
            region_id,
            ScanRequest {
                filters,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let batches = RecordBatches::try_collect(stream).await.unwrap();
    let expected = "\
+-------+---------+---------------------+
| tag_0 | field_0 | ts                  |
+-------+---------+---------------------+
| 4     | 4.0     | 1970-01-01T00:00:04 |
| 5     | 5.0     | 1970-01-01T00:00:05 |
+-------+---------+---------------------+";
    assert_eq!(expected, batches.pretty_print().unwrap());
}

#[tokio::test]
async fn test_mem_range_prune() {
    test_mem_range_prune_with_format(false).await;
    test_mem_range_prune_with_format(true).await;
}

async fn test_mem_range_prune_with_format(flat_format: bool) {
    let mut env = TestEnv::new().await;
    let engine = env
        .create_engine(MitoConfig {
            default_flat_format: flat_format,
            ..Default::default()
        })
        .await;

    let region_id = RegionId::new(1, 1);
    let request = CreateRequestBuilder::new().build();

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
            rows: build_rows(5, 8),
        },
    )
    .await;

    // Starts scan and gets the memtable time range.
    let stream = engine
        .scan_to_stream(region_id, ScanRequest::default())
        .await
        .unwrap();

    put_rows(
        &engine,
        region_id,
        Rows {
            schema: column_schemas.clone(),
            rows: build_rows(10, 12),
        },
    )
    .await;

    let batches = RecordBatches::try_collect(stream).await.unwrap();
    let expected = "\
+-------+---------+---------------------+
| tag_0 | field_0 | ts                  |
+-------+---------+---------------------+
| 5     | 5.0     | 1970-01-01T00:00:05 |
| 6     | 6.0     | 1970-01-01T00:00:06 |
| 7     | 7.0     | 1970-01-01T00:00:07 |
+-------+---------+---------------------+";
    assert_eq!(expected, batches.pretty_print().unwrap());
}

#[tokio::test]
async fn test_scan_filter_field_after_delete() {
    test_scan_filter_field_after_delete_with_format(false).await;
    test_scan_filter_field_after_delete_with_format(true).await;
}

async fn test_scan_filter_field_after_delete_with_format(flat_format: bool) {
    common_telemetry::init_default_ut_logging();

    let mut env = TestEnv::new().await;
    let engine = env
        .create_engine(MitoConfig {
            default_flat_format: flat_format,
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
    let request = CreateRequestBuilder::new()
        .insert_option("compaction.type", "twcs")
        .build();

    let column_schemas = rows_schema(&request);
    engine
        .handle_request(region_id, RegionRequest::Create(request.clone()))
        .await
        .unwrap();

    // put 1, 2, 3, 4 and flush
    put_rows(
        &engine,
        region_id,
        Rows {
            schema: column_schemas,
            rows: build_rows(1, 5),
        },
    )
    .await;
    flush_region(&engine, region_id, None).await;

    // delete 2, 3
    let delete_schemas = delete_rows_schema(&request);
    delete_rows(
        &engine,
        region_id,
        Rows {
            schema: delete_schemas,
            rows: build_delete_rows(2, 4),
        },
    )
    .await;

    // Scans and filters by a field value. The mito reader skips field filters under
    // `PreFilterMode::SkipFields` (DataFusion re-applies them above the engine), so
    // the returned batches still contain all non-deleted rows — the reader's job here
    // is only to ensure the delete op is honored.
    let request = ScanRequest {
        filters: vec![col("field_0").eq(lit(3.0f64))],
        ..Default::default()
    };
    let stream = engine
        .scan_to_stream(region_id, request.clone())
        .await
        .unwrap();
    let batches = RecordBatches::try_collect(stream).await.unwrap();
    let expected = "\
+-------+---------+---------------------+
| tag_0 | field_0 | ts                  |
+-------+---------+---------------------+
| 1     | 1.0     | 1970-01-01T00:00:01 |
| 4     | 4.0     | 1970-01-01T00:00:04 |
+-------+---------+---------------------+";
    assert_eq!(
        expected,
        sort_batches_and_print(&batches, &["tag_0", "field_0", "ts"])
    );

    // flush delete op
    flush_region(&engine, region_id, None).await;
    let stream = engine
        .scan_to_stream(region_id, request.clone())
        .await
        .unwrap();
    let batches = RecordBatches::try_collect(stream).await.unwrap();
    assert_eq!(
        expected,
        sort_batches_and_print(&batches, &["tag_0", "field_0", "ts"])
    );
}

/// Builds rows (tag_0, field_0, ts) with tag "a" and the given (timestamp in ms, value) pairs.
fn nan_rows(schema: Vec<api::v1::ColumnSchema>, values: &[(i64, f64)]) -> Rows {
    use api::v1::helper::row;
    use api::v1::value::ValueData;
    Rows {
        schema,
        rows: values
            .iter()
            .map(|(ts, v)| {
                row(vec![
                    ValueData::StringValue("a".to_string()),
                    ValueData::F64Value(*v),
                    ValueData::TimestampMillisecondValue(*ts),
                ])
            })
            .collect(),
    }
}

/// A negative NaN (sign bit set).
const NEG_NAN: f64 = f64::from_bits(0xfff8_0000_0000_0000);

/// Rows (1.0, NaN, -1.0), all in one row group. No ordinary value is above 2.
const POS_NAN_VALUES: &[(i64, f64)] = &[(1000, 1.0), (2000, f64::NAN), (3000, -1.0)];

/// Rows (1.0, -NaN, 3.0). The ordinary values are nonnegative, so only the
/// negative NaN can satisfy `field_0 < 0`.
const NEG_NAN_VALUES: &[(i64, f64)] = &[(1000, 1.0), (2000, NEG_NAN), (3000, 3.0)];

/// Rows (1.0, NaN, 1.0). Every ordinary value equals 1.0, so only the NaN
/// can satisfy `field_0 != 1.0`.
const NAN_NOT_EQ_VALUES: &[(i64, f64)] = &[(1000, 1.0), (2000, f64::NAN), (3000, 1.0)];

/// Rows without NaN, used as a control.
const NO_NAN_VALUES: &[(i64, f64)] = &[(1000, 1.0), (2000, 2.0), (3000, 3.0)];

const ALL_POS_NAN_ROWS: &str = "\
+-------+---------+---------------------+
| tag_0 | field_0 | ts                  |
+-------+---------+---------------------+
| a     | 1.0     | 1970-01-01T00:00:01 |
| a     | NaN     | 1970-01-01T00:00:02 |
| a     | -1.0    | 1970-01-01T00:00:03 |
+-------+---------+---------------------+";

const ALL_NEG_NAN_ROWS: &str = "\
+-------+---------+---------------------+
| tag_0 | field_0 | ts                  |
+-------+---------+---------------------+
| a     | 1.0     | 1970-01-01T00:00:01 |
| a     | NaN     | 1970-01-01T00:00:02 |
| a     | 3.0     | 1970-01-01T00:00:03 |
+-------+---------+---------------------+";

const ALL_NAN_NOT_EQ_ROWS: &str = "\
+-------+---------+---------------------+
| tag_0 | field_0 | ts                  |
+-------+---------+---------------------+
| a     | 1.0     | 1970-01-01T00:00:01 |
| a     | NaN     | 1970-01-01T00:00:02 |
| a     | 1.0     | 1970-01-01T00:00:03 |
+-------+---------+---------------------+";

const ALL_NO_NAN_ROWS: &str = "\
+-------+---------+---------------------+
| tag_0 | field_0 | ts                  |
+-------+---------+---------------------+
| a     | 1.0     | 1970-01-01T00:00:01 |
| a     | 2.0     | 1970-01-01T00:00:02 |
| a     | 3.0     | 1970-01-01T00:00:03 |
+-------+---------+---------------------+";

const NAN_ROW_2000: &str = "\
+-------+---------+---------------------+
| tag_0 | field_0 | ts                  |
+-------+---------+---------------------+
| a     | NaN     | 1970-01-01T00:00:02 |
+-------+---------+---------------------+";

const ROW_3_ONLY: &str = "\
+-------+---------+---------------------+
| tag_0 | field_0 | ts                  |
+-------+---------+---------------------+
| a     | 3.0     | 1970-01-01T00:00:03 |
+-------+---------+---------------------+";

const NO_ROWS: &str = "\
+-------+---------+----+
| tag_0 | field_0 | ts |
+-------+---------+----+
+-------+---------+----+";

async fn scan_filtered_sorted(
    engine: &crate::engine::MitoEngine,
    region_id: RegionId,
    filters: Vec<Expr>,
) -> String {
    let stream = engine
        .scan_to_stream(
            region_id,
            ScanRequest {
                filters,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let batches = RecordBatches::try_collect(stream).await.unwrap();
    sort_batches_and_print(&batches, &["ts"])
}

/// Writes `values` into a new region, flushes it if `flush` is set, and
/// returns the scan result with `filter`, sorted by timestamp.
///
/// Before the flush, rows in the memtable are returned unfiltered. After the
/// flush, the field filter both prunes row groups and filters the rows of kept
/// groups, so a kept group returns only its matching rows and a pruned group
/// returns none.
async fn nan_filter_result(
    values: &[(i64, f64)],
    filter: Expr,
    flush: bool,
    flat_format: bool,
) -> String {
    let mut env = TestEnv::new().await;
    let engine = env
        .create_engine(MitoConfig {
            default_flat_format: flat_format,
            ..Default::default()
        })
        .await;

    let region_id = RegionId::new(1, 1);
    let request = CreateRequestBuilder::new().build();
    let schema = rows_schema(&request);
    engine
        .handle_request(region_id, RegionRequest::Create(request))
        .await
        .unwrap();

    put_rows(&engine, region_id, nan_rows(schema, values)).await;
    if flush {
        flush_region(&engine, region_id, None).await;
    }
    scan_filtered_sorted(&engine, region_id, vec![filter]).await
}

/// NaN sorts above every other float, so a row group holding a NaN can match
/// `field_0 > 2` and `field_0 >= NaN` and must not be pruned (#10452).
/// Before the flush the memtable holds the rows unencoded and returns all of
/// them; after the flush a pruned row group would return none.
#[tokio::test]
async fn test_prune_float_field_with_nan() {
    for flat_format in [false, true] {
        for flush in [false, true] {
            let actual = nan_filter_result(
                POS_NAN_VALUES,
                col("field_0").gt(lit(2.0f64)),
                flush,
                flat_format,
            )
            .await;
            let expected = if flush {
                NAN_ROW_2000
            } else {
                ALL_POS_NAN_ROWS
            };
            assert_eq!(expected, actual, "gt: flush={flush} flat={flat_format}");

            let actual = nan_filter_result(
                POS_NAN_VALUES,
                col("field_0").gt_eq(lit(ScalarValue::Float64(Some(f64::NAN)))),
                flush,
                flat_format,
            )
            .await;
            let expected = if flush {
                NAN_ROW_2000
            } else {
                ALL_POS_NAN_ROWS
            };
            assert_eq!(
                expected, actual,
                "gt_eq nan: flush={flush} flat={flat_format}"
            );
        }
    }
}

/// `!=` must keep a row group whose ordinary values all equal the literal
/// when it also holds a NaN (#10452).
#[tokio::test]
async fn test_prune_float_field_with_nan_not_eq() {
    for flat_format in [false, true] {
        for flush in [false, true] {
            let actual = nan_filter_result(
                NAN_NOT_EQ_VALUES,
                col("field_0").not_eq(lit(1.0f64)),
                flush,
                flat_format,
            )
            .await;
            let expected = if flush {
                NAN_ROW_2000
            } else {
                ALL_NAN_NOT_EQ_ROWS
            };
            assert_eq!(expected, actual, "not_eq: flush={flush} flat={flat_format}");
        }
    }
}

/// Negative NaN sorts below every other float, so a row group holding one can
/// match `field_0 < 0` and must not be pruned (#10452).
#[tokio::test]
async fn test_prune_float_field_with_negative_nan() {
    for flat_format in [false, true] {
        for flush in [false, true] {
            let actual = nan_filter_result(
                NEG_NAN_VALUES,
                col("field_0").lt(lit(0.0f64)),
                flush,
                flat_format,
            )
            .await;
            let expected = if flush {
                NAN_ROW_2000
            } else {
                ALL_NEG_NAN_ROWS
            };
            assert_eq!(expected, actual, "lt: flush={flush} flat={flat_format}");
        }
    }
}

/// Control: a flushed row group without NaN is still pruned by float filters.
#[tokio::test]
async fn test_prune_float_field_without_nan_control() {
    for flat_format in [false, true] {
        for (filter, name) in [
            (col("field_0").gt(lit(3.0f64)), "gt"),
            (col("field_0").lt(lit(1.0f64)), "lt"),
            (col("field_0").eq(lit(5.0f64)), "eq"),
        ] {
            // The memtable does not prune on field filters.
            let actual = nan_filter_result(NO_NAN_VALUES, filter.clone(), false, flat_format).await;
            assert_eq!(
                ALL_NO_NAN_ROWS, actual,
                "control {name}: flush=false flat={flat_format}"
            );

            let actual = nan_filter_result(NO_NAN_VALUES, filter, true, flat_format).await;
            assert_eq!(
                NO_ROWS, actual,
                "control {name}: flush=true flat={flat_format}"
            );
        }

        // A group without NaN that can match is kept and returns all its rows.
        let actual = nan_filter_result(
            NO_NAN_VALUES,
            col("field_0").gt(lit(2.0f64)),
            true,
            flat_format,
        )
        .await;
        assert_eq!(
            ROW_3_ONLY, actual,
            "control kept: flush=true flat={flat_format}"
        );
    }
}

/// Number of rows each bulk insert writes. Parts smaller than the unordered
/// part threshold (1024 rows) are buffered instead of becoming parts.
const BULK_PART_ROWS: usize = 1024;

/// Inserts rows through the bulk (Arrow) write path.
async fn bulk_insert_nan_rows(
    engine: &crate::engine::MitoEngine,
    region_id: RegionId,
    rows: &[(i64, f64)],
) {
    use std::sync::Arc;

    use api::v1::ArrowIpc;
    use common_grpc::flight;
    use datatypes::arrow::array::{Float64Array, StringArray, TimestampMillisecondArray};
    use datatypes::arrow::datatypes::{DataType, Field, Schema, TimeUnit};
    use store_api::region_request::RegionBulkInsertsRequest;

    let schema = Arc::new(Schema::new(vec![
        Field::new("tag_0", DataType::Utf8, false),
        Field::new("field_0", DataType::Float64, true),
        Field::new(
            "ts",
            DataType::Timestamp(TimeUnit::Millisecond, None),
            false,
        ),
    ]));
    let payload = common_recordbatch::DfRecordBatch::try_new(
        schema,
        vec![
            Arc::new(StringArray::from(vec!["a"; rows.len()])),
            Arc::new(Float64Array::from(
                rows.iter().map(|(_, v)| *v).collect::<Vec<_>>(),
            )),
            Arc::new(TimestampMillisecondArray::from(
                rows.iter().map(|(ts, _)| *ts).collect::<Vec<_>>(),
            )),
        ],
    )
    .unwrap();
    let (schema, data_header, data) = flight::record_batch_to_ipc(payload.clone()).unwrap();
    engine
        .handle_request(
            region_id,
            RegionRequest::BulkInserts(RegionBulkInsertsRequest {
                skip_wal: false,
                region_id,
                payload,
                raw_data: ArrowIpc {
                    schema,
                    data_header,
                    payload: data,
                },
                partition_expr_version: None,
                aligned_schema_version: None,
            }),
        )
        .await
        .unwrap();
}

/// Counts the encoded (Parquet) ranges in the region's memtables.
fn encoded_memtable_ranges(engine: &crate::engine::MitoEngine, region_id: RegionId) -> usize {
    use crate::memtable::RangesOptions;

    let region = engine.get_region(region_id).unwrap();
    let version = region.version_control.current();
    version
        .version
        .memtables
        .list_memtables()
        .iter()
        .map(|memtable| {
            memtable
                .ranges(None, RangesOptions::default())
                .unwrap()
                .ranges
                .values()
                .filter(|range| range.encoded().is_some())
                .count()
        })
        .sum()
}

/// Pads `values` with filler rows of `filler` so the part has
/// [BULK_PART_ROWS] rows. Filler timestamps start at `filler_ts_start`.
fn bulk_part_rows(values: &[(i64, f64)], filler: f64, filler_ts_start: i64) -> Vec<(i64, f64)> {
    let mut rows = values.to_vec();
    for i in values.len()..BULK_PART_ROWS {
        rows.push((filler_ts_start + i as i64, filler));
    }
    rows
}

struct BulkScan {
    /// The scan result sorted by timestamp.
    printed: String,
    num_rows: usize,
    /// Whether a row with value NaN (either sign) was returned.
    has_nan: bool,
}

/// Writes `values` into a bulk memtable whose parts are merged and encoded in
/// memory, waits until the encoded part exists, optionally flushes, and scans
/// with `filter`.
async fn bulk_nan_filter_result(
    values: &[(i64, f64)],
    filler: f64,
    filter: Expr,
    flush: bool,
) -> BulkScan {
    let mut env = TestEnv::new().await;
    let engine = env
        .create_engine(MitoConfig {
            default_flat_format: true,
            ..Default::default()
        })
        .await;

    let region_id = RegionId::new(1, 1);
    // Two parts trigger a merge, and merged parts above the row threshold are encoded.
    let request = CreateRequestBuilder::new()
        .insert_option("memtable.type", "bulk")
        .insert_option("memtable.bulk.merge_threshold", "2")
        .insert_option("memtable.bulk.encode_row_threshold", "1")
        .build();
    engine
        .handle_request(region_id, RegionRequest::Create(request))
        .await
        .unwrap();

    bulk_insert_nan_rows(&engine, region_id, &bulk_part_rows(values, filler, 10_000)).await;
    bulk_insert_nan_rows(&engine, region_id, &bulk_part_rows(&[], filler, 100_000)).await;

    let mut encoded = 0;
    for _ in 0..300 {
        encoded = encoded_memtable_ranges(&engine, region_id);
        if encoded > 0 {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }
    assert!(
        encoded > 0,
        "bulk memtable parts were not encoded before the flush"
    );

    if flush {
        flush_region(&engine, region_id, None).await;
    }
    let stream = engine
        .scan_to_stream(
            region_id,
            ScanRequest {
                filters: vec![filter],
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let batches = RecordBatches::try_collect(stream).await.unwrap();
    let printed = sort_batches_and_print(&batches, &["ts"]);
    let num_rows = batches.iter().map(|b| b.num_rows()).sum();
    let has_nan = printed.contains("NaN");
    BulkScan {
        printed,
        num_rows,
        has_nan,
    }
}

/// Total rows written by [bulk_nan_filter_result].
const BULK_TOTAL_ROWS: usize = BULK_PART_ROWS * 2;

/// Encoded bulk memtable parts are pruned with the same row group statistics,
/// so the bug can show up before the flush too (#10452).
#[tokio::test]
async fn test_prune_bulk_part_float_field_with_nan() {
    for flush in [false, true] {
        let scan =
            bulk_nan_filter_result(POS_NAN_VALUES, 1.0, col("field_0").gt(lit(2.0f64)), flush)
                .await;
        assert!(
            scan.has_nan
                && (!flush || scan.num_rows > 0)
                && (flush || scan.num_rows == BULK_TOTAL_ROWS),
            "bulk gt: flush={flush} rows={} has_nan={}\n{}",
            scan.num_rows,
            scan.has_nan,
            scan.printed
        );

        let scan =
            bulk_nan_filter_result(NEG_NAN_VALUES, 1.0, col("field_0").lt(lit(0.0f64)), flush)
                .await;
        assert!(
            scan.has_nan
                && (!flush || scan.num_rows > 0)
                && (flush || scan.num_rows == BULK_TOTAL_ROWS),
            "bulk lt: flush={flush} rows={} has_nan={}\n{}",
            scan.num_rows,
            scan.has_nan,
            scan.printed
        );
    }

    // Control: an encoded part without NaN is pruned, before and after the flush.
    // Before the flush this also shows that the scan reads an encoded part.
    for flush in [false, true] {
        let scan =
            bulk_nan_filter_result(NO_NAN_VALUES, 1.0, col("field_0").gt(lit(3.0f64)), flush).await;
        assert_eq!(NO_ROWS, scan.printed, "bulk control gt: flush={flush}");
    }
}
