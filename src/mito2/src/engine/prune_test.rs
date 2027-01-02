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

/// With an append-mode region, a column projected only under an `=` filter is
/// produced from the filter literal instead of being read. Values that compare
/// equal but differ, like `-0.0` and `0.0`, must still be read.
#[tokio::test]
async fn test_equality_filtered_projection_keeps_stored_values() {
    use api::v1::value::ValueData;
    use datatypes::arrow::array::{AsArray, Float64Array};
    use datatypes::prelude::ConcreteDataType;
    use datatypes::schema::ColumnSchema;

    let mut env = TestEnv::new().await;
    let engine = env.create_engine(MitoConfig::default()).await;
    let region_id = RegionId::new(1, 1);
    let mut request = CreateRequestBuilder::new()
        .field_num(2)
        .insert_option("append_mode", "true")
        .build();
    request.column_metadatas[1].column_schema =
        ColumnSchema::new("field_0", ConcreteDataType::string_datatype(), true);
    let schema = rows_schema(&request);
    engine
        .handle_request(region_id, RegionRequest::Create(request))
        .await
        .unwrap();

    let levels = [Some("ERROR"), Some("WARN"), Some("error"), None];
    let floats = [-0.0, 0.0, 1.0];
    let rows = (0..12)
        .map(|i| api::v1::Row {
            values: vec![
                api::v1::Value {
                    value_data: Some(ValueData::StringValue("t".to_string())),
                },
                api::v1::Value {
                    value_data: levels[i % levels.len()]
                        .map(|level| ValueData::StringValue(level.to_string())),
                },
                api::v1::Value {
                    value_data: Some(ValueData::F64Value(floats[i % floats.len()])),
                },
                api::v1::Value {
                    value_data: Some(ValueData::TimestampMillisecondValue(i as i64 * 1000)),
                },
            ],
        })
        .collect();
    put_rows(&engine, region_id, Rows { schema, rows }).await;
    flush_region(&engine, region_id, None).await;

    let scan = async |column: usize, filter: Expr| {
        let stream = engine
            .scan_to_stream(
                region_id,
                ScanRequest {
                    projection: Some(vec![column]),
                    filters: vec![filter],
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        RecordBatches::try_collect(stream).await.unwrap()
    };

    let batches = scan(1, col("field_0").eq(lit("ERROR"))).await;
    let levels: Vec<_> = batches
        .iter()
        .flat_map(|batch| {
            let column = datatypes::arrow::compute::cast(
                batch.column(0),
                &datatypes::arrow::datatypes::DataType::Utf8,
            )
            .unwrap();
            column
                .as_string::<i32>()
                .iter()
                .map(|level| level.map(str::to_string))
                .collect::<Vec<_>>()
        })
        .collect();
    assert_eq!(levels, vec![Some("ERROR".to_string()); 3]);

    let batches = scan(2, col("field_1").eq(lit(0.0_f64))).await;
    let mut signs: Vec<_> = batches
        .iter()
        .flat_map(|batch| {
            batch
                .column(0)
                .as_any()
                .downcast_ref::<Float64Array>()
                .unwrap()
                .iter()
                .map(|value| value.unwrap().is_sign_negative())
                .collect::<Vec<_>>()
        })
        .collect();
    signs.sort();
    assert_eq!(signs, [vec![false; 4], vec![true; 4]].concat());
}

/// After two fields swap names, an `=` filter names a column by the current
/// schema while the SST stores the other column under that name. The pinned
/// literal must not go to the SST column of the same name.
#[tokio::test]
async fn test_equality_filtered_projection_after_fields_swap_names() {
    use api::v1::value::ValueData;
    use datatypes::arrow::array::{Array, Int64Array};
    use datatypes::prelude::ConcreteDataType;
    use store_api::region_request::{AlterKind, RegionAlterRequest};

    let mut env = TestEnv::new().await;
    let engine = env.create_engine(MitoConfig::default()).await;
    let region_id = RegionId::new(1, 1);
    let request = CreateRequestBuilder::new()
        .field_num(2)
        .field_datatype(ConcreteDataType::int64_datatype())
        .insert_option("append_mode", "true")
        .build();
    let schema = rows_schema(&request);
    engine
        .handle_request(region_id, RegionRequest::Create(request))
        .await
        .unwrap();
    let rows = (0..12)
        .map(|i| api::v1::Row {
            values: vec![
                api::v1::Value {
                    value_data: Some(ValueData::StringValue("t".to_string())),
                },
                api::v1::Value {
                    value_data: Some(ValueData::I64Value(11)),
                },
                api::v1::Value {
                    value_data: Some(ValueData::I64Value(22)),
                },
                api::v1::Value {
                    value_data: Some(ValueData::TimestampMillisecondValue(i * 1000)),
                },
            ],
        })
        .collect();
    put_rows(&engine, region_id, Rows { schema, rows }).await;
    flush_region(&engine, region_id, None).await;

    let metadata = engine.get_region(region_id).unwrap().metadata();
    let mut columns = metadata.column_metadatas.clone();
    let [field_0, field_1] = [1, 2].map(|id| {
        columns
            .iter()
            .position(|column| column.column_id == id)
            .unwrap()
    });
    let name_0 = columns[field_0].column_schema.name.clone();
    columns[field_0].column_schema.name = columns[field_1].column_schema.name.clone();
    columns[field_1].column_schema.name = name_0;
    engine
        .handle_request(
            region_id,
            RegionRequest::Alter(RegionAlterRequest {
                kind: AlterKind::SyncColumns {
                    column_metadatas: columns,
                    primary_key: vec![],
                },
            }),
        )
        .await
        .unwrap();

    // field_1 is now column 1 (11), field_0 column 2 (22).
    let projection = [field_0, field_1].to_vec();
    let stream = engine
        .scan_to_stream(
            region_id,
            ScanRequest {
                projection: Some(projection),
                filters: vec![
                    col("field_1").eq(lit(11_i64)),
                    col("field_0").eq(lit(22_i64)),
                ],
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let batches = RecordBatches::try_collect(stream).await.unwrap();
    let mut rows = Vec::new();
    for batch in batches.iter() {
        let [first, second] = [0, 1].map(|index| {
            batch
                .column(index)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .clone()
        });
        rows.extend((0..first.len()).map(|row| (first.value(row), second.value(row))));
    }
    assert_eq!(rows, vec![(11, 22); 12]);
}
