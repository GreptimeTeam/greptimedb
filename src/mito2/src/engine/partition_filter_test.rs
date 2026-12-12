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

//! Tests for partition expression filtering in SST readers.

use api::v1::Rows;
use api::v1::helper::row;
use api::v1::value::ValueData;
use common_recordbatch::RecordBatches;
use datafusion::physical_plan::metrics::ExecutionPlanMetricsSet;
use datatypes::arrow::array::AsArray;
use datatypes::prelude::ConcreteDataType;
use datatypes::schema::STRING_DICTIONARY_TYPE;
use datatypes::value::Value;
use futures::TryStreamExt;
use partition::expr::{Operand, col};
use partition::function::IcebergHash;
use store_api::region_engine::{RegionEngine, RemapManifestsRequest};
use store_api::region_request::{
    ApplyStagingManifestRequest, EnterStagingRequest, RegionFlushRequest, RegionRequest,
    StagingPartitionDirective,
};
use store_api::storage::{RegionId, ScanRequest};

use crate::config::MitoConfig;
use crate::engine::MitoEngine;
use crate::test_util::{
    CreateRequestBuilder, TestEnv, build_rows, flush_region, put_rows, rows_schema,
};

/// Helper to create a partition expression for testing.
/// Creates `col_name >= start AND col_name < end`.
fn range_expr_string(col_name: &str, start: f64, end: f64) -> String {
    col(col_name)
        .gt_eq(Value::Float64(start.into()))
        .and(col(col_name).lt(Value::Float64(end.into())))
        .as_json_str()
        .unwrap()
}

/// Ends staging the way repartition does, importing the region's own files.
async fn apply_staging(engine: &MitoEngine, region_id: RegionId, partition_expr: String) {
    let result = engine
        .remap_manifests(RemapManifestsRequest {
            validate_only: false,
            region_id,
            input_regions: vec![region_id],
            region_mapping: [(region_id, vec![region_id])].into_iter().collect(),
            new_partition_exprs: [(region_id, partition_expr.clone())].into_iter().collect(),
        })
        .await
        .unwrap();
    engine
        .handle_request(
            region_id,
            RegionRequest::ApplyStagingManifest(ApplyStagingManifestRequest {
                partition_expr,
                central_region_id: region_id,
                manifest_path: result.manifest_paths[&region_id].clone(),
            }),
        )
        .await
        .unwrap();
}

#[tokio::test]
async fn test_partition_filter_declines_dictionary_override()
-> Result<(), Box<dyn std::error::Error>> {
    let mut env = TestEnv::new().await;
    let engine = env.create_engine(MitoConfig::default()).await;
    let region_id = RegionId::new(1024, 0);
    let request = CreateRequestBuilder::new()
        .field_datatype(ConcreteDataType::string_datatype())
        .insert_option("append_mode", "true")
        .insert_option("sst_format", "flat")
        .partition_expr_json(Some(col("tag_0").eq(Value::from("tag")).as_json_str()?))
        .build();
    let schema = rows_schema(&request);
    engine
        .handle_request(region_id, RegionRequest::Create(request))
        .await?;
    let rows = (0..256)
        .map(|i| {
            row(vec![
                ValueData::StringValue("tag".into()),
                ValueData::StringValue(if i % 2 == 0 { "keep" } else { "drop" }.into()),
                ValueData::TimestampMillisecondValue(i),
            ])
        })
        .collect();
    put_rows(&engine, region_id, Rows { schema, rows }).await;
    flush_region(&engine, region_id, None).await;

    let scanner = engine
        .handle_query(region_id, ScanRequest::default())
        .await?;
    let id = scanner
        .metadata()
        .column_by_name("field_0")
        .ok_or("missing field_0")?
        .column_id;
    assert!(
        scanner
            .with_output_field_type(id, &STRING_DICTIONARY_TYPE)
            .is_some()
    );

    let expr = col("field_0").eq(Value::from("keep")).as_json_str()?;
    engine
        .handle_request(
            region_id,
            RegionRequest::EnterStaging(EnterStagingRequest {
                partition_directive: StagingPartitionDirective::UpdatePartitionExpr(expr.clone()),
            }),
        )
        .await?;
    apply_staging(&engine, region_id, expr).await;

    let scanner = engine
        .handle_query(region_id, ScanRequest::default())
        .await?;
    assert!(
        scanner
            .with_output_field_type(id, &STRING_DICTIONARY_TYPE)
            .is_none()
    );
    let batches: Vec<_> = scanner
        .scan_partition(&Default::default(), &ExecutionPlanMetricsSet::new(), 0)?
        .try_collect()
        .await?;
    let mut count = 0;
    for batch in batches {
        let field = batch
            .column_by_name("field_0")
            .ok_or("missing field_0")?
            .as_string::<i32>();
        assert!(field.iter().all(|v| v == Some("keep")));
        count += batch.num_rows();
    }
    assert_eq!(count, 128);
    Ok(())
}

#[tokio::test]
async fn test_partition_filter_basic() {
    test_partition_filter_basic_with_format(false).await;
    test_partition_filter_basic_with_format(true).await;
}

/// Test that partition filter correctly filters rows from SST.
///
/// This test:
/// 1. Creates a region with partition expr `tag_0 >= "0"` (covers all data)
/// 2. Writes data (tag_0 = "0"..="9") and flushes - SST has old partition expr
/// 3. Enters staging mode with partition expr `tag_0 >= "5"` (narrower)
/// 4. Writes more data in staging mode
/// 5. Exits staging mode - region now has new partition expr
/// 6. Scans all data - old SST data not matching new expr should be filtered
async fn test_partition_filter_basic_with_format(flat_format: bool) {
    common_telemetry::init_default_ut_logging();

    let mut env = TestEnv::new().await;
    let engine = env
        .create_engine(MitoConfig {
            default_flat_format: flat_format,
            ..Default::default()
        })
        .await;

    let region_id = RegionId::new(1024, 0);

    // Create region with initial partition expr: tag_0 >= "0" (covers all data)
    let initial_partition_expr = range_expr_string("field_0", 0., 99.);
    let request = CreateRequestBuilder::new()
        .partition_expr_json(Some(initial_partition_expr))
        .build();
    let column_schemas = rows_schema(&request);

    // Create region
    engine
        .handle_request(region_id, RegionRequest::Create(request))
        .await
        .unwrap();

    // Write initial data (tag_0 = "0".."4") and flush to SST
    // This SST will have partition_expr = "tag_0 >= 0"
    let rows_data = Rows {
        schema: column_schemas.clone(),
        rows: build_rows(0, 5),
    };
    put_rows(&engine, region_id, rows_data).await;

    engine
        .handle_request(
            region_id,
            RegionRequest::Flush(RegionFlushRequest::default()),
        )
        .await
        .unwrap();

    // Enter staging mode with narrower partition expr: tag_0 >= "5"
    // After staging, region will only accept data where tag_0 >= "5"
    let new_partition_expr = range_expr_string("field_0", 5., 99.);
    engine
        .handle_request(
            region_id,
            RegionRequest::EnterStaging(EnterStagingRequest {
                partition_directive: StagingPartitionDirective::UpdatePartitionExpr(
                    new_partition_expr.clone(),
                ),
            }),
        )
        .await
        .unwrap();

    // Write data in staging mode (tag_0 = "5".."11")
    let rows_data = Rows {
        schema: column_schemas.clone(),
        rows: build_rows(5, 11),
    };
    put_rows(&engine, region_id, rows_data).await;

    // Scan data in staging mode - rows written in staging stay readable in the memtable
    let projection = Some(vec![1]);
    let request = ScanRequest {
        projection,
        ..Default::default()
    };
    let scanner = engine.scanner(region_id, request).await.unwrap();
    let stream = scanner.scan().await.unwrap();
    let batches = RecordBatches::try_collect(stream).await.unwrap();
    let total_rows: usize = batches.iter().map(|rb| rb.num_rows()).sum();
    assert_eq!(
        total_rows, 11,
        "Should see 11 rows before exiting staging mode"
    );

    // Exit staging mode
    apply_staging(&engine, region_id, new_partition_expr).await;

    // Scan after exiting staging - the old SST (tag_0 = "0".."4") should have
    // rows filtered by partition expr (tag_0 >= "5"), which means none of them pass.
    // But the memtable rows (tag_0 = "5".."10") satisfy the partition expr.
    let projection = Some(vec![1]);
    let request = ScanRequest {
        projection,
        ..Default::default()
    };
    let scanner = engine.scanner(region_id, request).await.unwrap();
    let stream = scanner.scan().await.unwrap();
    let batches = RecordBatches::try_collect(stream).await.unwrap();
    let total_rows: usize = batches.iter().map(|rb| rb.num_rows()).sum();
    // After exit:
    // - Old SST (rows 0-4): partition expr is "tag_0 >= 5", so these are filtered out
    // - Memtable (rows 5-10): These satisfy partition expr, so they're visible
    assert_eq!(
        total_rows, 6,
        "Should see 6 rows after exiting staging (rows 5-10 from the memtable), flat_format: {}",
        flat_format
    );
}

#[tokio::test]
async fn test_partition_filter_iceberg_hash() {
    test_partition_filter_iceberg_hash_with_format(false).await;
    test_partition_filter_iceberg_hash_with_format(true).await;
}

/// Narrows a region to `iceberg_hash(tag_0) < 0` and checks rows flushed under
/// the old partition expr are filtered by the hash.
async fn test_partition_filter_iceberg_hash_with_format(flat_format: bool) {
    let mut env = TestEnv::new().await;
    let engine = env
        .create_engine(MitoConfig {
            default_flat_format: flat_format,
            ..Default::default()
        })
        .await;
    let region_id = RegionId::new(1024, 0);
    let request = CreateRequestBuilder::new()
        .partition_expr_json(Some(range_expr_string("field_0", 0., 99.)))
        .build();
    let column_schemas = rows_schema(&request);
    engine
        .handle_request(region_id, RegionRequest::Create(request))
        .await
        .unwrap();
    let flush = || async {
        engine
            .handle_request(
                region_id,
                RegionRequest::Flush(RegionFlushRequest::default()),
            )
            .await
            .unwrap();
    };
    put_rows(
        &engine,
        region_id,
        Rows {
            schema: column_schemas.clone(),
            rows: build_rows(0, 20),
        },
    )
    .await;
    flush().await;

    let in_partition = |i: &usize| {
        IcebergHash::evaluate_value(&Value::String(i.to_string().as_str().into())).unwrap()
            < Value::Int32(0)
    };
    let hash_expr = Operand::IcebergHash(IcebergHash::new("tag_0"))
        .lt(Value::Int32(0))
        .as_json_str()
        .unwrap();
    engine
        .handle_request(
            region_id,
            RegionRequest::EnterStaging(EnterStagingRequest {
                partition_directive: StagingPartitionDirective::UpdatePartitionExpr(
                    hash_expr.clone(),
                ),
            }),
        )
        .await
        .unwrap();
    put_rows(
        &engine,
        region_id,
        Rows {
            schema: column_schemas,
            rows: (20..40)
                .filter(in_partition)
                .flat_map(|i| build_rows(i, i + 1))
                .collect(),
        },
    )
    .await;
    apply_staging(&engine, region_id, hash_expr).await;

    let request = ScanRequest {
        projection: Some(vec![0]),
        ..Default::default()
    };
    let scanner = engine.scanner(region_id, request).await.unwrap();
    let batches = RecordBatches::try_collect(scanner.scan().await.unwrap())
        .await
        .unwrap();
    let mut actual = vec![];
    for batch in batches.iter() {
        let tags = datatypes::arrow::compute::cast(
            batch.column(0),
            &datatypes::arrow::datatypes::DataType::Utf8,
        )
        .unwrap();
        actual.extend(
            tags.as_string::<i32>()
                .iter()
                .map(|v| v.unwrap().to_string()),
        );
    }
    actual.sort();
    let mut expected = (0..40)
        .filter(in_partition)
        .map(|i| i.to_string())
        .collect::<Vec<_>>();
    expected.sort();
    // Rows flushed before staging fall on both sides of the hash bound.
    assert!((0..20).any(|i| in_partition(&i)) && !(0..20).all(|i| in_partition(&i)));
    assert_eq!(actual, expected, "flat_format: {flat_format}");
}
