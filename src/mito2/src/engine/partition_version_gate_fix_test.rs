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
use common_base::hash::partition_expr_version;
use common_error::ext::{BoxedError, ErrorExt, RetryHint};
use common_error::status_code::StatusCode;
use datatypes::value::Value;
use partition::expr::col;
use store_api::region_engine::RegionEngine;
use store_api::region_request::{
    EnterStagingRequest, RegionPutRequest, RegionRequest, StagingPartitionDirective,
};
use store_api::storage::RegionId;

use crate::config::MitoConfig;
use crate::error::Error;
use crate::test_util::{CreateRequestBuilder, TestEnv, build_rows, rows_schema};

/// Builds `col >= start AND col < end` over `field_0`.
fn range_expr_json(start: f64, end: f64) -> String {
    col("field_0")
        .gt_eq(Value::Float64(start.into()))
        .and(col("field_0").lt(Value::Float64(end.into())))
        .as_json_str()
        .unwrap()
}

fn put(rows: Rows, partition_expr_version: Option<u64>) -> RegionRequest {
    RegionRequest::Put(RegionPutRequest {
        skip_wal: false,
        rows,
        hint: None,
        partition_expr_version,
    })
}

fn assert_version_mismatch(err: BoxedError, expected: u64) {
    assert_eq!(StatusCode::InvalidArguments, err.status_code());
    assert_eq!(RetryHint::RetryAfterRouteRefresh, err.retry_hint());
    match err.into_inner().as_any().downcast_ref::<Error>() {
        Some(Error::PartitionExprVersionMismatch {
            request_version,
            expected_version,
            ..
        }) => {
            assert_eq!(&0, request_version);
            assert_eq!(&expected, expected_version);
        }
        other => panic!("expected a partition expr version mismatch, got {other:?}"),
    }
}

#[tokio::test]
async fn test_partitioned_region_rejects_absent_partition_expr_version() {
    common_telemetry::init_default_ut_logging();

    let mut env = TestEnv::new().await;
    let engine = env.create_engine(MitoConfig::default()).await;

    let region_id = RegionId::new(1024, 0);
    let expr = range_expr_json(5., 100.);
    let create = CreateRequestBuilder::new()
        .partition_expr_json(Some(expr.clone()))
        .build();
    let schema = rows_schema(&create);
    engine
        .handle_request(region_id, RegionRequest::Create(create))
        .await
        .unwrap();

    let expected = partition_expr_version(Some(expr.as_str()));
    assert_ne!(0, expected);
    assert_eq!(
        expected,
        engine
            .get_region(region_id)
            .unwrap()
            .expected_partition_expr_version()
    );

    let err = engine
        .handle_request(
            region_id,
            put(
                Rows {
                    schema: schema.clone(),
                    rows: build_rows(0, 3),
                },
                None,
            ),
        )
        .await
        .unwrap_err();
    assert_version_mismatch(err, expected);
}

#[tokio::test]
async fn test_unpartitioned_region_accepts_absent_partition_expr_version() {
    common_telemetry::init_default_ut_logging();

    let mut env = TestEnv::new().await;
    let engine = env.create_engine(MitoConfig::default()).await;

    let region_id = RegionId::new(1024, 0);
    let create = CreateRequestBuilder::new().build();
    let schema = rows_schema(&create);
    engine
        .handle_request(region_id, RegionRequest::Create(create))
        .await
        .unwrap();

    assert_eq!(
        0,
        engine
            .get_region(region_id)
            .unwrap()
            .expected_partition_expr_version()
    );

    let response = engine
        .handle_request(
            region_id,
            put(
                Rows {
                    schema,
                    rows: build_rows(0, 3),
                },
                None,
            ),
        )
        .await
        .unwrap();
    assert_eq!(3, response.affected_rows);
}

#[tokio::test]
async fn test_explicit_partition_expr_version_gates_partitioned_region() {
    common_telemetry::init_default_ut_logging();

    let mut env = TestEnv::new().await;
    let engine = env.create_engine(MitoConfig::default()).await;

    let region_id = RegionId::new(1024, 0);
    let expr = range_expr_json(5., 100.);
    let create = CreateRequestBuilder::new()
        .partition_expr_json(Some(expr.clone()))
        .build();
    let schema = rows_schema(&create);
    engine
        .handle_request(region_id, RegionRequest::Create(create))
        .await
        .unwrap();

    let expected = partition_expr_version(Some(expr.as_str()));
    let response = engine
        .handle_request(
            region_id,
            put(
                Rows {
                    schema: schema.clone(),
                    rows: build_rows(0, 3),
                },
                Some(expected),
            ),
        )
        .await
        .unwrap();
    assert_eq!(3, response.affected_rows);

    let stale = expected.wrapping_add(1);
    let err = engine
        .handle_request(
            region_id,
            put(
                Rows {
                    schema,
                    rows: build_rows(3, 6),
                },
                Some(stale),
            ),
        )
        .await
        .unwrap_err();
    assert_eq!(StatusCode::InvalidArguments, err.status_code());
    match err.into_inner().as_any().downcast_ref::<Error>() {
        Some(Error::PartitionExprVersionMismatch {
            request_version,
            expected_version,
            ..
        }) => {
            assert_eq!(&stale, request_version);
            assert_eq!(&expected, expected_version);
        }
        other => panic!("expected a partition expr version mismatch, got {other:?}"),
    }
}

#[tokio::test]
async fn test_staging_region_rejects_absent_partition_expr_version() {
    common_telemetry::init_default_ut_logging();

    let mut env = TestEnv::new().await;
    let engine = env.create_engine(MitoConfig::default()).await;

    let region_id = RegionId::new(1024, 0);
    let create = CreateRequestBuilder::new()
        .partition_expr_json(Some(range_expr_json(0., 100.)))
        .build();
    let schema = rows_schema(&create);
    engine
        .handle_request(region_id, RegionRequest::Create(create))
        .await
        .unwrap();

    let staged_expr = range_expr_json(0., 50.);
    engine
        .handle_request(
            region_id,
            RegionRequest::EnterStaging(EnterStagingRequest {
                partition_directive: StagingPartitionDirective::UpdatePartitionExpr(
                    staged_expr.clone(),
                ),
            }),
        )
        .await
        .unwrap();

    let expected = partition_expr_version(Some(staged_expr.as_str()));
    assert_ne!(0, expected);
    assert_eq!(
        expected,
        engine
            .get_region(region_id)
            .unwrap()
            .expected_partition_expr_version()
    );

    let err = engine
        .handle_request(
            region_id,
            put(
                Rows {
                    schema: schema.clone(),
                    rows: build_rows(0, 3),
                },
                None,
            ),
        )
        .await
        .unwrap_err();
    assert_version_mismatch(err, expected);

    let response = engine
        .handle_request(
            region_id,
            put(
                Rows {
                    schema,
                    rows: build_rows(3, 6),
                },
                Some(expected),
            ),
        )
        .await
        .unwrap();
    assert_eq!(3, response.affected_rows);
}
