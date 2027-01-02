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

//! Basic tests for mito engine.

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use api::v1::helper::row;
use api::v1::region::StrictWindow;
use api::v1::region::compact_request::Options;
use api::v1::value::ValueData;
use api::v1::{ArrowIpc, Rows, SemanticType};
use async_trait::async_trait;
use common_base::readable_size::ReadableSize;
use common_error::ext::ErrorExt;
use common_error::status_code::StatusCode;
use common_recordbatch::{DfRecordBatch, RecordBatches};
use common_test_util::flight::encode_to_flight_data;
use common_time::Timestamp;
use common_wal::options::WAL_OPTIONS_KEY;
use datafusion::datasource::empty::EmptyTable;
use datafusion::logical_expr::LogicalPlan;
use datafusion::prelude::SessionContext;
use datafusion_common::tree_node::{TreeNode, TreeNodeRecursion};
use datatypes::arrow::array::{
    ArrayRef, DictionaryArray, Float64Array, StringArray, TimestampMillisecondArray,
};
use datatypes::arrow::datatypes::{DataType, Field, Schema, TimeUnit, UInt32Type};
use datatypes::prelude::ConcreteDataType;
use datatypes::schema::ColumnSchema;
use futures::TryStreamExt;
use itertools::Itertools;
use parquet::basic::{Encoding, Type as PhysicalType};
use rstest::rstest;
use rstest_reuse::{self, apply};
use store_api::metadata::ColumnMetadata;
use store_api::region_request::{
    PathType, RegionBulkInsertsRequest, RegionCompactRequest, RegionCreateRequest,
    RegionDeleteRequest, RegionFlushRequest, RegionOpenRequest, RegionPutRequest,
    RegionRequirements,
};
use store_api::storage::RegionId;
use tokio::sync::Notify;

use super::*;
use crate::engine::listener::{CompactionListener, EventListener};
use crate::region::version::VersionControlData;
use crate::region_write_ctx::test_hooks::arm_bulk_install_barrier;
use crate::test_util::sst_util::new_sparse_primary_key;
use crate::test_util::{
    CreateRequestBuilder, LogStoreFactory, TestEnv, build_delete_rows_for_key, build_rows,
    build_rows_for_key, delete_rows, delete_rows_schema, flush_region, kafka_log_store_factory,
    multiple_log_store_factories, prepare_test_for_kafka_log_store, put_rows,
    raft_engine_log_store_factory, reopen_region, rows_schema, sparse_metric_create_request,
    sparse_metric_put,
};

#[tokio::test]
async fn test_engine_new_stop() {
    test_engine_new_stop_with_format(false).await;
    test_engine_new_stop_with_format(true).await;
}

async fn test_engine_new_stop_with_format(flat_format: bool) {
    let mut env = TestEnv::with_prefix("engine-stop").await;
    let engine = env
        .create_engine(MitoConfig {
            default_flat_format: flat_format,
            ..Default::default()
        })
        .await;

    let region_id = RegionId::new(1, 1);
    let request = CreateRequestBuilder::new().build();
    engine
        .handle_request(region_id, RegionRequest::Create(request))
        .await
        .unwrap();

    // Stop the engine to reject further requests.
    engine.stop().await.unwrap();
    assert!(!engine.is_region_exists(region_id));

    let request = CreateRequestBuilder::new().build();
    let err = engine
        .handle_request(RegionId::new(1, 2), RegionRequest::Create(request))
        .await
        .unwrap_err();
    assert!(
        matches!(err.status_code(), StatusCode::StorageUnavailable),
        "unexpected err: {err}"
    );
}

#[tokio::test]
async fn test_create_region_with_empty_requirements() {
    let mut env = TestEnv::with_prefix("create-empty-requirements").await;
    let engine = env.create_engine(MitoConfig::default()).await;

    let region_id = RegionId::new(1, 1);
    let mut request = CreateRequestBuilder::new().build();
    request.requirements = RegionRequirements::empty();

    engine
        .handle_request(region_id, RegionRequest::Create(request))
        .await
        .unwrap();

    assert!(engine.is_region_exists(region_id));
}

#[tokio::test]
async fn test_write_to_region() {
    test_write_to_region_with_format(false).await;
    test_write_to_region_with_format(true).await;
}

async fn test_write_to_region_with_format(flat_format: bool) {
    let mut env = TestEnv::with_prefix("write-to-region").await;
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

    let rows = Rows {
        schema: column_schemas,
        rows: build_rows(0, 42),
    };
    put_rows(&engine, region_id, rows).await;
    let region = engine.get_region(region_id).unwrap();
    assert!(region.region_stats.written_bytes.load(Ordering::Relaxed) > 0);
}

#[tokio::test]
async fn test_single_bulk_insert_counts_written_bytes() {
    let mut env = TestEnv::with_prefix("bulk-written-bytes").await;
    let engine = env.create_engine(MitoConfig::default()).await;
    let region_id = RegionId::new(1, 1);
    engine
        .handle_request(
            region_id,
            RegionRequest::Create(CreateRequestBuilder::new().build()),
        )
        .await
        .unwrap();

    engine
        .handle_request(
            region_id,
            RegionRequest::BulkInserts(build_bulk_insert_request(region_id, 3)),
        )
        .await
        .unwrap();
    let region = engine.get_region(region_id).unwrap();
    let decoded_bytes = region.version().memtables.decoded_bytes() as u64;
    assert!(decoded_bytes > 0);
    assert_eq!(
        region.region_stats.written_bytes.load(Ordering::Relaxed),
        decoded_bytes
    );
}

#[apply(multiple_log_store_factories)]
async fn test_region_replay(factory: Option<LogStoreFactory>) {
    test_region_replay_with_format(factory.clone(), false).await;
    test_region_replay_with_format(factory, true).await;
}

async fn test_region_replay_with_format(factory: Option<LogStoreFactory>, flat_format: bool) {
    use common_wal::options::{KafkaWalOptions, WalOptions};

    common_telemetry::init_default_ut_logging();
    let Some(factory) = factory else {
        return;
    };
    let mut env = TestEnv::with_prefix("region-replay")
        .await
        .with_log_store_factory(factory.clone());
    let engine = env
        .create_engine(MitoConfig {
            default_flat_format: flat_format,
            ..Default::default()
        })
        .await;

    let region_id = RegionId::new(1, 1);
    let topic = prepare_test_for_kafka_log_store(&factory).await;
    let request = CreateRequestBuilder::new()
        .kafka_topic(topic.clone())
        .build();

    let table_dir = request.table_dir.clone();

    let column_schemas = rows_schema(&request);
    engine
        .handle_request(region_id, RegionRequest::Create(request))
        .await
        .unwrap();

    let rows = Rows {
        schema: column_schemas.clone(),
        rows: build_rows(0, 20),
    };
    put_rows(&engine, region_id, rows).await;

    let rows = Rows {
        schema: column_schemas,
        rows: build_rows(20, 42),
    };
    put_rows(&engine, region_id, rows).await;

    let engine = env
        .reopen_engine(
            engine,
            MitoConfig {
                default_flat_format: flat_format,
                ..Default::default()
            },
        )
        .await;

    let mut options = HashMap::new();
    if let Some(topic) = &topic {
        options.insert(
            WAL_OPTIONS_KEY.to_string(),
            serde_json::to_string(&WalOptions::Kafka(KafkaWalOptions::new(topic.clone()))).unwrap(),
        );
    };

    let result = engine
        .handle_request(
            region_id,
            RegionRequest::Open(RegionOpenRequest {
                engine: String::new(),
                table_dir,
                path_type: store_api::region_request::PathType::Bare,
                options,
                skip_wal_replay: false,
                checkpoint: None,
                requirements: Default::default(),
            }),
        )
        .await
        .unwrap();
    assert_eq!(0, result.affected_rows);

    // The replay won't update the write bytes rate meter.
    let region = engine.get_region(region_id).unwrap();
    assert_eq!(region.region_stats.written_bytes.load(Ordering::Relaxed), 0);

    let request = ScanRequest::default();
    let stream = engine.scan_to_stream(region_id, request).await.unwrap();
    let batches = RecordBatches::try_collect(stream).await.unwrap();
    assert_eq!(42, batches.iter().map(|b| b.num_rows()).sum::<usize>());

    let region = engine.get_region(region_id).unwrap();
    let VersionControlData {
        committed_sequence,
        last_entry_id,
        ..
    } = region.version_control.current();

    assert_eq!(42, committed_sequence);
    assert_eq!(2, last_entry_id);

    engine.stop().await.unwrap();
}

#[tokio::test]
async fn test_write_query_region() {
    test_write_query_region_with_format(false).await;
    test_write_query_region_with_format(true).await;
}

async fn test_write_query_region_with_format(flat_format: bool) {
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

    let rows = Rows {
        schema: column_schemas,
        rows: build_rows(0, 3),
    };
    put_rows(&engine, region_id, rows).await;

    let request = ScanRequest::default();
    let stream = engine.scan_to_stream(region_id, request).await.unwrap();
    let batches = RecordBatches::try_collect(stream).await.unwrap();
    let expected = "\
+-------+---------+---------------------+
| tag_0 | field_0 | ts                  |
+-------+---------+---------------------+
| 0     | 0.0     | 1970-01-01T00:00:00 |
| 1     | 1.0     | 1970-01-01T00:00:01 |
| 2     | 2.0     | 1970-01-01T00:00:02 |
+-------+---------+---------------------+";
    assert_eq!(expected, batches.pretty_print().unwrap());
}

/// Builds rows with `tag_num` string tags, one float field and a timestamp
/// in second resolution, like [build_rows] but for various tag counts.
fn build_rows_with_tags(tag_num: usize, rows: &[(usize, i64)]) -> Vec<api::v1::Row> {
    rows.iter()
        .map(|&(value, ts)| {
            let mut values: Vec<ValueData> = (0..tag_num)
                .map(|_| ValueData::StringValue(value.to_string()))
                .collect();
            values.push(ValueData::F64Value(value as f64));
            values.push(ValueData::TimestampMillisecondValue(ts * 1000));
            row(values)
        })
        .collect()
}

#[tokio::test]
async fn test_flat_merge_with_various_schemas() {
    // Tables without tags: all rows share an empty primary key.
    let expected_no_tag = "\
+---------+---------------------+
| field_0 | ts                  |
+---------+---------------------+
| 0.0     | 1970-01-01T00:00:00 |
| 1.0     | 1970-01-01T00:00:01 |
| 2.0     | 1970-01-01T00:00:02 |
| 3.0     | 1970-01-01T00:00:03 |
+---------+---------------------+";
    flat_merge_schema_check(0, "flat-merge-no-tag", expected_no_tag).await;

    // Tables with multiple string tags: tag columns are dictionary-encoded
    // in the flat input schema of the merge reader.
    let expected_multi_tag = "\
+-------+-------+---------+---------------------+
| tag_0 | tag_1 | field_0 | ts                  |
+-------+-------+---------+---------------------+
| 0     | 0     | 0.0     | 1970-01-01T00:00:00 |
| 1     | 1     | 1.0     | 1970-01-01T00:00:01 |
| 2     | 2     | 2.0     | 1970-01-01T00:00:02 |
| 3     | 3     | 3.0     | 1970-01-01T00:00:03 |
+-------+-------+---------+---------------------+";
    flat_merge_schema_check(2, "flat-merge-multi-tag", expected_multi_tag).await;
}

/// Writes and flushes rows, then writes interleaved rows so a scan must merge
/// the SST with the memtable through the flat merge reader, and checks the
/// merged output.
async fn flat_merge_schema_check(tag_num: usize, prefix: &str, expected: &str) {
    let mut env = TestEnv::with_prefix(prefix).await;
    let engine = env
        .create_engine(MitoConfig {
            default_flat_format: true,
            ..Default::default()
        })
        .await;

    let region_id = RegionId::new(1, 1);
    let request = CreateRequestBuilder::new().tag_num(tag_num).build();

    let column_schemas = rows_schema(&request);
    engine
        .handle_request(region_id, RegionRequest::Create(request))
        .await
        .unwrap();

    // Writes rows with even timestamps and flushes them to an SST.
    let rows = Rows {
        schema: column_schemas.clone(),
        rows: build_rows_with_tags(tag_num, &[(0, 0), (2, 2)]),
    };
    put_rows(&engine, region_id, rows).await;
    flush_region(&engine, region_id, None).await;

    // Writes rows with odd timestamps; they stay in the memtable and
    // interleave with the SST rows when merged.
    let rows = Rows {
        schema: column_schemas,
        rows: build_rows_with_tags(tag_num, &[(1, 1), (3, 3)]),
    };
    put_rows(&engine, region_id, rows).await;

    let request = ScanRequest::default();
    let stream = engine.scan_to_stream(region_id, request).await.unwrap();
    let batches = RecordBatches::try_collect(stream).await.unwrap();
    assert_eq!(expected, batches.pretty_print().unwrap());
}

#[tokio::test]
async fn test_different_order() {
    test_different_order_with_format(false).await;
    test_different_order_with_format(true).await;
}

async fn test_different_order_with_format(flat_format: bool) {
    let mut env = TestEnv::new().await;
    let engine = env
        .create_engine(MitoConfig {
            default_flat_format: flat_format,
            ..Default::default()
        })
        .await;

    let region_id = RegionId::new(1, 1);
    let request = CreateRequestBuilder::new().tag_num(2).field_num(2).build();

    // tag_0, tag_1, field_0, field_1, ts,
    let mut column_schemas = rows_schema(&request);
    engine
        .handle_request(region_id, RegionRequest::Create(request))
        .await
        .unwrap();

    // Swap position of columns.
    column_schemas.swap(0, 3);
    column_schemas.swap(2, 4);

    // Now the schema is field_1, tag_1, ts, tag_0, field_0
    let rows = (0..3)
        .map(|i| {
            row(vec![
                ValueData::F64Value((i + 10) as f64),
                ValueData::StringValue(format!("b{i}")),
                ValueData::TimestampMillisecondValue(i as i64 * 1000),
                ValueData::StringValue(format!("a{i}")),
                ValueData::F64Value(i as f64),
            ])
        })
        .collect();
    let rows = Rows {
        schema: column_schemas,
        rows,
    };
    put_rows(&engine, region_id, rows).await;

    let request = ScanRequest::default();
    let stream = engine.scan_to_stream(region_id, request).await.unwrap();
    let batches = RecordBatches::try_collect(stream).await.unwrap();
    let expected = "\
+-------+-------+---------+---------+---------------------+
| tag_0 | tag_1 | field_0 | field_1 | ts                  |
+-------+-------+---------+---------+---------------------+
| a0    | b0    | 0.0     | 10.0    | 1970-01-01T00:00:00 |
| a1    | b1    | 1.0     | 11.0    | 1970-01-01T00:00:01 |
| a2    | b2    | 2.0     | 12.0    | 1970-01-01T00:00:02 |
+-------+-------+---------+---------+---------------------+";
    assert_eq!(expected, batches.pretty_print().unwrap());
}

#[tokio::test]
async fn test_different_order_and_type() {
    test_different_order_and_type_with_format(false).await;
    test_different_order_and_type_with_format(true).await;
}

async fn test_different_order_and_type_with_format(flat_format: bool) {
    let mut env = TestEnv::new().await;
    let engine = env
        .create_engine(MitoConfig {
            default_flat_format: flat_format,
            ..Default::default()
        })
        .await;

    let region_id = RegionId::new(1, 1);
    // tag_0, tag_1, field_0, field_1, ts,
    let mut request = CreateRequestBuilder::new().tag_num(2).field_num(2).build();
    // Change the field type of field_1.
    request.column_metadatas[3].column_schema.data_type = ConcreteDataType::string_datatype();

    let mut column_schemas = rows_schema(&request);
    engine
        .handle_request(region_id, RegionRequest::Create(request))
        .await
        .unwrap();

    // Swap position of columns.
    column_schemas.swap(2, 3);

    // Now the schema is tag_0, tag_1, field_1, field_0, ts
    let rows = (0..3)
        .map(|i| {
            row(vec![
                ValueData::StringValue(format!("a{i}")),
                ValueData::StringValue(format!("b{i}")),
                ValueData::StringValue((i + 10).to_string()),
                ValueData::F64Value(i as f64),
                ValueData::TimestampMillisecondValue(i as i64 * 1000),
            ])
        })
        .collect();
    let rows = Rows {
        schema: column_schemas,
        rows,
    };
    put_rows(&engine, region_id, rows).await;

    let request = ScanRequest::default();
    let stream = engine.scan_to_stream(region_id, request).await.unwrap();
    let batches = RecordBatches::try_collect(stream).await.unwrap();
    let expected = "\
+-------+-------+---------+---------+---------------------+
| tag_0 | tag_1 | field_0 | field_1 | ts                  |
+-------+-------+---------+---------+---------------------+
| a0    | b0    | 0.0     | 10      | 1970-01-01T00:00:00 |
| a1    | b1    | 1.0     | 11      | 1970-01-01T00:00:01 |
| a2    | b2    | 2.0     | 12      | 1970-01-01T00:00:02 |
+-------+-------+---------+---------+---------------------+";
    assert_eq!(expected, batches.pretty_print().unwrap());
}

#[tokio::test]
async fn test_put_delete() {
    test_put_delete_with_format(false).await;
    test_put_delete_with_format(true).await;
}

async fn test_put_delete_with_format(flat_format: bool) {
    common_telemetry::init_default_ut_logging();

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
    let delete_schema = delete_rows_schema(&request);
    engine
        .handle_request(region_id, RegionRequest::Create(request))
        .await
        .unwrap();

    let rows = Rows {
        schema: column_schemas.clone(),
        rows: build_rows_for_key("a", 0, 3, 0),
    };
    put_rows(&engine, region_id, rows).await;
    let rows = Rows {
        schema: column_schemas.clone(),
        rows: build_rows_for_key("b", 0, 3, 0),
    };
    put_rows(&engine, region_id, rows).await;
    // Delete (a, 2)
    let rows = Rows {
        schema: delete_schema.clone(),
        rows: build_delete_rows_for_key("a", 2, 3),
    };
    delete_rows(&engine, region_id, rows).await;
    // Delete (b, 0), (b, 1)
    let rows = Rows {
        schema: delete_schema,
        rows: build_delete_rows_for_key("b", 0, 2),
    };
    delete_rows(&engine, region_id, rows).await;

    let request = ScanRequest::default();
    let stream = engine.scan_to_stream(region_id, request).await.unwrap();
    let batches = RecordBatches::try_collect(stream).await.unwrap();
    let expected = "\
+-------+---------+---------------------+
| tag_0 | field_0 | ts                  |
+-------+---------+---------------------+
| a     | 0.0     | 1970-01-01T00:00:00 |
| a     | 1.0     | 1970-01-01T00:00:01 |
| b     | 2.0     | 1970-01-01T00:00:02 |
+-------+---------+---------------------+";
    assert_eq!(expected, batches.pretty_print().unwrap());
}

#[tokio::test]
async fn test_delete_not_null_fields() {
    test_delete_not_null_fields_with_format(false).await;
    test_delete_not_null_fields_with_format(true).await;
}

async fn test_delete_not_null_fields_with_format(flat_format: bool) {
    let mut env = TestEnv::new().await;
    let engine = env
        .create_engine(MitoConfig {
            default_flat_format: flat_format,
            ..Default::default()
        })
        .await;

    let region_id = RegionId::new(1, 1);
    let request = CreateRequestBuilder::new().all_not_null(true).build();
    let table_dir = request.table_dir.clone();

    let column_schemas = rows_schema(&request);
    let delete_schema = delete_rows_schema(&request);
    engine
        .handle_request(region_id, RegionRequest::Create(request))
        .await
        .unwrap();

    let rows = Rows {
        schema: column_schemas.clone(),
        rows: build_rows_for_key("a", 0, 4, 0),
    };
    put_rows(&engine, region_id, rows).await;
    // Delete (a, 2)
    let rows = Rows {
        schema: delete_schema.clone(),
        rows: build_delete_rows_for_key("a", 2, 3),
    };
    delete_rows(&engine, region_id, rows).await;

    let request = ScanRequest::default();
    let stream = engine.scan_to_stream(region_id, request).await.unwrap();
    let batches = RecordBatches::try_collect(stream).await.unwrap();
    let expected = "\
+-------+---------+---------------------+
| tag_0 | field_0 | ts                  |
+-------+---------+---------------------+
| a     | 0.0     | 1970-01-01T00:00:00 |
| a     | 1.0     | 1970-01-01T00:00:01 |
| a     | 3.0     | 1970-01-01T00:00:03 |
+-------+---------+---------------------+";
    assert_eq!(expected, batches.pretty_print().unwrap());

    // Reopen and scan again.
    reopen_region(&engine, region_id, table_dir, false, HashMap::new()).await;
    let request = ScanRequest::default();
    let stream = engine.scan_to_stream(region_id, request).await.unwrap();
    let batches = RecordBatches::try_collect(stream).await.unwrap();
    assert_eq!(expected, batches.pretty_print().unwrap());
}

#[tokio::test]
async fn test_put_overwrite() {
    test_put_overwrite_with_format(false).await;
    test_put_overwrite_with_format(true).await;
}

async fn test_put_overwrite_with_format(flat_format: bool) {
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

    let rows = Rows {
        schema: column_schemas.clone(),
        rows: build_rows_for_key("a", 0, 3, 0),
    };
    put_rows(&engine, region_id, rows).await;
    let rows = Rows {
        schema: column_schemas.clone(),
        rows: build_rows_for_key("b", 0, 3, 0),
    };
    put_rows(&engine, region_id, rows).await;
    // Put (a, 0) => 5.0, (a, 1) => 6.0
    let rows = Rows {
        schema: column_schemas.clone(),
        rows: build_rows_for_key("a", 0, 2, 5),
    };
    put_rows(&engine, region_id, rows).await;
    // Put (b, 0) => 3.0
    let rows = Rows {
        schema: column_schemas.clone(),
        rows: build_rows_for_key("b", 0, 1, 3),
    };
    put_rows(&engine, region_id, rows).await;
    // Put (b, 2) => 4.0
    let rows = Rows {
        schema: column_schemas,
        rows: build_rows_for_key("b", 2, 3, 4),
    };
    put_rows(&engine, region_id, rows).await;

    let request = ScanRequest::default();
    let stream = engine.scan_to_stream(region_id, request).await.unwrap();
    let batches = RecordBatches::try_collect(stream).await.unwrap();
    let expected = "\
+-------+---------+---------------------+
| tag_0 | field_0 | ts                  |
+-------+---------+---------------------+
| a     | 5.0     | 1970-01-01T00:00:00 |
| a     | 6.0     | 1970-01-01T00:00:01 |
| a     | 2.0     | 1970-01-01T00:00:02 |
| b     | 3.0     | 1970-01-01T00:00:00 |
| b     | 1.0     | 1970-01-01T00:00:01 |
| b     | 4.0     | 1970-01-01T00:00:02 |
+-------+---------+---------------------+";
    assert_eq!(expected, batches.pretty_print().unwrap());
}

#[tokio::test]
async fn test_absent_and_invalid_columns() {
    test_absent_and_invalid_columns_with_format(false).await;
    test_absent_and_invalid_columns_with_format(true).await;
}

async fn test_absent_and_invalid_columns_with_format(flat_format: bool) {
    let mut env = TestEnv::new().await;
    let engine = env
        .create_engine(MitoConfig {
            default_flat_format: flat_format,
            ..Default::default()
        })
        .await;

    let region_id = RegionId::new(1, 1);
    // tag_0, field_0, field_1, ts,
    let request = CreateRequestBuilder::new().field_num(2).build();

    let mut column_schemas = rows_schema(&request);
    engine
        .handle_request(region_id, RegionRequest::Create(request))
        .await
        .unwrap();

    // Change the type of field_1 in input.
    column_schemas[2].datatype = api::v1::ColumnDataType::String as i32;
    // Input tag_0, field_1 (invalid type string), ts
    column_schemas.remove(1);
    let rows = (0..3)
        .map(|i| {
            row(vec![
                ValueData::StringValue(format!("a{i}")),
                ValueData::StringValue(i.to_string()),
                ValueData::TimestampMillisecondValue(i as i64 * 1000),
            ])
        })
        .collect();
    let rows = Rows {
        schema: column_schemas,
        rows,
    };
    let err = engine
        .handle_request(
            region_id,
            RegionRequest::Put(RegionPutRequest {
                skip_wal: false,
                rows,
                hint: None,
                partition_expr_version: None,
            }),
        )
        .await
        .unwrap_err();
    assert_eq!(StatusCode::InvalidArguments, err.status_code());
}

#[tokio::test]
async fn test_sparse_put_rejects_null_time_index() {
    let mut env = TestEnv::new().await;
    let engine = env.create_engine(MitoConfig::default()).await;
    let region_id = RegionId::new(1, 1);
    engine
        .handle_request(
            region_id,
            RegionRequest::Create(sparse_metric_create_request("flat")),
        )
        .await
        .unwrap();
    let metadata = engine.get_region(region_id).unwrap().metadata();
    let key = new_sparse_primary_key(&["a"], &metadata, 10, 3);

    // A put with a null time index, in the second column or swapped with the field.
    let null_ts_put = |swap: bool| {
        let RegionRequest::Put(mut put) = sparse_metric_put(key.clone(), 0, Some(1.0)) else {
            unreachable!()
        };
        put.rows.rows[0].values[1].value_data = None;
        if swap {
            put.rows.schema.swap(1, 2);
            put.rows.rows[0].values.swap(1, 2);
        }
        put
    };
    for (swap, reason) in [
        (false, "column ts is not null but input has null"),
        (true, "time index column ts in the second column"),
    ] {
        let err = engine
            .handle_request(region_id, RegionRequest::Put(null_ts_put(swap)))
            .await
            .unwrap_err();
        assert_eq!(StatusCode::InvalidArguments, err.status_code());
        assert!(err.to_string().contains(reason), "{err}");
    }

    // A rejected put does not fail a valid one in the same worker batch.
    let RegionRequest::Put(valid) = sparse_metric_put(key.clone(), 0, Some(1.0)) else {
        unreachable!()
    };
    let mut responses = Arc::new(engine.clone())
        .handle_batch_put_requests(vec![(region_id, null_ts_put(false)), (region_id, valid)]);
    let (_, valid) = responses.pop().unwrap();
    let (_, rejected) = responses.pop().unwrap();
    assert_eq!(
        StatusCode::InvalidArguments,
        rejected.await.unwrap_err().status_code()
    );
    assert_eq!(1, valid.await.unwrap().affected_rows);

    // A null field is still accepted.
    engine
        .handle_request(region_id, sparse_metric_put(key, 0, None))
        .await
        .unwrap();
}

#[tokio::test]
async fn test_sparse_delete_rejects_invalid_time_index() {
    let mut env = TestEnv::new().await;
    let engine = env.create_engine(MitoConfig::default()).await;
    let region_id = RegionId::new(1, 1);
    engine
        .handle_request(
            region_id,
            RegionRequest::Create(sparse_metric_create_request("flat")),
        )
        .await
        .unwrap();
    let metadata = engine.get_region(region_id).unwrap().metadata();
    let key = new_sparse_primary_key(&["a"], &metadata, 10, 3);

    // A delete carries the encoded primary key and the time index.
    let RegionRequest::Put(put) = sparse_metric_put(key, 0, None) else {
        unreachable!()
    };
    // The encoded primary key stays first, as a sparse write must have it there.
    let mut misplaced_ts = put.rows.clone();
    misplaced_ts.schema.swap(1, 2);
    misplaced_ts.rows[0].values.swap(1, 2);
    let mut rows = put.rows;
    rows.schema.truncate(2);
    rows.rows[0].values.truncate(2);

    let mut null_ts = rows;
    null_ts.rows[0].values[1].value_data = None;
    for (rows, reason) in [
        (null_ts, "column ts is not null but input has null"),
        (misplaced_ts, "time index column ts in the second column"),
    ] {
        let err = engine
            .handle_request(
                region_id,
                RegionRequest::Delete(RegionDeleteRequest {
                    rows,
                    hint: put.hint,
                    partition_expr_version: None,
                }),
            )
            .await
            .unwrap_err();
        assert_eq!(StatusCode::InvalidArguments, err.status_code());
        assert!(err.to_string().contains(reason), "{err}");
    }
}

#[tokio::test]
async fn test_region_usage() {
    test_region_usage_with_format(false).await;
    test_region_usage_with_format(true).await;
}

async fn test_region_usage_with_format(flat_format: bool) {
    let mut env = TestEnv::with_prefix("region_usage").await;
    let engine = env
        .create_engine(MitoConfig {
            default_flat_format: flat_format,
            ..Default::default()
        })
        .await;

    let region_id = RegionId::new(1, 1);
    let request = CreateRequestBuilder::new().build();

    let column_schemas = rows_schema(&request);
    let delete_schema = delete_rows_schema(&request);
    engine
        .handle_request(region_id, RegionRequest::Create(request))
        .await
        .unwrap();
    // region is empty now, check manifest size
    let region = engine.get_region(region_id).unwrap();
    let region_stat = region.region_statistic();
    assert!(region_stat.manifest_size > 0);

    // put some rows
    let rows = Rows {
        schema: column_schemas.clone(),
        rows: build_rows_for_key("a", 0, 10, 0),
    };

    put_rows(&engine, region_id, rows).await;

    let region_stat = region.region_statistic();
    assert!(region_stat.wal_size > 0);
    assert_eq!(region_stat.num_rows, 10);

    // delete some rows
    let rows = Rows {
        schema: delete_schema.clone(),
        rows: build_delete_rows_for_key("a", 0, 3),
    };
    delete_rows(&engine, region_id, rows).await;

    let region_stat = region.region_statistic();
    assert!(region_stat.wal_size > 0);
    assert_eq!(region_stat.num_rows, 13);

    // flush region
    flush_region(&engine, region_id, None).await;

    let region_stat = region.region_statistic();
    assert!(region_stat.sst_size > 0);
    assert_eq!(region_stat.num_rows, 10);

    // region total usage
    // Some memtables may share items.
    assert!(region_stat.estimated_disk_size() > 3000);
}

#[tokio::test]
async fn test_heartbeat_storage_stats_snapshot() {
    let mut env = TestEnv::with_prefix("heartbeat-storage-stats-snapshot").await;
    let engine = env.create_engine(MitoConfig::default()).await;
    let region_id = RegionId::new(1, 1);
    let request = CreateRequestBuilder::new().build();
    let table_dir = request.table_dir.clone();
    let rows = Rows {
        schema: rows_schema(&request),
        rows: build_rows_for_key("a", 0, 10, 0),
    };
    engine
        .handle_request(region_id, RegionRequest::Create(request))
        .await
        .unwrap();
    assert!(engine.refresh_region_storage_stats_while(|| true));
    put_rows(&engine, region_id, rows).await;
    assert_eq!(engine.heartbeat_statistic(region_id).unwrap().num_rows, 0);
    assert!(engine.refresh_region_storage_stats_while(|| true));
    let before_flush = engine.heartbeat_statistic(region_id).unwrap();
    assert_eq!(before_flush.num_rows, 10);
    assert!(before_flush.memtable_size > 0);

    flush_region(&engine, region_id, None).await;
    let fresh = engine.region_statistic(region_id).unwrap();
    let cached = engine.heartbeat_statistic(region_id).unwrap();
    assert!(fresh.sst_num > 0);
    assert_eq!(cached.sst_num, 0);
    assert_eq!(cached.num_rows, fresh.num_rows);
    assert_eq!(cached.min_timestamp, fresh.min_timestamp);
    assert_eq!(cached.max_timestamp, fresh.max_timestamp);
    assert_eq!(cached.memtable_size, before_flush.memtable_size);
    assert_eq!(cached.wal_size, before_flush.wal_size);
    assert_eq!(cached.manifest, fresh.manifest);
    assert!(engine.refresh_region_storage_stats_while(|| true));
    assert_eq!(
        engine.heartbeat_statistic(region_id).unwrap().sst_num,
        fresh.sst_num
    );

    // A late refresh of the closed instance must not replace the reopened region's sample.
    let old_region = engine.find_region(region_id).unwrap();
    put_rows(
        &engine,
        region_id,
        Rows {
            schema: rows_schema(&CreateRequestBuilder::new().build()),
            rows: build_rows_for_key("b", 20, 30, 0),
        },
    )
    .await;
    // Keep the second batch in the WAL. Opening must seed the first report after replay.
    let before_close = engine.region_statistic(region_id).unwrap();
    assert_eq!(before_close.num_rows, fresh.num_rows + 10);
    reopen_region(&engine, region_id, table_dir, true, HashMap::new()).await;
    let recovered = engine.heartbeat_statistic(region_id).unwrap();
    let live = engine.region_statistic(region_id).unwrap();
    assert!(live.memtable_size > 0);
    assert_eq!(recovered.memtable_size, live.memtable_size);
    assert_eq!(recovered.sst_size, fresh.sst_size);
    assert_eq!(recovered.num_rows, before_close.num_rows);
    assert_eq!(recovered.min_timestamp, before_close.min_timestamp);
    assert_eq!(recovered.max_timestamp, before_close.max_timestamp);

    put_rows(
        &engine,
        region_id,
        Rows {
            schema: rows_schema(&CreateRequestBuilder::new().build()),
            rows: build_rows_for_key("c", 30, 40, 0),
        },
    )
    .await;
    assert!(engine.refresh_region_storage_stats_while(|| true));
    crate::region::MitoRegion::refresh_storage_stats(&Arc::downgrade(&old_region));
    assert_eq!(
        engine.heartbeat_statistic(region_id).unwrap().num_rows,
        recovered.num_rows + 10
    );
}

#[tokio::test]
async fn test_region_usage_time_range() {
    test_region_usage_time_range_with_format(false).await;
    test_region_usage_time_range_with_format(true).await;
}

async fn test_region_usage_time_range_with_format(flat_format: bool) {
    let mut env = TestEnv::with_prefix("region_usage_time_range").await;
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
    let region = engine.get_region(region_id).unwrap();

    // An empty region has nothing to bound.
    let region_stat = region.region_statistic();
    assert_eq!(region_stat.min_timestamp, None);
    assert_eq!(region_stat.max_timestamp, None);

    // Unflushed data lives only in the memtable, so the range must come from there.
    put_rows(
        &engine,
        region_id,
        Rows {
            schema: column_schemas.clone(),
            rows: build_rows_for_key("a", 10, 20, 0),
        },
    )
    .await;

    let region_stat = region.region_statistic();
    assert_eq!(
        region_stat.min_timestamp,
        Some(Timestamp::new_millisecond(10_000))
    );
    assert_eq!(
        region_stat.max_timestamp,
        Some(Timestamp::new_millisecond(19_000))
    );

    // After a flush the same range is served by the SST instead.
    flush_region(&engine, region_id, None).await;

    let region_stat = region.region_statistic();
    assert_eq!(
        region_stat.min_timestamp,
        Some(Timestamp::new_millisecond(10_000))
    );
    assert_eq!(
        region_stat.max_timestamp,
        Some(Timestamp::new_millisecond(19_000))
    );

    // A later write lands in the memtable below the SST range: the minimum must
    // come from the memtable and the maximum from the SST, so a merge that drops
    // either side is caught.
    put_rows(
        &engine,
        region_id,
        Rows {
            schema: column_schemas.clone(),
            rows: build_rows_for_key("b", 0, 5, 0),
        },
    )
    .await;

    let region_stat = region.region_statistic();
    assert_eq!(
        region_stat.min_timestamp,
        Some(Timestamp::new_millisecond(0))
    );
    assert_eq!(
        region_stat.max_timestamp,
        Some(Timestamp::new_millisecond(19_000))
    );
}

#[tokio::test]
async fn test_engine_with_write_cache() {
    test_engine_with_write_cache_with_format(false).await;
    test_engine_with_write_cache_with_format(true).await;
}

async fn test_engine_with_write_cache_with_format(flat_format: bool) {
    common_telemetry::init_default_ut_logging();

    let mut env = TestEnv::new().await;
    let path = env.data_home().to_str().unwrap().to_string();
    let mito_config = MitoConfig {
        default_flat_format: flat_format,
        ..Default::default()
    }
    .enable_write_cache(path, ReadableSize::mb(512), None);
    let engine = env.create_engine(mito_config).await;

    let region_id = RegionId::new(1, 1);
    let request = CreateRequestBuilder::new()
        .insert_option("experimental_sst_float_field_encoding", "byte_stream_split")
        .build();

    let column_schemas = rows_schema(&request);
    engine
        .handle_request(region_id, RegionRequest::Create(request))
        .await
        .unwrap();

    let rows = Rows {
        schema: column_schemas.clone(),
        rows: build_rows_for_key("a", 0, 3, 0),
    };
    put_rows(&engine, region_id, rows).await;

    flush_region(&engine, region_id, None).await;

    let region = engine.get_region(region_id).unwrap();
    let file = region
        .version()
        .ssts
        .levels()
        .iter()
        .flat_map(|level| level.files.values())
        .next()
        .expect("write-cache flushed SST")
        .clone();
    let batches =
        futures::StreamExt::collect::<Vec<_>>(engine.scan_ssts_cache(&[], 1, true, true)).await;
    let [entry] = batches[0].as_slice() else {
        panic!("expected a single flushed SST")
    };
    assert_eq!(entry.file_id, file.meta_ref().file_id);
    assert!(entry.file_size > 0);
    assert_eq!(entry.cached_size, entry.file_size);
    assert_eq!(entry.cached_index_size, entry.index_file_size);
    let budgets = engine.inspect_caches(&[]);
    let data = budgets
        .iter()
        .find(|row| row.cache_name == "write_cache_data")
        .unwrap();
    assert_eq!(data.used, entry.file_size);
    assert_eq!(data.entries, 1);
    assert!(data.capacity >= data.used);

    let reader = region
        .access_layer
        .read_sst(file)
        .build()
        .await
        .unwrap()
        .expect("write-cache flushed SST reader");
    assert!(
        reader
            .parquet_metadata()
            .row_groups()
            .iter()
            .flat_map(|row_group| row_group.columns())
            .any(|column| {
                column.column_path().string() == "field_0"
                    && column.column_type() == PhysicalType::DOUBLE
                    && column
                        .encodings()
                        .any(|encoding| encoding == Encoding::BYTE_STREAM_SPLIT)
            })
    );

    let request = ScanRequest::default();
    let scanner = engine.scanner(region_id, request).await.unwrap();

    let stream = scanner.scan().await.unwrap();
    let batches = RecordBatches::try_collect(stream).await.unwrap();
    let expected = "\
+-------+---------+---------------------+
| tag_0 | field_0 | ts                  |
+-------+---------+---------------------+
| a     | 0.0     | 1970-01-01T00:00:00 |
| a     | 1.0     | 1970-01-01T00:00:01 |
| a     | 2.0     | 1970-01-01T00:00:02 |
+-------+---------+---------------------+";
    assert_eq!(expected, batches.pretty_print().unwrap());
}

#[tokio::test]
async fn test_cache_null_primary_key() {
    test_cache_null_primary_key_with_format(false).await;
    test_cache_null_primary_key_with_format(true).await;
}

async fn test_cache_null_primary_key_with_format(flat_format: bool) {
    let mut env = TestEnv::new().await;
    let engine = env
        .create_engine(MitoConfig {
            default_flat_format: flat_format,
            vector_cache_size: ReadableSize::mb(32),
            ..Default::default()
        })
        .await;

    let region_id = RegionId::new(1, 1);
    let column_metadatas = vec![
        ColumnMetadata {
            column_schema: ColumnSchema::new("tag_0", ConcreteDataType::string_datatype(), true),
            semantic_type: SemanticType::Tag,
            column_id: 1,
        },
        ColumnMetadata {
            column_schema: ColumnSchema::new("tag_1", ConcreteDataType::int64_datatype(), true),
            semantic_type: SemanticType::Tag,
            column_id: 2,
        },
        ColumnMetadata {
            column_schema: ColumnSchema::new("field_0", ConcreteDataType::float64_datatype(), true),
            semantic_type: SemanticType::Field,
            column_id: 3,
        },
        ColumnMetadata {
            column_schema: ColumnSchema::new(
                "ts",
                ConcreteDataType::timestamp_millisecond_datatype(),
                false,
            ),
            semantic_type: SemanticType::Timestamp,
            column_id: 4,
        },
    ];
    let request = RegionCreateRequest {
        engine: MITO_ENGINE_NAME.to_string(),
        column_metadatas,
        primary_key: vec![1, 2],
        options: HashMap::new(),
        table_dir: "test".to_string(),
        path_type: PathType::Bare,
        partition_expr_json: Some("".to_string()),
        requirements: Default::default(),
    };

    let column_schemas = rows_schema(&request);
    engine
        .handle_request(region_id, RegionRequest::Create(request))
        .await
        .unwrap();

    let rows = Rows {
        schema: column_schemas,
        rows: vec![
            api::v1::Row {
                values: vec![
                    api::v1::Value {
                        value_data: Some(ValueData::StringValue("1".to_string())),
                    },
                    api::v1::Value { value_data: None },
                    api::v1::Value {
                        value_data: Some(ValueData::F64Value(10.0)),
                    },
                    api::v1::Value {
                        value_data: Some(ValueData::TimestampMillisecondValue(1000)),
                    },
                ],
            },
            api::v1::Row {
                values: vec![
                    api::v1::Value { value_data: None },
                    api::v1::Value {
                        value_data: Some(ValueData::I64Value(200)),
                    },
                    api::v1::Value {
                        value_data: Some(ValueData::F64Value(20.0)),
                    },
                    api::v1::Value {
                        value_data: Some(ValueData::TimestampMillisecondValue(2000)),
                    },
                ],
            },
        ],
    };
    put_rows(&engine, region_id, rows).await;

    let request = ScanRequest::default();
    let stream = engine.scan_to_stream(region_id, request).await.unwrap();
    let batches = RecordBatches::try_collect(stream).await.unwrap();
    let expected = "\
+-------+-------+---------+---------------------+
| tag_0 | tag_1 | field_0 | ts                  |
+-------+-------+---------+---------------------+
|       | 200   | 20.0    | 1970-01-01T00:00:02 |
| 1     |       | 10.0    | 1970-01-01T00:00:01 |
+-------+-------+---------+---------------------+";
    assert_eq!(expected, batches.pretty_print().unwrap());
}

#[rstest]
#[case(false)]
#[case(true)]
#[tokio::test]
async fn test_list_ssts(#[case] flat_format: bool) {
    let mut env = TestEnv::new().await;
    let engine = env
        .create_engine(MitoConfig {
            default_flat_format: flat_format,
            ..Default::default()
        })
        .await;

    // Create 3 regions and write some rows to each of them
    let region_ids = vec![
        RegionId::new(11, 1),
        RegionId::new(11, 2),
        RegionId::new(22, 42),
    ];

    for region_id in &region_ids {
        let mut request = CreateRequestBuilder::new().build();
        request.column_metadatas[0]
            .column_schema
            .set_inverted_index(true); // set inverted index for tag_0
        let column_schemas = rows_schema(&request);
        engine
            .handle_request(*region_id, RegionRequest::Create(request))
            .await
            .unwrap();

        // write some rows
        let rows = Rows {
            schema: column_schemas.clone(),
            rows: build_rows_for_key("x", 0, 10, 0),
        };
        put_rows(&engine, *region_id, rows).await;
    }

    // flush to generate sst
    for region_id in &region_ids {
        engine
            .handle_request(
                *region_id,
                RegionRequest::Flush(RegionFlushRequest::default()),
            )
            .await
            .unwrap();
    }

    // list from manifest
    let store = env.get_object_store().unwrap();
    let mut manifest_ssts = Vec::new();
    for mut entry in engine.all_ssts_from_manifest().await {
        let actual = store.stat(&entry.file_path).await.unwrap();
        assert_eq!(
            entry.file_size,
            actual.content_length(),
            "{}",
            entry.file_path
        );

        entry.file_path = entry.file_path.replace(&entry.file_id, "<file_id>");
        entry.index_file_path = entry
            .index_file_path
            .map(|p| p.replace(&entry.file_id, "<file_id>"));
        entry.file_id = "<file_id>".to_string();
        entry.file_size = 0;
        entry.index_version = 0;
        entry.max_row_group_uncompressed_size = 0;
        manifest_ssts.push(format!("\n{entry:?}"));
    }
    manifest_ssts.sort_unstable();
    let expected_manifest_ssts = r#"
ManifestSstEntry { table_dir: "test/", region_id: 47244640257(11, 1), table_id: 11, region_number: 1, region_group: 0, region_sequence: 1, file_id: "<file_id>", index_version: 0, level: 0, file_path: "test/11_0000000001/<file_id>.parquet", file_size: 0, max_row_group_uncompressed_size: 0, index_file_path: Some("test/11_0000000001/index/<file_id>.puffin"), index_file_size: Some(250), num_rows: 10, num_row_groups: 1, num_series: Some(1), min_ts: 0::Millisecond, max_ts: 9000::Millisecond, sequence: Some(10), partition_expr: None, origin_region_id: 47244640257(11, 1), node_id: None, visible: true, primary_key_min: Some(b"\x01\x01x\0\0\0\0\0\0\0\x01"), primary_key_max: Some(b"\x01\x01x\0\0\0\0\0\0\0\x01"), file_format: "parquet", num_parts: 1 }
ManifestSstEntry { table_dir: "test/", region_id: 47244640258(11, 2), table_id: 11, region_number: 2, region_group: 0, region_sequence: 2, file_id: "<file_id>", index_version: 0, level: 0, file_path: "test/11_0000000002/<file_id>.parquet", file_size: 0, max_row_group_uncompressed_size: 0, index_file_path: Some("test/11_0000000002/index/<file_id>.puffin"), index_file_size: Some(250), num_rows: 10, num_row_groups: 1, num_series: Some(1), min_ts: 0::Millisecond, max_ts: 9000::Millisecond, sequence: Some(10), partition_expr: None, origin_region_id: 47244640258(11, 2), node_id: None, visible: true, primary_key_min: Some(b"\x01\x01x\0\0\0\0\0\0\0\x01"), primary_key_max: Some(b"\x01\x01x\0\0\0\0\0\0\0\x01"), file_format: "parquet", num_parts: 1 }
ManifestSstEntry { table_dir: "test/", region_id: 94489280554(22, 42), table_id: 22, region_number: 42, region_group: 0, region_sequence: 42, file_id: "<file_id>", index_version: 0, level: 0, file_path: "test/22_0000000042/<file_id>.parquet", file_size: 0, max_row_group_uncompressed_size: 0, index_file_path: Some("test/22_0000000042/index/<file_id>.puffin"), index_file_size: Some(250), num_rows: 10, num_row_groups: 1, num_series: Some(1), min_ts: 0::Millisecond, max_ts: 9000::Millisecond, sequence: Some(10), partition_expr: None, origin_region_id: 94489280554(22, 42), node_id: None, visible: true, primary_key_min: Some(b"\x01\x01x\0\0\0\0\0\0\0\x01"), primary_key_max: Some(b"\x01\x01x\0\0\0\0\0\0\0\x01"), file_format: "parquet", num_parts: 1 }"#;
    assert_eq!(manifest_ssts.concat(), expected_manifest_ssts);

    // list from storage
    let storage_entries = engine
        .all_ssts_from_storage()
        .try_collect::<Vec<_>>()
        .await
        .unwrap();
    let debug_format = storage_entries
        .into_iter()
        .map(|mut e| {
            let i = e.file_path.rfind('/').unwrap();
            e.file_path.replace_range(i..(i + 37), "/<file_id>");
            e.file_size = None;
            e.last_modified_ms = None;
            format!("\n{:?}", e)
        })
        .sorted()
        .collect::<Vec<_>>()
        .join("");
    let expected_storage_ssts = r#"
StorageSstEntry { file_path: "test/11_0000000001/<file_id>.parquet", file_size: None, last_modified_ms: None, node_id: None }
StorageSstEntry { file_path: "test/11_0000000001/index/<file_id>.puffin", file_size: None, last_modified_ms: None, node_id: None }
StorageSstEntry { file_path: "test/11_0000000002/<file_id>.parquet", file_size: None, last_modified_ms: None, node_id: None }
StorageSstEntry { file_path: "test/11_0000000002/index/<file_id>.puffin", file_size: None, last_modified_ms: None, node_id: None }
StorageSstEntry { file_path: "test/22_0000000042/<file_id>.parquet", file_size: None, last_modified_ms: None, node_id: None }
StorageSstEntry { file_path: "test/22_0000000042/index/<file_id>.puffin", file_size: None, last_modified_ms: None, node_id: None }"#;
    assert_eq!(debug_format, expected_storage_ssts);
}

#[tokio::test]
async fn test_all_region_infos() {
    let mut env = TestEnv::with_prefix("all-region-infos").await;
    let engine = env
        .create_engine(MitoConfig {
            default_flat_format: true,
            ..Default::default()
        })
        .await;

    let region_id = RegionId::new(1024, 7);
    let request = CreateRequestBuilder::new().build();
    let column_schemas = rows_schema(&request);
    engine
        .handle_request(region_id, RegionRequest::Create(request))
        .await
        .unwrap();

    let rows = Rows {
        schema: column_schemas,
        rows: build_rows_for_key("region-info", 0, 3, 0),
    };
    put_rows(&engine, region_id, rows).await;
    engine
        .handle_request(
            region_id,
            RegionRequest::Flush(RegionFlushRequest::default()),
        )
        .await
        .unwrap();

    let entries = engine.all_region_infos().await;
    let entry = entries
        .iter()
        .find(|entry| entry.region_id == region_id)
        .expect("region info entry should exist");

    assert_eq!(region_id.as_u64(), entry.region_id.as_u64());
    assert_eq!(region_id.table_id(), entry.table_id);
    assert_eq!(region_id.region_number(), entry.region_number);
    assert_eq!(region_id.region_group(), entry.region_group);
    assert_eq!(region_id.region_sequence(), entry.region_sequence);
    assert!(!entry.state.is_empty());
    assert_eq!("Leader", entry.role);
    assert!(entry.writable);
    assert_eq!(3, entry.committed_sequence);
    assert_eq!(Some(3), entry.flushed_sequence);
    assert!(entry.manifest_version > 0);
    assert!(serde_json::from_str::<serde_json::Value>(&entry.region_options).is_ok());
    assert_eq!("flat", entry.sst_format);
}

#[tokio::test]
async fn test_all_index_metas_list_all_types() {
    test_all_index_metas_list_all_types_with_format(false, r#"
IndexMetaEntry { table_dir: "test/", index_file_path: "test/11_0000000001/index/<file_id>.puffin", region_id: 47244640257(11, 1), table_id: 11, region_number: 1, region_group: 0, region_sequence: 1, file_id: "<file_id>", index_file_size: Some(2000), index_type: "bloom_filter", target_type: "column", target_key: "1", target_json: "{\"column\":1}", blob_size: Some(751), meta_json: Some("{\"bloom\":{\"bloom_filter_size\":640,\"row_count\":20,\"rows_per_segment\":2,\"segment_count\":10}}"), node_id: None, min_ts: 0::Millisecond, max_ts: 19000::Millisecond, num_parts: 1, num_series: None }
IndexMetaEntry { table_dir: "test/", index_file_path: "test/11_0000000001/index/<file_id>.puffin", region_id: 47244640257(11, 1), table_id: 11, region_number: 1, region_group: 0, region_sequence: 1, file_id: "<file_id>", index_file_size: Some(2000), index_type: "fulltext_bloom", target_type: "column", target_key: "4", target_json: "{\"column\":4}", blob_size: Some(89), meta_json: Some("{\"bloom\":{\"bloom_filter_size\":64,\"row_count\":20,\"rows_per_segment\":4,\"segment_count\":5},\"fulltext\":{\"analyzer\":\"English\",\"bloom_version\":3,\"case_sensitive\":false}}"), node_id: None, min_ts: 0::Millisecond, max_ts: 19000::Millisecond, num_parts: 1, num_series: None }
IndexMetaEntry { table_dir: "test/", index_file_path: "test/11_0000000001/index/<file_id>.puffin", region_id: 47244640257(11, 1), table_id: 11, region_number: 1, region_group: 0, region_sequence: 1, file_id: "<file_id>", index_file_size: Some(2000), index_type: "fulltext_inverted", target_type: "column", target_key: "5", target_json: "{\"column\":5}", blob_size: Some(120), meta_json: Some("{\"fulltext\":{\"analyzer\":\"Chinese\",\"case_sensitive\":true}}"), node_id: None, min_ts: 0::Millisecond, max_ts: 19000::Millisecond, num_parts: 1, num_series: None }
IndexMetaEntry { table_dir: "test/", index_file_path: "test/11_0000000001/index/<file_id>.puffin", region_id: 47244640257(11, 1), table_id: 11, region_number: 1, region_group: 0, region_sequence: 1, file_id: "<file_id>", index_file_size: Some(2000), index_type: "inverted", target_type: "column", target_key: "1", target_json: "{\"column\":1}", blob_size: Some(518), meta_json: Some("{\"inverted\":{\"base_offset\":0,\"bitmap_type\":\"Roaring\",\"fst_size\":150,\"inverted_index_size\":518,\"null_bitmap_size\":8,\"relative_fst_offset\":368,\"relative_null_bitmap_offset\":0,\"segment_row_count\":1024,\"total_row_count\":20}}"), node_id: None, min_ts: 0::Millisecond, max_ts: 19000::Millisecond, num_parts: 1, num_series: None }
IndexMetaEntry { table_dir: "test/", index_file_path: "test/11_0000000001/index/<file_id>.puffin", region_id: 47244640257(11, 1), table_id: 11, region_number: 1, region_group: 0, region_sequence: 1, file_id: "<file_id>", index_file_size: Some(2000), index_type: "inverted", target_type: "column", target_key: "2", target_json: "{\"column\":2}", blob_size: Some(515), meta_json: Some("{\"inverted\":{\"base_offset\":0,\"bitmap_type\":\"Roaring\",\"fst_size\":147,\"inverted_index_size\":515,\"null_bitmap_size\":8,\"relative_fst_offset\":368,\"relative_null_bitmap_offset\":0,\"segment_row_count\":1024,\"total_row_count\":20}}"), node_id: None, min_ts: 0::Millisecond, max_ts: 19000::Millisecond, num_parts: 1, num_series: None }"#).await;
    test_all_index_metas_list_all_types_with_format(true, r#"
IndexMetaEntry { table_dir: "test/", index_file_path: "test/11_0000000001/index/<file_id>.puffin", region_id: 47244640257(11, 1), table_id: 11, region_number: 1, region_group: 0, region_sequence: 1, file_id: "<file_id>", index_file_size: Some(2000), index_type: "bloom_filter", target_type: "column", target_key: "1", target_json: "{\"column\":1}", blob_size: Some(751), meta_json: Some("{\"bloom\":{\"bloom_filter_size\":640,\"row_count\":20,\"rows_per_segment\":2,\"segment_count\":10}}"), node_id: None, min_ts: 0::Millisecond, max_ts: 19000::Millisecond, num_parts: 1, num_series: None }
IndexMetaEntry { table_dir: "test/", index_file_path: "test/11_0000000001/index/<file_id>.puffin", region_id: 47244640257(11, 1), table_id: 11, region_number: 1, region_group: 0, region_sequence: 1, file_id: "<file_id>", index_file_size: Some(2000), index_type: "fulltext_bloom", target_type: "column", target_key: "4", target_json: "{\"column\":4}", blob_size: Some(89), meta_json: Some("{\"bloom\":{\"bloom_filter_size\":64,\"row_count\":20,\"rows_per_segment\":4,\"segment_count\":5},\"fulltext\":{\"analyzer\":\"English\",\"bloom_version\":3,\"case_sensitive\":false}}"), node_id: None, min_ts: 0::Millisecond, max_ts: 19000::Millisecond, num_parts: 1, num_series: None }
IndexMetaEntry { table_dir: "test/", index_file_path: "test/11_0000000001/index/<file_id>.puffin", region_id: 47244640257(11, 1), table_id: 11, region_number: 1, region_group: 0, region_sequence: 1, file_id: "<file_id>", index_file_size: Some(2000), index_type: "fulltext_inverted", target_type: "column", target_key: "5", target_json: "{\"column\":5}", blob_size: Some(120), meta_json: Some("{\"fulltext\":{\"analyzer\":\"Chinese\",\"case_sensitive\":true}}"), node_id: None, min_ts: 0::Millisecond, max_ts: 19000::Millisecond, num_parts: 1, num_series: None }
IndexMetaEntry { table_dir: "test/", index_file_path: "test/11_0000000001/index/<file_id>.puffin", region_id: 47244640257(11, 1), table_id: 11, region_number: 1, region_group: 0, region_sequence: 1, file_id: "<file_id>", index_file_size: Some(2000), index_type: "inverted", target_type: "column", target_key: "1", target_json: "{\"column\":1}", blob_size: Some(518), meta_json: Some("{\"inverted\":{\"base_offset\":0,\"bitmap_type\":\"Roaring\",\"fst_size\":150,\"inverted_index_size\":518,\"null_bitmap_size\":8,\"relative_fst_offset\":368,\"relative_null_bitmap_offset\":0,\"segment_row_count\":1024,\"total_row_count\":20}}"), node_id: None, min_ts: 0::Millisecond, max_ts: 19000::Millisecond, num_parts: 1, num_series: None }
IndexMetaEntry { table_dir: "test/", index_file_path: "test/11_0000000001/index/<file_id>.puffin", region_id: 47244640257(11, 1), table_id: 11, region_number: 1, region_group: 0, region_sequence: 1, file_id: "<file_id>", index_file_size: Some(2000), index_type: "inverted", target_type: "column", target_key: "2", target_json: "{\"column\":2}", blob_size: Some(515), meta_json: Some("{\"inverted\":{\"base_offset\":0,\"bitmap_type\":\"Roaring\",\"fst_size\":147,\"inverted_index_size\":515,\"null_bitmap_size\":8,\"relative_fst_offset\":368,\"relative_null_bitmap_offset\":0,\"segment_row_count\":1024,\"total_row_count\":20}}"), node_id: None, min_ts: 0::Millisecond, max_ts: 19000::Millisecond, num_parts: 1, num_series: None }"#).await;
}

async fn test_all_index_metas_list_all_types_with_format(flat_format: bool, expect_format: &str) {
    use datatypes::schema::{
        FulltextAnalyzer, FulltextBackend, FulltextOptions, SkippingIndexOptions, SkippingIndexType,
    };

    let mut env = TestEnv::new().await;
    let engine = env
        .create_engine(MitoConfig {
            default_flat_format: flat_format,
            ..Default::default()
        })
        .await;

    // One region with both fulltext backends and inverted index enabled, plus bloom skipping index
    let region_id = RegionId::new(11, 1);

    let mut request = CreateRequestBuilder::new().tag_num(1).field_num(2).build();
    // bloom filter skipping index on field_1
    let skipping = SkippingIndexOptions::new_unchecked(2, 0.01, SkippingIndexType::BloomFilter);
    request.column_metadatas[1]
        .column_schema
        .set_skipping_options(&skipping)
        .unwrap();

    // inverted index on field_1
    request.column_metadatas[2]
        .column_schema
        .set_inverted_index(true);
    // inverted index on tag_0
    request.column_metadatas[1]
        .column_schema
        .set_inverted_index(true);

    request.column_metadatas.push(ColumnMetadata {
        column_schema: ColumnSchema::new(
            "field_2".to_string(),
            ConcreteDataType::string_datatype(),
            true,
        ),
        semantic_type: SemanticType::Field,
        column_id: 4,
    });
    // fulltext bloom on field_2
    let ft_bloom = FulltextOptions::new_unchecked(
        true,
        FulltextAnalyzer::English,
        false,
        FulltextBackend::Bloom,
        4,
        0.001,
    );
    request
        .column_metadatas
        .last_mut()
        .unwrap()
        .column_schema
        .set_fulltext_options(&ft_bloom)
        .unwrap();

    request.column_metadatas.push(ColumnMetadata {
        column_schema: ColumnSchema::new(
            "field_3".to_string(),
            ConcreteDataType::string_datatype(),
            true,
        ),
        semantic_type: SemanticType::Field,
        column_id: 5,
    });
    // fulltext tantivy on field_3
    let ft_tantivy = FulltextOptions::new_unchecked(
        true,
        FulltextAnalyzer::Chinese,
        true,
        FulltextBackend::Tantivy,
        2,
        0.01,
    );
    request
        .column_metadatas
        .last_mut()
        .unwrap()
        .column_schema
        .set_fulltext_options(&ft_tantivy)
        .unwrap();

    engine
        .handle_request(region_id, RegionRequest::Create(request.clone()))
        .await
        .unwrap();

    // write some rows (schema: tag_0, field_0, field_1, field_2, field_3, ts)
    let column_schemas = rows_schema(&request);
    let rows_vec: Vec<api::v1::Row> = (0..20)
        .map(|ts| api::v1::Row {
            values: vec![
                api::v1::Value {
                    value_data: Some(api::v1::value::ValueData::StringValue("x".to_string())),
                },
                api::v1::Value {
                    value_data: Some(api::v1::value::ValueData::F64Value(ts as f64)),
                },
                api::v1::Value {
                    value_data: Some(api::v1::value::ValueData::F64Value((20 - ts) as f64)),
                },
                api::v1::Value {
                    value_data: Some(api::v1::value::ValueData::TimestampMillisecondValue(
                        ts as i64 * 1000,
                    )),
                },
                api::v1::Value {
                    value_data: Some(api::v1::value::ValueData::StringValue("y".to_string())),
                },
                api::v1::Value {
                    value_data: Some(api::v1::value::ValueData::StringValue("z".to_string())),
                },
            ],
        })
        .collect();
    let rows = api::v1::Rows {
        schema: column_schemas.clone(),
        rows: rows_vec,
    };
    put_rows(&engine, region_id, rows).await;

    // flush to generate sst and indexes
    engine
        .handle_request(
            region_id,
            RegionRequest::Flush(RegionFlushRequest::default()),
        )
        .await
        .unwrap();

    fn bucket_size(size: u64) -> u64 {
        if size < 1000 {
            size
        } else {
            (size / 1000) * 1000
        }
    }

    let mut metas = engine.all_index_metas().await;
    for entry in &mut metas {
        entry.index_file_path = entry.index_file_path.replace(&entry.file_id, "<file_id>");
        entry.file_id = "<file_id>".to_string();
        entry.index_file_size = entry.index_file_size.map(bucket_size);
        if let Some(meta_json) = entry.meta_json.as_mut()
            && let Ok(mut value) = serde_json::from_str::<serde_json::Value>(meta_json)
        {
            if let Some(inverted) = value.get_mut("inverted").and_then(|v| v.as_object_mut()) {
                inverted.insert("base_offset".to_string(), serde_json::Value::from(0));
            }
            value.sort_all_objects();
            *meta_json = value.to_string();
        }
    }
    metas.sort_by(|a, b| {
        (a.index_type.as_str(), a.target_key.as_str())
            .cmp(&(b.index_type.as_str(), b.target_key.as_str()))
    });

    let debug_format = metas
        .iter()
        .map(|entry| format!("\n{:?}", entry))
        .collect::<String>();

    assert_eq!(expect_format, debug_format);
}

#[tokio::test]
async fn test_request_skip_wal_recovery() {
    check_request_skip_wal_recovery(false, false).await;
    check_request_skip_wal_recovery(false, true).await;
    check_request_skip_wal_recovery(true, false).await;
    check_request_skip_wal_recovery(true, true).await;
}

async fn check_request_skip_wal_recovery(flat_format: bool, skip_wal: bool) {
    let mut env = TestEnv::new().await;
    let engine = env
        .create_engine(MitoConfig {
            default_flat_format: flat_format,
            ..Default::default()
        })
        .await;
    let region_id = RegionId::new(1, 1);
    let request = CreateRequestBuilder::new().build();
    let table_dir = request.table_dir.clone();
    let schema = rows_schema(&request);
    engine
        .handle_request(region_id, RegionRequest::Create(request))
        .await
        .unwrap();
    let affected = engine
        .handle_request(
            region_id,
            RegionRequest::Put(RegionPutRequest {
                rows: Rows {
                    schema,
                    rows: build_rows_for_key("a", 0, 4, 0),
                },
                hint: None,
                partition_expr_version: None,
                skip_wal,
            }),
        )
        .await
        .unwrap();
    assert_eq!(affected.affected_rows, 4);
    let current = engine
        .get_region(region_id)
        .unwrap()
        .version_control
        .current();
    assert_eq!(current.committed_sequence, 4);
    assert_eq!(current.last_entry_id, u64::from(!skip_wal));
    let stream = engine
        .scan_to_stream(region_id, ScanRequest::default())
        .await
        .unwrap();
    let before = RecordBatches::try_collect(stream).await.unwrap();
    assert_eq!(before.iter().map(|b| b.num_rows()).sum::<usize>(), 4);

    // Stop the engine directly, without region close, to exercise WAL-only recovery.
    let engine =
        restart_without_region_close(&mut env, engine, flat_format, region_id, table_dir).await;

    let stream = engine
        .scan_to_stream(region_id, ScanRequest::default())
        .await
        .unwrap();
    let after = RecordBatches::try_collect(stream).await.unwrap();
    assert_eq!(
        after.iter().map(|b| b.num_rows()).sum::<usize>(),
        if skip_wal { 0 } else { 4 }
    );
}

#[tokio::test]
async fn test_request_skip_wal_flush_watermarks() {
    check_request_skip_wal_flush_watermarks(false).await;
    check_request_skip_wal_flush_watermarks(true).await;
}

async fn check_request_skip_wal_flush_watermarks(flat_format: bool) {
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

    // Establish a nonzero flushed baseline, skip one write, then resume WAL.
    for (round, skip_wal) in [false, true, false].into_iter().enumerate() {
        let region = engine.get_region(region_id).unwrap();
        let before = region.version_control.current();
        let flushed_entry_id = engine
            .region_statistic(region_id)
            .unwrap()
            .manifest
            .data_flushed_entry_id();
        let affected = engine
            .handle_request(
                region_id,
                RegionRequest::Put(RegionPutRequest {
                    rows: Rows {
                        schema: schema.clone(),
                        rows: build_rows_for_key("a", 0, 4, 0),
                    },
                    hint: None,
                    partition_expr_version: None,
                    skip_wal,
                }),
            )
            .await
            .unwrap();
        assert_eq!(affected.affected_rows, 4);
        let after_write = region.version_control.current();
        let expected_entry_id = before.last_entry_id + u64::from(!skip_wal);
        assert_eq!(after_write.last_entry_id, expected_entry_id);
        assert_eq!(
            after_write.committed_sequence,
            before.committed_sequence + 4
        );
        assert_eq!(after_write.version.flushed_entry_id, flushed_entry_id);
        assert_eq!(
            engine
                .region_statistic(region_id)
                .unwrap()
                .manifest
                .data_flushed_entry_id(),
            flushed_entry_id
        );
        assert_eq!(
            after_write.version.flushed_sequence,
            before.version.flushed_sequence
        );

        flush_region(&engine, region_id, None).await;
        let after_flush = region.version_control.current();
        assert_eq!(after_flush.last_entry_id, expected_entry_id);
        assert_eq!(after_flush.version.flushed_sequence, (round as u64 + 1) * 4);
        assert_eq!(
            engine
                .region_statistic(region_id)
                .unwrap()
                .manifest
                .data_flushed_entry_id(),
            expected_entry_id
        );
        if skip_wal {
            assert_eq!(expected_entry_id, flushed_entry_id);
        } else {
            assert!(expected_entry_id > flushed_entry_id);
        }
    }
}

/// Returns `(committed_sequence, last_entry_id)` from one region version snapshot.
/// Returns `None` if the region is not open.
fn region_write_watermarks(engine: &MitoEngine, region_id: RegionId) -> Option<(u64, u64)> {
    let region = engine.find_region(region_id)?;
    let current = region.version_control.current();
    Some((current.committed_sequence, current.last_entry_id))
}

#[tokio::test]
async fn test_request_skip_wal_mixed_batch_recovery() {
    check_request_skip_wal_mixed_batch_recovery(false, false, false).await;
    check_request_skip_wal_mixed_batch_recovery(false, false, true).await;
    check_request_skip_wal_mixed_batch_recovery(false, true, false).await;
    check_request_skip_wal_mixed_batch_recovery(false, true, true).await;
    check_request_skip_wal_mixed_batch_recovery(true, false, false).await;
    check_request_skip_wal_mixed_batch_recovery(true, false, true).await;
    check_request_skip_wal_mixed_batch_recovery(true, true, false).await;
    check_request_skip_wal_mixed_batch_recovery(true, true, true).await;
}

async fn check_request_skip_wal_mixed_batch_recovery(
    flat_format: bool,
    skip_wal: bool,
    flush_before_reopen: bool,
) {
    use crate::region_write_ctx::{RegionWriteCtx, WriteSource};
    use crate::request::OptionOutputTx;
    use crate::test_util::LogStoreImpl;
    use crate::wal::Wal;

    let mut env = TestEnv::new().await;
    let engine = env
        .create_engine(MitoConfig {
            default_flat_format: flat_format,
            ..Default::default()
        })
        .await;
    let region_id = RegionId::new(1, 1);
    let request = CreateRequestBuilder::new().build();
    let table_dir = request.table_dir.clone();
    let schema = rows_schema(&request);
    engine
        .handle_request(region_id, RegionRequest::Create(request))
        .await
        .unwrap();
    let region = engine.get_region(region_id).unwrap();
    let LogStoreImpl::RaftEngine(store) = env.get_log_store().unwrap() else {
        panic!("expected the default local WAL");
    };
    let wal = Wal::new(store);
    // Assemble one real worker write context deterministically, instead
    // of relying on concurrently submitted requests landing in one batch.
    let mut ctx = RegionWriteCtx::new(
        region_id,
        &region.version_control,
        region.provider.clone(),
        None,
        WriteSource::Request,
    );
    let mut receivers = Vec::with_capacity(4);
    for (index, (skip, timestamp)) in [(false, 0), (skip_wal, 0), (false, 0), (skip_wal, 1)]
        .into_iter()
        .enumerate()
    {
        let (tx, rx) = tokio::sync::oneshot::channel();
        receivers.push(rx);
        ctx.push_mutation(
            api::v1::OpType::Put as i32,
            Some(Rows {
                schema: schema.clone(),
                // Timestamp zero ends with a WAL-backed update; timestamp one
                // ends with a skipped update. Grouping mutations must not
                // change either winner chosen by the original sequences.
                rows: build_rows_for_key("a", timestamp, timestamp + 1, index * 10)
                    .into_iter()
                    .chain(build_rows_for_key(
                        "a",
                        index + 1,
                        index + 2,
                        index * 10 + 1,
                    ))
                    .collect(),
            }),
            None,
            OptionOutputTx::from(tx),
            None,
            skip,
        );
    }
    let mut writer = wal.writer();
    ctx.add_wal_entry(&mut writer).unwrap();
    let response = writer.write_to_wal().await.unwrap();
    assert_eq!(response.last_entry_ids.get(&region_id), Some(&1));
    ctx.write_memtables().await;
    drop(ctx);
    for rx in receivers {
        assert_eq!(rx.await.unwrap().unwrap(), 2);
    }
    assert_eq!(region_write_watermarks(&engine, region_id), Some((8, 1)));
    assert_eq!(
        request_skip_wal_values(&engine, region_id).await,
        vec![
            (0, 20.0),
            (1000, 30.0),
            (2000, 11.0),
            (3000, 21.0),
            (4000, 31.0)
        ]
    );

    // Inspect persisted WAL mutations, not just an encoder or counter.
    let mut reader = wal.wal_entry_reader(&region.provider, region_id);
    let entries = reader
        .read(&region.provider, 1)
        .unwrap()
        .try_collect::<Vec<_>>()
        .await
        .unwrap();
    assert_eq!(entries.len(), 1);
    assert_eq!(entries[0].0, 1);
    assert_eq!(
        entries[0]
            .1
            .mutations
            .iter()
            .map(|m| m.sequence)
            .collect::<Vec<_>>(),
        if skip_wal {
            vec![1, 5]
        } else {
            vec![1, 3, 5, 7]
        }
    );
    assert!(entries[0].1.bulk_entries.is_empty());
    drop(region);
    if flush_before_reopen {
        flush_region(&engine, region_id, None).await;
        let current = engine
            .get_region(region_id)
            .unwrap()
            .version_control
            .current();
        assert_eq!(
            (
                current.version.flushed_sequence,
                current.version.flushed_entry_id
            ),
            (8, 1)
        );
    }

    // Bypass region close so only WAL-backed rows recover unless the explicit
    // flush above persisted all requests.
    let engine =
        restart_without_region_close(&mut env, engine, flat_format, region_id, table_dir).await;
    engine
        .set_region_role(region_id, RegionRole::Leader)
        .unwrap();
    let loses_skipped_rows = skip_wal && !flush_before_reopen;
    let mut expected_values = if loses_skipped_rows {
        vec![(0, 20.0), (1000, 1.0), (3000, 21.0)]
    } else {
        vec![
            (0, 20.0),
            (1000, 30.0),
            (2000, 11.0),
            (3000, 21.0),
            (4000, 31.0),
        ]
    };
    assert_eq!(
        request_skip_wal_values(&engine, region_id).await,
        expected_values
    );
    let recovered_sequence = if loses_skipped_rows { 6 } else { 8 };
    assert_eq!(
        region_write_watermarks(&engine, region_id),
        Some((recovered_sequence, 1))
    );

    // A subsequent default request still writes WAL, even after a
    // trailing skipped request or a flush with sequence/entry-id gaps.
    put_rows(
        &engine,
        region_id,
        Rows {
            schema,
            rows: build_rows_for_key("a", 8, 9, 8),
        },
    )
    .await;
    assert_eq!(
        region_write_watermarks(&engine, region_id),
        Some((recovered_sequence + 1, 2))
    );
    expected_values.push((8000, 8.0));
    assert_eq!(
        request_skip_wal_values(&engine, region_id).await,
        expected_values
    );
}

async fn request_skip_wal_values(engine: &MitoEngine, region_id: RegionId) -> Vec<(i64, f64)> {
    use datatypes::arrow::array::{Float64Array, TimestampMillisecondArray};

    let stream = engine
        .scan_to_stream(region_id, ScanRequest::default())
        .await
        .unwrap();
    let batches = RecordBatches::try_collect(stream).await.unwrap();
    let mut values = batches
        .iter()
        .flat_map(|batch| {
            let batch = batch.df_record_batch();
            let timestamps = batch
                .column(2)
                .as_any()
                .downcast_ref::<TimestampMillisecondArray>()
                .unwrap();
            let values = batch
                .column(1)
                .as_any()
                .downcast_ref::<Float64Array>()
                .unwrap();
            timestamps
                .values()
                .iter()
                .copied()
                .zip(values.values().iter().copied())
        })
        .collect::<Vec<_>>();
    values.sort_unstable_by_key(|(timestamp, _)| *timestamp);
    values
}

/// Restarts workers without closing regions, preserving WAL-only recovery coverage.
async fn restart_without_region_close(
    env: &mut TestEnv,
    engine: MitoEngine,
    flat_format: bool,
    region_id: RegionId,
    table_dir: String,
) -> MitoEngine {
    let engine = env
        .reopen_engine(
            engine,
            MitoConfig {
                default_flat_format: flat_format,
                ..Default::default()
            },
        )
        .await;
    engine
        .handle_request(
            region_id,
            RegionRequest::Open(RegionOpenRequest {
                engine: String::new(),
                table_dir,
                options: HashMap::new(),
                skip_wal_replay: false,
                path_type: PathType::Bare,
                checkpoint: None,
                requirements: Default::default(),
            }),
        )
        .await
        .unwrap();
    engine
}

/// Builds a bulk insert request for a region created by [CreateRequestBuilder]
/// with its default columns `(tag_0, field_0, ts)`.
pub(crate) fn build_bulk_insert_request(
    region_id: RegionId,
    num_rows: usize,
) -> RegionBulkInsertsRequest {
    let schema = Arc::new(Schema::new(vec![
        Field::new("tag_0", DataType::Utf8, true),
        Field::new("field_0", DataType::Float64, true),
        Field::new(
            "ts",
            DataType::Timestamp(TimeUnit::Millisecond, None),
            false,
        ),
    ]));
    let tag = Arc::new(StringArray::from_iter_values(
        (0..num_rows).map(|v| format!("a{v}")),
    )) as ArrayRef;
    let field = Arc::new(Float64Array::from_iter_values(
        (0..num_rows).map(|v| v as f64),
    )) as ArrayRef;
    let ts = Arc::new(TimestampMillisecondArray::from_iter_values(
        (0..num_rows).map(|v| v as i64 * 1000),
    )) as ArrayRef;
    let payload = DfRecordBatch::try_new(schema, vec![tag, field, ts]).unwrap();
    let (schema, record_batch) = encode_to_flight_data(payload.clone());

    RegionBulkInsertsRequest {
        skip_wal: false,
        region_id,
        payload,
        raw_data: ArrowIpc {
            schema: schema.data_header,
            data_header: record_batch.data_header,
            payload: record_batch.data_body,
        },
        partition_expr_version: None,
        aligned_schema_version: None,
    }
}

/// Builds a bulk insert request whose WAL entry can't be encoded. The batch
/// misses `field_0`, so the worker fills it and clears `raw_data`, and its
/// all-null dictionary `tag_0` column can't be encoded into a single IPC
/// message.
fn build_unencodable_bulk_insert_request(region_id: RegionId) -> RegionBulkInsertsRequest {
    let schema = Arc::new(Schema::new(vec![
        Field::new(
            "tag_0",
            DataType::Dictionary(Box::new(DataType::UInt32), Box::new(DataType::Utf8)),
            true,
        ),
        Field::new(
            "ts",
            DataType::Timestamp(TimeUnit::Millisecond, None),
            false,
        ),
    ]));
    let tag = Arc::new(DictionaryArray::<UInt32Type>::from_iter([None::<&str>])) as ArrayRef;
    let ts = Arc::new(TimestampMillisecondArray::from_iter_values([0])) as ArrayRef;
    let payload = DfRecordBatch::try_new(schema, vec![tag, ts]).unwrap();

    RegionBulkInsertsRequest {
        skip_wal: false,
        region_id,
        payload,
        // The worker clears it after filling the missing column.
        raw_data: ArrowIpc::default(),
        partition_expr_version: None,
        aligned_schema_version: None,
    }
}

async fn scan_num_rows(engine: &MitoEngine, region_id: RegionId) -> usize {
    let stream = engine
        .scan_to_stream(region_id, ScanRequest::default())
        .await
        .unwrap();
    let batches = RecordBatches::try_collect(stream).await.unwrap();
    batches.iter().map(|batch| batch.num_rows()).sum()
}

#[tokio::test]
async fn test_bulk_insert_encode_failure_keeps_worker_batch() {
    common_telemetry::init_default_ut_logging();

    let mut env = TestEnv::new().await;
    // A single worker so requests of all regions share one batch.
    let engine = env
        .create_engine(MitoConfig {
            num_workers: 1,
            ..Default::default()
        })
        .await;

    let blocker_region_id = RegionId::new(1, 1);
    let region_id = RegionId::new(1, 2);
    let other_region_id = RegionId::new(1, 3);
    for id in [blocker_region_id, region_id, other_region_id] {
        engine
            .handle_request(
                id,
                RegionRequest::Create(CreateRequestBuilder::new().build()),
            )
            .await
            .unwrap();
    }

    // Pauses the worker in a bulk write of the blocker region so the requests
    // below queue up and reach the worker as one batch.
    let mut barrier = arm_bulk_install_barrier(
        blocker_region_id,
        engine
            .get_region(blocker_region_id)
            .unwrap()
            .version_control
            .clone(),
    );
    let blocker_engine = engine.clone();
    let blocker = tokio::spawn(async move {
        blocker_engine
            .handle_request(
                blocker_region_id,
                RegionRequest::BulkInserts(build_bulk_insert_request(blocker_region_id, 1)),
            )
            .await
    });
    tokio::time::timeout(Duration::from_secs(10), barrier.wait_until_reached())
        .await
        .expect("bulk write never reached the install barrier");

    let mut receivers = Vec::new();
    for (id, request) in [
        (region_id, build_unencodable_bulk_insert_request(region_id)),
        (region_id, build_bulk_insert_request(region_id, 3)),
        (
            other_region_id,
            build_bulk_insert_request(other_region_id, 2),
        ),
    ] {
        let metadata = engine.inner.get_metadata(id).ok();
        let (request, receiver) = WorkerRequest::try_from_region_request(
            id,
            RegionRequest::BulkInserts(request),
            metadata,
        )
        .unwrap();
        engine
            .inner
            .workers
            .submit_to_worker(id, request)
            .await
            .unwrap();
        receivers.push(receiver);
    }
    barrier.release();
    assert_eq!(1, blocker.await.unwrap().unwrap().affected_rows);

    let [failed, same_region, other_region] = receivers.try_into().unwrap();
    let err = failed.await.unwrap().unwrap_err();
    assert_eq!(StatusCode::Unsupported, err.status_code(), "{err:?}");
    // Requests after the failed one in the same batch are still written.
    assert_eq!(3, same_region.await.unwrap().unwrap());
    assert_eq!(2, other_region.await.unwrap().unwrap());
    assert_eq!(3, scan_num_rows(&engine, region_id).await);
    assert_eq!(2, scan_num_rows(&engine, other_region_id).await);
}

#[tokio::test]
async fn test_manifest_scan_region_filter() {
    use datafusion_expr::{col, lit};
    use futures::StreamExt;

    let regions = 3;
    let files_per_region = 64;
    let mut env = TestEnv::new().await;
    let engine = env.create_engine(MitoConfig::default()).await;
    for number in 0..regions {
        add_manifest_scan_region(&engine, RegionId::new(11, number), files_per_region).await;
    }

    let target = RegionId::new(11, 1);
    let batch_size = 17;
    let mut reference = None;
    for pushed in [false, true] {
        let filters = if pushed {
            vec![col("region_id").eq(lit(target.as_u64()))]
        } else {
            vec![]
        };
        let mut stream = engine.scan_ssts_from_manifest(&filters, batch_size);
        let mut examined_entries = 0;
        let mut selected = Vec::new();
        while let Some(batch) = stream.next().await {
            assert!(batch.len() <= batch_size);
            examined_entries += batch.len();
            selected.extend(batch.into_iter().filter(|entry| entry.region_id == target));
        }
        assert_eq!(selected.len(), files_per_region);
        assert_eq!(
            examined_entries,
            if pushed {
                files_per_region
            } else {
                regions as usize * files_per_region
            }
        );
        selected.sort_unstable_by(|a, b| a.file_id.cmp(&b.file_id));
        if let Some(reference) = &reference {
            assert_eq!(&selected, reference);
        } else {
            reference = Some(selected);
        }
    }
    // Region pruning must happen before acquiring a manifest snapshot. Holding
    // another region's write lock would deadlock an unpruned enumeration.
    let unrelated = engine.get_region(RegionId::new(11, 0)).unwrap();
    let guard = unrelated.region_ctx.manifest_lock_for_test().write().await;
    // Node and directory predicates also reject candidates before opening any
    // manifest; otherwise the locked region would block these empty scans.
    for predicate in [
        col("node_id").is_not_null(),
        col("table_dir").eq(lit("missing/")),
    ] {
        let batches = tokio::time::timeout(
            Duration::from_secs(5),
            engine
                .scan_ssts_from_manifest(&[predicate], batch_size)
                .collect::<Vec<_>>(),
        )
        .await
        .expect("pruned scan must not acquire a manifest lock");
        assert!(batches.is_empty());
    }
    let filtered =
        engine.scan_ssts_from_manifest(&[col("region_id").eq(lit(target.as_u64()))], batch_size);
    let batches = tokio::time::timeout(Duration::from_secs(5), filtered.collect::<Vec<_>>())
        .await
        .expect("filtered scan must not acquire an unrelated manifest lock");
    assert_eq!(
        batches.iter().map(Vec::len).sum::<usize>(),
        files_per_region
    );
    drop(guard);

    let schema = store_api::sst_entry::ManifestSstEntry::schema();
    let projection = ["file_id", "min_ts"]
        .map(|name| {
            schema
                .column_schemas()
                .iter()
                .position(|c| c.name == name)
                .unwrap()
        })
        .to_vec();
    let mut projected = engine.scan_ssts_from_manifest_projected(
        &[col("region_id").eq(lit(target.as_u64()))],
        batch_size,
        Some(&projection),
    );
    let mut projected_entries = Vec::new();
    while let Some(batch) = projected.next().await {
        assert!(
            batch
                .iter()
                .all(|entry| entry.table_dir.is_empty() && entry.file_path.is_empty())
        );
        projected_entries.extend(batch);
    }
    projected_entries.sort_unstable_by(|a, b| a.file_id.cmp(&b.file_id));
    let builder = store_api::sst_entry::ManifestSstBatchBuilder::new(Arc::new(
        store_api::sst_entry::ManifestSstEntry::schema()
            .arrow_schema()
            .project(&projection)
            .unwrap(),
    ));
    let expected = builder.build(&reference.unwrap()).unwrap();
    let actual = builder.build(&projected_entries).unwrap();
    assert_eq!(actual, expected);
    assert!(
        engine
            .scan_ssts_from_manifest(&[col("region_id").eq(lit(0u64))], batch_size)
            .next()
            .await
            .is_none()
    );
}

/// Installs synthetic immutable file metadata without creating physical SSTs.
async fn add_manifest_scan_region(
    engine: &MitoEngine,
    region_id: RegionId,
    files_per_region: usize,
) {
    use crate::manifest::action::{RegionEdit, RegionMetaAction, RegionMetaActionList};
    use crate::sst::file::FileMeta;
    use store_api::storage::FileId;
    engine
        .handle_request(
            region_id,
            RegionRequest::Create(CreateRequestBuilder::new().build()),
        )
        .await
        .unwrap();
    let region = engine.get_region(region_id).unwrap();
    let edit = RegionEdit {
        files_to_add: (0..files_per_region)
            .map(|index| FileMeta {
                region_id,
                file_id: FileId::from_bytes(
                    (((region_id.region_number() as u128) << 64) | index as u128).to_be_bytes(),
                ),
                time_range: (
                    Timestamp::new_millisecond(index as i64),
                    Timestamp::new_millisecond(index as i64 + 1),
                ),
                file_size: 1024 + index as u64,
                ..Default::default()
            })
            .map(Into::into)
            .collect(),
        files_to_remove: vec![],
        timestamp_ms: None,
        compaction_time_window: None,
        flushed_entry_id: None,
        flushed_sequence: None,
        committed_sequence: None,
        ..Default::default()
    };
    region
        .region_ctx
        .manifest_lock_for_test()
        .write()
        .await
        .update(
            RegionMetaActionList::new(vec![RegionMetaAction::Edit(edit)]),
            false,
        )
        .await
        .unwrap();
}

#[tokio::test]
async fn test_manifest_scan_table_filter() {
    use datafusion_expr::{col, lit};
    use futures::StreamExt;
    use store_api::sst_entry::ManifestSstEntry;

    let mut env = TestEnv::new().await;
    let engine = env.create_engine(MitoConfig::default()).await;
    let target_regions = [RegionId::new(11, 0), RegionId::new(11, 1)];
    let unrelated_id = RegionId::new(12, 0);
    for region_id in target_regions.into_iter().chain([unrelated_id]) {
        add_manifest_scan_region(&engine, region_id, 3).await;
    }
    let mut expected = engine.all_ssts_from_manifest().await;
    expected.retain(|entry| entry.table_id == 11);
    expected.sort_unstable_by_key(|entry| (entry.region_id, entry.file_id.clone()));
    assert_eq!(expected.len(), 6);

    // A table predicate must exclude other tables before locking their manifests,
    // while keeping every region of the selected table (including the same number).
    let unrelated = engine.get_region(unrelated_id).unwrap();
    let guard = unrelated.region_ctx.manifest_lock_for_test().write().await;
    let batches = tokio::time::timeout(
        Duration::from_secs(5),
        engine
            .scan_ssts_from_manifest(&[col("table_id").eq(lit(11u32))], 2)
            .collect::<Vec<_>>(),
    )
    .await
    .expect("table filtering must not acquire another table's manifest lock");
    assert!(batches.iter().all(|batch| batch.len() <= 2));
    let mut actual = batches.into_iter().flatten().collect::<Vec<_>>();
    actual.sort_unstable_by_key(|entry| (entry.region_id, entry.file_id.clone()));
    assert_eq!(actual, expected);

    let schema = ManifestSstEntry::schema();
    let projection = ["region_id", "file_id"]
        .map(|name| {
            schema
                .column_schemas()
                .iter()
                .position(|column| column.name == name)
                .unwrap()
        })
        .to_vec();
    let batches = tokio::time::timeout(
        Duration::from_secs(5),
        engine
            .scan_ssts_from_manifest_projected(
                &[col("table_id").eq(lit(11u32))],
                2,
                Some(&projection),
            )
            .collect::<Vec<_>>(),
    )
    .await
    .expect("hidden table predicate must prune unrelated manifests");
    let mut actual = batches.into_iter().flatten().collect::<Vec<_>>();
    actual.sort_unstable_by_key(|entry| (entry.region_id, entry.file_id.clone()));
    let builder = store_api::sst_entry::ManifestSstBatchBuilder::new(Arc::new(
        ManifestSstEntry::schema()
            .arrow_schema()
            .project(&projection)
            .unwrap(),
    ));
    assert_eq!(
        builder.build(&actual).unwrap(),
        builder.build(&expected).unwrap()
    );
    drop(guard);
}

#[tokio::test]
async fn test_region_query_load_metrics_lifecycle() {
    use prometheus::core::Collector;
    use store_api::metrics::{REGION_LABEL, REGION_QUERY_CPU_TIME, REGION_QUERY_SCANNED_BYTES};
    use store_api::region_request::{RegionCloseRequest, RegionDropRequest};

    let mut env = TestEnv::with_prefix("query-load-metrics").await;
    let engine = env.create_engine(MitoConfig::default()).await;
    let region_id = RegionId::new(u32::MAX, 71);
    let other_id = RegionId::new(u32::MAX, 72);
    let request = CreateRequestBuilder::new().build();
    let record_load = |id: RegionId| {
        // MergeScan exports the Display form of the physical region ID.
        let label = id.to_string();
        for counter in [&*REGION_QUERY_CPU_TIME, &*REGION_QUERY_SCANNED_BYTES] {
            counter.with_label_values(&[&label]).inc();
        }
    };
    let assert_present = |id: RegionId, expected: bool| {
        let label = id.to_string();
        for counter in [&*REGION_QUERY_CPU_TIME, &*REGION_QUERY_SCANNED_BYTES] {
            // Looking up a counter by label would recreate a removed series.
            let present = counter.collect().iter().any(|family| {
                family.get_metric().iter().any(|metric| {
                    metric
                        .get_label()
                        .iter()
                        .any(|pair| pair.name() == REGION_LABEL && pair.value() == label)
                })
            });
            assert_eq!(present, expected, "{label}");
        }
    };
    for id in [region_id, other_id] {
        engine
            .handle_request(id, RegionRequest::Create(request.clone()))
            .await
            .unwrap();
        record_load(id);
        assert_present(id, true);
    }

    let old_region = engine.get_region(region_id).unwrap();
    engine
        .handle_request(
            region_id,
            RegionRequest::Close(RegionCloseRequest::default()),
        )
        .await
        .unwrap();
    assert_present(region_id, false);
    assert_present(other_id, true);

    reopen_region(&engine, region_id, request.table_dir, true, HashMap::new()).await;
    record_load(region_id);
    drop(old_region);
    assert_present(region_id, true);

    engine
        .handle_request(
            region_id,
            RegionRequest::Drop(RegionDropRequest {
                fast_path: false,
                force: false,
                partial_drop: false,
            }),
        )
        .await
        .unwrap();
    assert_present(region_id, false);
    assert_present(other_id, true);
    engine.stop().await.unwrap();
    assert_present(other_id, false);
}

#[tokio::test]
async fn test_region_query_load_metrics_survive_live_replacement() {
    use store_api::metrics::{
        REGION_QUERY_CPU_TIME, REGION_QUERY_SCANNED_BYTES, region_query_load_label,
    };
    use store_api::region_request::RegionCatchupRequest;

    let mut env = TestEnv::with_prefix("query-load-replacement").await;
    let engine = env.create_engine(MitoConfig::default()).await;
    let id = RegionId::new(u32::MAX, 73);
    let request = CreateRequestBuilder::new().build();
    let schema = rows_schema(&request);
    engine
        .handle_request(id, RegionRequest::Create(request))
        .await
        .unwrap();
    // A non-empty memtable makes the follower catchup reopen the live region.
    put_rows(
        &engine,
        id,
        Rows {
            schema,
            rows: build_rows(0, 1),
        },
    )
    .await;
    engine.set_region_role(id, RegionRole::Follower).unwrap();
    let old = engine.get_region(id).unwrap();
    let label = region_query_load_label(id);
    let labels = &[label.as_str()];
    REGION_QUERY_CPU_TIME.with_label_values(labels).inc_by(7);
    REGION_QUERY_SCANNED_BYTES
        .with_label_values(labels)
        .inc_by(43);

    engine
        .handle_request(id, RegionRequest::Catchup(RegionCatchupRequest::default()))
        .await
        .unwrap();
    assert!(!Arc::ptr_eq(&old, &engine.get_region(id).unwrap()));
    drop(old);
    // Reacquire both counters: a handle retained across removal still has its old value.
    assert_eq!(REGION_QUERY_CPU_TIME.with_label_values(labels).get(), 7);
    assert_eq!(
        REGION_QUERY_SCANNED_BYTES.with_label_values(labels).get(),
        43
    );
    engine.stop().await.unwrap();
}

#[tokio::test]
async fn test_region_manifest_size_metrics_lifecycle() {
    use crate::metrics::manifest_size::remove_region_manifest_size;
    use crate::metrics::manifest_size::tests::manifest_metric_sample;
    use store_api::region_request::{RegionCloseRequest, RegionDropRequest};

    let mut env = TestEnv::with_prefix("manifest-size-metrics").await;
    let engine = env.create_engine(MitoConfig::default()).await;
    let region_id = RegionId::new(u32::MAX, 7);
    remove_region_manifest_size(region_id);
    let request = CreateRequestBuilder::new().build();
    let table_dir = request.table_dir.clone();
    engine
        .handle_request(region_id, RegionRequest::Create(request.clone()))
        .await
        .unwrap();
    engine
        .get_region(region_id)
        .unwrap()
        .set_manifest_size_metric_threshold(0);
    let assert_sample = || {
        let expected = engine
            .get_region(region_id)
            .unwrap()
            .region_statistic()
            .manifest_size;
        assert!(expected > 0);
        assert_eq!(manifest_metric_sample(region_id), Some(expected as i64));
        expected
    };
    let initial = assert_sample();
    put_rows(
        &engine,
        region_id,
        Rows {
            schema: rows_schema(&request),
            rows: build_rows(0, 3),
        },
    )
    .await;
    flush_region(&engine, region_id, None).await;
    assert_ne!(assert_sample(), initial);
    let old_region = engine.get_region(region_id).unwrap();
    engine
        .handle_request(
            region_id,
            RegionRequest::Close(RegionCloseRequest::default()),
        )
        .await
        .unwrap();
    assert_eq!(manifest_metric_sample(region_id), None);
    reopen_region(&engine, region_id, table_dir, true, HashMap::new()).await;
    engine
        .get_region(region_id)
        .unwrap()
        .set_manifest_size_metric_threshold(0);
    assert_sample();
    drop(old_region);
    assert_sample();
    engine
        .handle_request(
            region_id,
            RegionRequest::Drop(RegionDropRequest {
                fast_path: false,
                force: false,
                partial_drop: false,
            }),
        )
        .await
        .unwrap();
    assert_eq!(manifest_metric_sample(region_id), None);
    let stop_id = RegionId::new(u32::MAX, 9);
    remove_region_manifest_size(stop_id);
    engine
        .handle_request(stop_id, RegionRequest::Create(request))
        .await
        .unwrap();
    let region = engine.get_region(stop_id).unwrap();
    region.set_manifest_size_metric_threshold(0);
    assert!(manifest_metric_sample(stop_id).is_some());
    engine.stop().await.unwrap();
    assert_eq!(manifest_metric_sample(stop_id), None);
}

#[tokio::test]
async fn test_region_manifest_size_metrics_failed_open() {
    use crate::metrics::manifest_size::remove_region_manifest_size;
    use crate::metrics::manifest_size::tests::manifest_metric_sample;
    use store_api::region_request::RegionCloseRequest;

    let id = RegionId::new(u32::MAX, 10);
    remove_region_manifest_size(id);
    let mut env = TestEnv::with_prefix("manifest-metric-failed-open").await;
    let engine = env.create_engine(MitoConfig::default()).await;
    let request = CreateRequestBuilder::new().build();
    let table_dir = request.table_dir.clone();
    engine
        .handle_request(id, RegionRequest::Create(request))
        .await
        .unwrap();
    let region = engine.get_region(id).unwrap();
    region.set_manifest_size_metric_threshold(0);
    assert!(manifest_metric_sample(id).is_some());
    let store = region.access_layer.object_store().clone();
    let dir = crate::manifest::storage::manifest_dir(&region.access_layer.build_region_dir(id));
    engine
        .handle_request(id, RegionRequest::Close(RegionCloseRequest::default()))
        .await
        .unwrap();
    assert_eq!(manifest_metric_sample(id), None);
    let entries = store.list(&dir).await.unwrap();
    let mut corrupted = 0;
    for entry in entries {
        if entry.metadata().is_file() {
            store.write(entry.path(), "invalid manifest").await.unwrap();
            corrupted += 1;
        }
    }
    assert!(corrupted > 0);
    assert!(
        engine
            .handle_request(
                id,
                RegionRequest::Open(RegionOpenRequest {
                    engine: String::new(),
                    table_dir,
                    options: HashMap::new(),
                    skip_wal_replay: true,
                    path_type: PathType::Bare,
                    checkpoint: None,
                    requirements: Default::default(),
                })
            )
            .await
            .is_err()
    );
    assert_eq!(manifest_metric_sample(id), None);
    engine.stop().await.unwrap();
}

/// Reads a real running compaction even while its owning worker is blocked.
#[tokio::test]
async fn test_inspect_compaction_tasks() {
    #[derive(Default)]
    struct InspectionListener {
        compaction: CompactionListener,
        block_write: AtomicBool,
        write_blocked: Notify,
        release_write: Notify,
    }

    #[async_trait]
    impl EventListener for InspectionListener {
        async fn on_merge_ssts_finished(&self, region_id: RegionId) {
            self.compaction.on_merge_ssts_finished(region_id).await;
        }

        async fn on_write_wal_end(&self) {
            if self.block_write.swap(false, Ordering::Relaxed) {
                self.write_blocked.notify_one();
                self.release_write.notified().await;
            }
        }
    }

    struct Release(Arc<InspectionListener>);

    impl Drop for Release {
        fn drop(&mut self) {
            self.0.release_write.notify_one();
            self.0.compaction.wake();
        }
    }

    let listener = Arc::new(InspectionListener::default());
    let release = Release(listener.clone());
    let mut env = TestEnv::with_prefix("inspect-compaction")
        .await
        .with_node_id(42);
    let engine = env
        .create_engine_with(
            MitoConfig {
                min_compaction_interval: Duration::from_secs(3600),
                ..Default::default()
            },
            None,
            Some(listener.clone()),
            None,
        )
        .await;
    let region_id = RegionId::new(123, 1);
    let request = CreateRequestBuilder::new()
        .insert_option("compaction.type", "twcs")
        .insert_option("compaction.twcs.trigger_file_num", "100")
        .build();
    let schema = rows_schema(&request);
    engine
        .handle_request(region_id, RegionRequest::Create(request))
        .await
        .unwrap();
    assert!(
        engine
            .inspect_compaction_tasks(&[])
            .await
            .unwrap()
            .is_empty()
    );
    for _ in 0..2 {
        put_rows(
            &engine,
            region_id,
            Rows {
                schema: schema.clone(),
                rows: build_rows(0, 2),
            },
        )
        .await;
        flush_region(&engine, region_id, None).await;
    }
    let compact = {
        let engine = engine.clone();
        tokio::spawn(async move {
            engine
                .handle_request(
                    region_id,
                    RegionRequest::Compact(RegionCompactRequest {
                        options: Options::StrictWindow(StrictWindow {
                            window_seconds: 3600,
                        }),
                        ..Default::default()
                    }),
                )
                .await
                .unwrap()
        })
    };
    tokio::time::timeout(
        Duration::from_secs(20),
        listener.compaction.wait_handle_finished(),
    )
    .await
    .unwrap();
    let tasks = tokio::time::timeout(
        Duration::from_secs(10),
        engine.inspect_compaction_tasks(&[]),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(tasks.len(), 1);
    let task = &tasks[0];
    assert_eq!(task.region_id, region_id);
    assert_eq!(task.table_id, region_id.table_id());
    assert_eq!(task.node_id, Some(42));
    assert_eq!(task.state.as_ref(), "running");
    assert_eq!(task.phase.as_ref(), "executing");
    assert_eq!(task.trigger_type.as_ref(), "manual");

    let context = SessionContext::new();
    context
        .register_table(
            "compaction_tasks",
            Arc::new(EmptyTable::new(
                CompactionTaskEntry::schema().arrow_schema().clone(),
            )),
        )
        .unwrap();
    for (column, value) in [("node_id", 42), ("region_id", region_id.as_u64())] {
        for (predicate, expected_count) in [
            (format!("{column} = {value}"), 1),
            (format!("{column} = {}", value + 1), 0),
            (format!("{value} = {column}"), 1),
            (format!("{} = {column}", value + 1), 0),
            (format!("{value} <= {column}"), 1),
            (format!("{value} < {column}"), 0),
        ] {
            let sql = format!("SELECT * FROM compaction_tasks WHERE {predicate}");
            let state = context.state();
            let plan = state.create_logical_plan(&sql).await.unwrap();
            let optimized = state.optimize(&plan).unwrap();
            let mut filters = Vec::new();
            optimized
                .apply(|plan| {
                    if let LogicalPlan::Filter(filter) = plan {
                        filters.push(filter.predicate.clone());
                    }
                    Ok(TreeNodeRecursion::Continue)
                })
                .unwrap();
            assert_eq!(filters.len(), 1, "{sql}");
            let mut has_decimal_cast = false;
            filters[0]
                .apply(|expr| {
                    if let Expr::Cast(cast) = expr {
                        has_decimal_cast |= matches!(cast.expr.as_ref(), Expr::Column(_))
                            && cast.field.data_type() == &DataType::Decimal128(20, 0);
                    }
                    Ok(TreeNodeRecursion::Continue)
                })
                .unwrap();
            assert!(!has_decimal_cast, "{sql}: {}", filters[0]);

            // The engine must prune these predicates without a residual SQL filter.
            let actual = engine.inspect_compaction_tasks(&filters).await.unwrap();
            assert_eq!(actual.len(), expected_count, "{sql}");
            if let Some(actual) = actual.first() {
                assert_eq!(actual.task_id, task.task_id, "{sql}");
                assert_eq!(actual.region_id, region_id, "{sql}");
                assert_eq!(actual.node_id, Some(42), "{sql}");
            }
        }
    }
    // This hook runs on the region worker, unlike the background compaction gate.
    listener.block_write.store(true, Ordering::Relaxed);
    let write = {
        let engine = engine.clone();
        tokio::spawn(async move {
            put_rows(
                &engine,
                region_id,
                Rows {
                    schema,
                    rows: build_rows(2, 3),
                },
            )
            .await;
        })
    };
    tokio::time::timeout(Duration::from_secs(10), listener.write_blocked.notified())
        .await
        .unwrap();
    let blocked_worker_tasks = tokio::time::timeout(
        Duration::from_secs(10),
        engine.inspect_compaction_tasks(&[]),
    )
    .await
    .expect("inspection must not wait for the blocked region worker")
    .unwrap();
    assert_eq!(blocked_worker_tasks.len(), 1);
    assert_eq!(blocked_worker_tasks[0].task_id, task.task_id);
    assert_eq!(blocked_worker_tasks[0].region_id, region_id);
    assert_eq!(blocked_worker_tasks[0].state.as_ref(), "running");
    assert!(!write.is_finished());

    drop(release);
    tokio::time::timeout(Duration::from_secs(10), write)
        .await
        .unwrap()
        .unwrap();
    tokio::time::timeout(Duration::from_secs(20), compact)
        .await
        .unwrap()
        .unwrap();
    tokio::time::timeout(Duration::from_secs(10), async {
        while !engine
            .inspect_compaction_tasks(&[])
            .await
            .unwrap()
            .is_empty()
        {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    engine.stop().await.unwrap();
}

/// Exercises cancellation through Handle before and after the commit boundary.
#[rstest]
#[case(false)]
#[case(true)]
#[tokio::test]
async fn test_cancel_compaction_task(#[case] commit_gate: bool) {
    fn cancel_request(task_id: &str) -> RegionRequest {
        RegionRequest::CancelCompaction(store_api::region_request::RegionCancelCompactionRequest {
            task_id: task_id.to_string(),
        })
    }

    struct CancellationListener {
        commit_gate: bool,
        gate: CompactionListener,
    }
    #[async_trait]
    impl EventListener for CancellationListener {
        async fn on_merge_ssts_finished(&self, region_id: RegionId) {
            if !self.commit_gate {
                self.gate.on_merge_ssts_finished(region_id).await;
            }
        }
        async fn on_compaction_commit_begin(&self, region_id: RegionId) {
            if self.commit_gate {
                self.gate.on_merge_ssts_finished(region_id).await;
            }
        }
    }
    struct Release(Arc<CancellationListener>);
    impl Drop for Release {
        fn drop(&mut self) {
            self.0.gate.wake();
        }
    }
    let listener = Arc::new(CancellationListener {
        commit_gate,
        gate: CompactionListener::default(),
    });
    let release = Release(listener.clone());
    let mut env = TestEnv::with_prefix("cancel-compaction-task").await;
    let engine = env
        .create_engine_with(
            MitoConfig {
                min_compaction_interval: Duration::from_secs(3600),
                ..Default::default()
            },
            None,
            Some(listener.clone()),
            None,
        )
        .await;
    let region_id = RegionId::new(124, 1);
    let request = CreateRequestBuilder::new()
        .insert_option("compaction.type", "twcs")
        .insert_option("compaction.twcs.trigger_file_num", "100")
        .build();
    let schema = rows_schema(&request);
    engine
        .handle_request(region_id, RegionRequest::Create(request))
        .await
        .unwrap();
    for _ in 0..2 {
        put_rows(
            &engine,
            region_id,
            Rows {
                schema: schema.clone(),
                rows: build_rows(0, 2),
            },
        )
        .await;
        flush_region(&engine, region_id, None).await;
    }
    let compact = {
        let engine = engine.clone();
        tokio::spawn(async move {
            engine
                .handle_request(
                    region_id,
                    RegionRequest::Compact(RegionCompactRequest {
                        options: Options::StrictWindow(StrictWindow {
                            window_seconds: 3600,
                        }),
                        ..Default::default()
                    }),
                )
                .await
        })
    };
    tokio::time::timeout(
        Duration::from_secs(20),
        listener.gate.wait_handle_finished(),
    )
    .await
    .unwrap();
    let tasks = engine.inspect_compaction_tasks(&[]).await.unwrap();
    assert_eq!(tasks.len(), 1);
    assert_eq!(
        engine
            .handle_request(region_id, cancel_request("stale"))
            .await
            .unwrap()
            .affected_rows,
        0
    );
    for _ in 0..2 {
        let actual = tokio::time::timeout(
            Duration::from_secs(10),
            engine.handle_request(region_id, cancel_request(&tasks[0].task_id)),
        )
        .await
        .unwrap();
        if commit_gate {
            assert_eq!(
                actual.unwrap_err().status_code(),
                StatusCode::InvalidArguments
            );
        } else {
            assert_eq!(actual.unwrap().affected_rows, 1);
        }
    }
    assert_eq!(
        engine.inspect_compaction_tasks(&[]).await.unwrap()[0]
            .state
            .as_ref(),
        if commit_gate { "running" } else { "cancelling" }
    );
    drop(release);
    let result = tokio::time::timeout(Duration::from_secs(20), compact)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(result.is_err(), !commit_gate);
    tokio::time::timeout(Duration::from_secs(10), async {
        while !engine
            .inspect_compaction_tasks(&[])
            .await
            .unwrap()
            .is_empty()
        {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert_eq!(
        engine
            .handle_request(region_id, cancel_request(&tasks[0].task_id))
            .await
            .unwrap()
            .affected_rows,
        0
    );
    engine.stop().await.unwrap();
}

#[tokio::test]
async fn test_compaction_progress_follows_the_installed_files() {
    use crate::metrics::compaction_progress::tests::{
        layout_metric_sample, progress_metric_sample,
    };
    use store_api::region_request::RegionTruncateRequest;

    let mut env = TestEnv::new().await;
    let engine = env.create_engine(MitoConfig::default()).await;
    let region_id = RegionId::new(u32::MAX, 13);
    let create = CreateRequestBuilder::new().build();
    let schema = rows_schema(&create);
    engine
        .handle_request(region_id, RegionRequest::Create(create))
        .await
        .unwrap();

    // An empty region is converged, and the gauge carries the same value.
    let progress = |engine: &MitoEngine| {
        engine
            .get_region_statistic(region_id)
            .and_then(|statistic| statistic.compaction_progress)
    };
    assert_eq!(Some(1.0), progress(&engine));
    assert_eq!(Some(1.0), progress_metric_sample(region_id));
    assert_eq!(Some((0.0, 0.0)), layout_metric_sample(region_id, 0));
    assert_eq!(Some((0.0, 0.0)), layout_metric_sample(region_id, 1));

    put_rows(
        &engine,
        region_id,
        Rows {
            schema: schema.clone(),
            rows: build_rows_for_key("a", 0, 10, 0),
        },
    )
    .await;
    flush_region(&engine, region_id, None).await;

    // One visible level-0 file is pending even below the merge trigger.
    assert_eq!(Some(0.0), progress(&engine));
    assert_eq!(Some(0.0), progress_metric_sample(region_id));
    // The raw levels behind the ratio are published beside it.
    let (l0_files, l0_bytes) = layout_metric_sample(region_id, 0).unwrap();
    assert!(l0_files >= 1.0);
    assert!(l0_bytes > 0.0);
    assert_eq!(Some((0.0, 0.0)), layout_metric_sample(region_id, 1));

    // A second flush keeps the ratio at zero.
    put_rows(
        &engine,
        region_id,
        Rows {
            schema: schema.clone(),
            rows: build_rows_for_key("b", 10, 20, 1),
        },
    )
    .await;
    flush_region(&engine, region_id, None).await;
    assert_eq!(Some(0.0), progress(&engine));

    // Truncating every file converges without waiting for a background task.
    engine
        .handle_request(
            region_id,
            RegionRequest::Truncate(RegionTruncateRequest::All),
        )
        .await
        .unwrap();
    assert_eq!(Some(1.0), progress(&engine));
    assert_eq!(Some(1.0), progress_metric_sample(region_id));
    assert_eq!(Some((0.0, 0.0)), layout_metric_sample(region_id, 0));
    assert_eq!(Some((0.0, 0.0)), layout_metric_sample(region_id, 1));
}

#[tokio::test]
async fn test_sst_layout_metric_lifecycle() {
    use crate::metrics::compaction_progress::remove_region_sst_layout_metrics;
    use crate::metrics::compaction_progress::tests::{
        layout_metric_sample, progress_metric_sample,
    };
    use store_api::region_request::{RegionCloseRequest, RegionDropRequest};

    let mut env = TestEnv::with_prefix("compaction-progress-metric").await;
    let engine = env.create_engine(MitoConfig::default()).await;
    let region_id = RegionId::new(u32::MAX, 14);
    remove_region_sst_layout_metrics(region_id);
    let request = CreateRequestBuilder::new().build();
    let table_dir = request.table_dir.clone();
    engine
        .handle_request(region_id, RegionRequest::Create(request))
        .await
        .unwrap();
    assert_eq!(Some(1.0), progress_metric_sample(region_id));
    assert_eq!(Some((0.0, 0.0)), layout_metric_sample(region_id, 0));

    let old_region = engine.get_region(region_id).unwrap();
    engine
        .handle_request(
            region_id,
            RegionRequest::Close(RegionCloseRequest::default()),
        )
        .await
        .unwrap();
    assert_eq!(None, progress_metric_sample(region_id));
    assert_eq!(None, layout_metric_sample(region_id, 0));
    // Releasing an instance that already released its series is harmless.
    old_region.deactivate_sst_layout_metrics();
    assert_eq!(None, progress_metric_sample(region_id));
    assert_eq!(None, layout_metric_sample(region_id, 0));

    reopen_region(&engine, region_id, table_dir, true, HashMap::new()).await;
    assert_eq!(Some(1.0), progress_metric_sample(region_id));
    // The closed instance can no longer remove the reopened instance's series.
    old_region.deactivate_sst_layout_metrics();
    assert_eq!(Some(1.0), progress_metric_sample(region_id));
    assert_eq!(Some((0.0, 0.0)), layout_metric_sample(region_id, 0));

    // A layout install of the live instance publishes its new value.
    put_rows(
        &engine,
        region_id,
        Rows {
            schema: rows_schema(&CreateRequestBuilder::new().build()),
            rows: build_rows(0, 3),
        },
    )
    .await;
    flush_region(&engine, region_id, None).await;
    assert_eq!(Some(0.0), progress_metric_sample(region_id));
    assert!(
        layout_metric_sample(region_id, 0)
            .is_some_and(|(files, bytes)| files >= 1.0 && bytes > 0.0)
    );

    let drop_id = RegionId::new(u32::MAX, 15);
    remove_region_sst_layout_metrics(drop_id);
    engine
        .handle_request(
            drop_id,
            RegionRequest::Create(CreateRequestBuilder::new().build()),
        )
        .await
        .unwrap();
    assert_eq!(Some(1.0), progress_metric_sample(drop_id));
    engine
        .handle_request(
            drop_id,
            RegionRequest::Drop(RegionDropRequest {
                fast_path: false,
                force: false,
                partial_drop: false,
            }),
        )
        .await
        .unwrap();
    assert_eq!(None, progress_metric_sample(drop_id));
    assert_eq!(None, layout_metric_sample(drop_id, 0));

    let stop_id = RegionId::new(u32::MAX, 16);
    remove_region_sst_layout_metrics(stop_id);
    engine
        .handle_request(
            stop_id,
            RegionRequest::Create(CreateRequestBuilder::new().build()),
        )
        .await
        .unwrap();
    assert_eq!(Some(1.0), progress_metric_sample(stop_id));
    engine.stop().await.unwrap();
    assert_eq!(None, progress_metric_sample(stop_id));
    assert_eq!(None, layout_metric_sample(stop_id, 0));
}
