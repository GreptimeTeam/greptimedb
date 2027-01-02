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

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::time::Duration;

use api::helper::encode_json_value;
use api::v1::helper::row;
use api::v1::region::{StrictWindow, compact_request};
use api::v1::value::ValueData;
use api::v1::{ArrowIpc, ColumnDataType, Rows, SemanticType, WriteHint};
use arrow_schema::extension::ExtensionType;
use async_trait::async_trait;
use common_base::readable_size::ReadableSize;
use common_error::ext::{ErrorExt, WhateverResult};
use common_error::status_code::StatusCode;
use common_recordbatch::{DfRecordBatch, RecordBatches, SendableRecordBatchStream};
use common_test_util::flight::encode_to_flight_data;
use common_time::Timestamp;
use datafusion::physical_plan::expressions::{
    BinaryExpr, Column, DynamicFilterPhysicalExpr, lit as physical_lit,
};
use datafusion::physical_plan::metrics::ExecutionPlanMetricsSet;
use datafusion::physical_plan::{VerboseDisplay, displayable};
use datafusion_common::ScalarValue;
use datafusion_expr::{Operator, col, lit};
use datatypes::arrow::array::{
    ArrayRef, AsArray, Float64Array, StringArray, TimestampMillisecondArray,
};
use datatypes::arrow::datatypes::{
    DataType, Field, Float64Type, Schema, TimeUnit, TimestampMillisecondType, UInt32Type,
    UInt64Type,
};
use datatypes::extension::json::{Json2ExtensionType, JsonMetadata};
use datatypes::json::JsonSettings;
use datatypes::json::value::JsonValue;
use datatypes::prelude::ConcreteDataType;
use datatypes::schema::ColumnSchema;
use datatypes::types::json_type::{JsonNativeType, JsonObjectType};
use datatypes::vectors::json::array::JsonArray;
use futures::TryStreamExt;
use serde_json::json;
use store_api::codec::PrimaryKeyEncoding;
use store_api::metadata::ColumnMetadata;
use store_api::metric_engine_consts::PRIMARY_KEY_ENCODING;
use store_api::region_engine::{PrepareRequest, RegionEngine, RegionScanner};
use store_api::region_request::{
    AddColumn, AlterKind, RegionAlterRequest, RegionBulkInsertsRequest, RegionCompactRequest,
    RegionOpenRequest, RegionPutRequest, RegionRequest, SetRegionOption,
};
use store_api::storage::consts::PRIMARY_KEY_COLUMN_NAME;
use store_api::storage::{
    FileId, JsonKeyProjection, RegionId, ScanReadPolicy, ScanRequest, TimeSeriesDistribution,
    TimeSeriesRowSelector,
};
use table::table::scan::RegionScanExec;

use crate::cache::CacheStrategy;
use crate::config::MitoConfig;
use crate::engine::listener::EventListener;
use crate::error::Error;
use crate::manifest::action::RegionEdit;
use crate::read::read_columns::ReadColumns;
use crate::read::scan_region::Scanner;
use crate::series_index::format::FormatReader;
use crate::sst::file::{FileHandle, FileMeta};
use crate::test_util;
use crate::test_util::batch_util::sort_batches_and_print;
use crate::test_util::sst_util::{new_sparse_primary_key, sst_region_metadata_with_encoding};
use crate::test_util::{
    CreateRequestBuilder, TestEnv, build_series_index_request, reopen_region,
    sparse_metric_create_request,
};

#[tokio::test]
async fn test_scan_replica_requirement() -> WhateverResult<()> {
    use common_error::ext::RetryHint;
    use store_api::region_engine::RegionRole;
    use store_api::storage::ReplicaRequirement;

    let mut env = TestEnv::new().await;
    let engine = env.create_engine(MitoConfig::default()).await;
    let region_id = RegionId::new(1024, 0);
    engine
        .handle_request(
            region_id,
            RegionRequest::Create(sparse_metric_create_request("flat")),
        )
        .await?;
    let request = ScanRequest {
        replica_requirement: ReplicaRequirement::Leader,
        ..Default::default()
    };
    let scan = engine.scan_region(region_id, request.clone())?;
    engine.set_region_role(region_id, RegionRole::Follower)?;
    // Demotion affects new snapshots only.
    scan.scanner().await?;
    engine.scan_region(region_id, ScanRequest::default())?;
    let Err(err) = engine.scan_region(region_id, request) else {
        panic!("follower accepted a leader scan");
    };
    assert_eq!(err.status_code(), StatusCode::RegionNotReady);
    assert_eq!(err.retry_hint(), RetryHint::RetryAfterRouteRefresh);
    Ok(())
}

#[tokio::test]
async fn test_sparse_upsert_after_adding_nullable_tag() -> WhateverResult<()> {
    check_sparse_upsert_after_adding_nullable_tag("flat").await
}

#[tokio::test]
async fn test_narthex_sparse_upsert_after_adding_nullable_tag() -> WhateverResult<()> {
    check_sparse_upsert_after_adding_nullable_tag("narthex").await
}

/// A Narthex region refuses a native histogram sample too large for one samples chunk before it
/// accepts the write, so flushes never meet a sample they cannot store.
#[tokio::test]
async fn test_narthex_rejects_oversized_histogram_sample() -> WhateverResult<()> {
    use api::greptime_proto::io::prometheus::write::v2::histogram::Count;
    use api::greptime_proto::io::prometheus::write::v2::{BucketSpan, Histogram};
    use api::v1::{Row, Value};
    use common_query::native_histogram::{
        encode_native_histogram, native_histogram_column_schema, native_histogram_value_type,
    };
    use store_api::region_request::RegionPutRequest;

    let mut env = TestEnv::new().await;
    let engine = env.create_engine(MitoConfig::default()).await;
    let region_id = RegionId::new(1024, 0);
    let mut request = sparse_metric_create_request("narthex");
    let field = request
        .column_metadatas
        .iter_mut()
        .find(|c| c.semantic_type == SemanticType::Field)
        .unwrap();
    field.column_schema = ColumnSchema::new(
        field.column_schema.name.clone(),
        native_histogram_value_type().clone(),
        true,
    );
    let field = field.column_schema.name.clone();
    engine
        .handle_request(region_id, RegionRequest::Create(request))
        .await?;
    let metadata = engine.get_region(region_id).unwrap().metadata();
    let key = new_sparse_primary_key(&["api"], &metadata, 42, 7);
    let mut histogram_schema = native_histogram_column_schema().unwrap();
    histogram_schema.column_name = field;
    let put = |buckets: u32| {
        let mut deltas = vec![0; buckets as usize];
        deltas[0] = 1;
        // Custom buckets: exponential bucket indexes are bounded, custom bounds are not.
        let histogram = Histogram {
            schema: -53,
            custom_values: (1..buckets).map(f64::from).collect(),
            count: Some(Count::CountInt(u64::from(buckets))),
            positive_spans: vec![BucketSpan {
                offset: 0,
                length: buckets,
            }],
            positive_deltas: deltas,
            timestamp: 1000,
            ..Default::default()
        };
        let schema = vec![
            api::v1::ColumnSchema {
                column_name: "__primary_key".into(),
                datatype: ColumnDataType::Binary as i32,
                semantic_type: SemanticType::Tag as i32,
                ..Default::default()
            },
            api::v1::ColumnSchema {
                column_name: "ts".into(),
                datatype: ColumnDataType::TimestampMillisecond as i32,
                semantic_type: SemanticType::Timestamp as i32,
                ..Default::default()
            },
            histogram_schema.clone(),
        ];
        let values = [
            ValueData::BinaryValue(key.clone()),
            ValueData::TimestampMillisecondValue(1000),
            encode_native_histogram(&histogram).unwrap(),
        ]
        .into_iter()
        .map(|value| Value {
            value_data: Some(value),
        })
        .collect();
        RegionRequest::Put(RegionPutRequest {
            rows: Rows {
                schema,
                rows: vec![Row { values }],
            },
            hint: Some(WriteHint {
                primary_key_encoding: api::v1::PrimaryKeyEncoding::Sparse.into(),
            }),
            skip_wal: false,
            partition_expr_version: None,
        })
    };
    let Err(error) = engine.handle_request(region_id, put(100_000)).await else {
        panic!("an oversized histogram sample must be refused");
    };
    assert!(error.to_string().contains("chunk limit"), "{error}");
    engine.handle_request(region_id, put(8)).await?;
    test_util::flush_region(&engine, region_id, None).await;
    let rows = RecordBatches::try_collect(
        engine
            .scan_to_stream(region_id, ScanRequest::default())
            .await?,
    )
    .await?;
    assert_eq!(1, rows.iter().map(|b| b.num_rows()).sum::<usize>());
    Ok(())
}

/// The bulk path refuses an oversized native histogram sample before its WAL entry or memtable
/// write, while a sample that fits takes the same path to the memtable and a flushed file.
#[tokio::test]
async fn test_narthex_bulk_rejects_oversized_histogram_sample() -> WhateverResult<()> {
    use common_query::native_histogram::native_histogram_value_type;
    use datatypes::arrow::array::Array;

    use crate::series_index::samples::{TestHistogram, histogram_array};

    let mut env = TestEnv::new().await;
    let engine = env.create_engine(MitoConfig::default()).await;
    let region_id = RegionId::new(1024, 0);
    let mut request = sparse_metric_create_request("narthex");
    let table_dir = request.table_dir.clone();
    let field = request
        .column_metadatas
        .iter_mut()
        .find(|c| c.semantic_type == SemanticType::Field)
        .unwrap();
    field.column_schema = ColumnSchema::new(
        field.column_schema.name.clone(),
        native_histogram_value_type().clone(),
        true,
    );
    let field = field.column_schema.name.clone();
    engine
        .handle_request(region_id, RegionRequest::Create(request))
        .await?;
    let metadata = engine.get_region(region_id).unwrap().metadata();
    let key = new_sparse_primary_key(&["api"], &metadata, 42, 7);
    let bulk = |buckets: u32, ts: i64| {
        let histogram = histogram_array(&[Some(TestHistogram {
            schema: -53,
            custom_values: Some((1..buckets).map(f64::from).collect()),
            positive_spans: vec![(0, buckets as i32)],
            floats: Some((f64::from(buckets), 0.0, vec![1.0; buckets as usize], vec![])),
            ..Default::default()
        })]);
        let schema = Arc::new(Schema::new(vec![
            Field::new("__primary_key", DataType::Binary, false),
            Field::new(
                "ts",
                DataType::Timestamp(TimeUnit::Millisecond, None),
                false,
            ),
            Field::new(&field, histogram.data_type().clone(), true),
        ]));
        let payload = DfRecordBatch::try_new(
            schema,
            vec![
                Arc::new(datatypes::arrow::array::BinaryArray::from_iter_values([
                    key.as_slice(),
                ])) as ArrayRef,
                Arc::new(TimestampMillisecondArray::from_iter_values([ts])),
                Arc::new(histogram),
            ],
        )
        .unwrap();
        let (schema, record_batch) = encode_to_flight_data(payload.clone());
        RegionRequest::BulkInserts(RegionBulkInsertsRequest {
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
        })
    };
    let Err(error) = engine.handle_request(region_id, bulk(100_000, 1000)).await else {
        panic!("an oversized histogram sample must be refused");
    };
    assert!(error.to_string().contains("chunk limit"), "{error}");
    engine.handle_request(region_id, bulk(8, 2000)).await?;
    let rows = |engine: crate::engine::MitoEngine| async move {
        let batches = RecordBatches::try_collect(
            engine
                .scan_to_stream(region_id, ScanRequest::default())
                .await
                .unwrap(),
        )
        .await
        .unwrap();
        batches.iter().map(|b| b.num_rows()).sum::<usize>()
    };
    // The replayed WAL holds the accepted sample only.
    reopen_region(&engine, region_id, table_dir, true, HashMap::new()).await;
    assert_eq!(1, rows(engine.clone()).await);
    test_util::flush_region(&engine, region_id, None).await;
    assert_eq!(1, rows(engine.clone()).await);
    Ok(())
}

#[tokio::test]
async fn test_narthex_series_index_survives_added_label() -> WhateverResult<()> {
    let reads = Arc::new(std::sync::Mutex::new(Vec::new()));
    let captured = reads.clone();
    let layer = object_store::layers::mock::MockLayerBuilder::default()
        .reader_factory(Arc::new(move |path, _, inner| {
            if path.ends_with(".series") {
                captured.lock().unwrap().push(path.to_owned());
            }
            inner
        }))
        .build()
        .unwrap();
    let mut env = TestEnv::new().await.with_mock_layer(layer);
    let engine = env
        .create_engine(MitoConfig {
            schedule_compaction_after_edit: false,
            sst_meta_cache_size: ReadableSize(0),
            ..Default::default()
        })
        .await;
    let id = RegionId::new(1024, 0);
    engine
        .handle_request(
            id,
            RegionRequest::Create(sparse_metric_create_request("narthex")),
        )
        .await?;
    let region = engine.get_region(id).unwrap();
    let old = new_sparse_primary_key(&["old"], &region.metadata(), 42, 7);
    engine
        .handle_request(id, test_util::sparse_metric_put(old, 1000, Some(1.0)))
        .await?;
    test_util::flush_region(&engine, id, None).await;
    engine
        .handle_request(id, build_series_index_request())
        .await?;
    let snapshot = region.version();
    let index = snapshot.ssts.series_indexes().values().next().unwrap();
    let part = index
        .meta_ref()
        .narthex_objects(&region.access_layer.build_region_dir(id))
        .unwrap()
        .into_iter()
        .find(|(path, _)| path.ends_with(".series"))
        .unwrap()
        .0;
    engine
        .handle_request(
            id,
            RegionRequest::Alter(RegionAlterRequest {
                kind: AlterKind::AddColumns {
                    columns: vec![AddColumn {
                        column_metadata: ColumnMetadata {
                            column_schema: ColumnSchema::new(
                                "tag_1",
                                ConcreteDataType::string_datatype(),
                                true,
                            ),
                            semantic_type: SemanticType::Tag,
                            column_id: 3,
                        },
                        location: None,
                    }],
                },
            }),
        )
        .await?;
    let new = new_sparse_primary_key(&["new", "west"], &region.metadata(), 42, 8);
    engine
        .handle_request(id, test_util::sparse_metric_put(new, 2000, Some(2.0)))
        .await?;
    test_util::flush_region(&engine, id, None).await;
    engine
        .handle_request(id, build_series_index_request())
        .await?;
    assert!(
        region
            .version()
            .ssts
            .series_indexes()
            .contains_key(&index.meta_ref().file_id)
    );
    for (filter, label) in [
        (col("tag_1").eq(lit("west")), "new"),
        (col("tag_1").is_null().or(col("tag_1").eq(lit(""))), "old"),
    ] {
        reads.lock().unwrap().clear();
        let batches = RecordBatches::try_collect(
            engine
                .scan_to_stream(
                    id,
                    ScanRequest {
                        filters: vec![filter],
                        ..Default::default()
                    },
                )
                .await?,
        )
        .await?;
        assert_eq!(1, batches.iter().map(|b| b.num_rows()).sum::<usize>());
        assert!(batches.pretty_print()?.contains(label));
        assert!(
            reads
                .lock()
                .unwrap()
                .iter()
                .any(|p| p.trim_start_matches('/') == part.trim_start_matches('/'))
        );
    }
    engine.stop().await?;
    Ok(())
}

#[tokio::test]
async fn test_parquet_region_rejects_manual_series_build() -> WhateverResult<()> {
    let mut env = TestEnv::new().await;
    let engine = env
        .create_engine(MitoConfig {
            ..Default::default()
        })
        .await;
    let id = RegionId::new(1024, 0);
    engine
        .handle_request(
            id,
            RegionRequest::Create(sparse_metric_create_request("flat")),
        )
        .await?;
    let error = engine
        .handle_request(id, build_series_index_request())
        .await
        .unwrap_err();
    assert!(error.to_string().contains("Narthex"));
    engine.stop().await?;
    Ok(())
}

async fn check_sparse_upsert_after_adding_nullable_tag(format: &str) -> WhateverResult<()> {
    let mut env = TestEnv::new().await;
    let engine = env.create_engine(MitoConfig::default()).await;
    let region_id = RegionId::new(1024, 0);
    let request = sparse_metric_create_request(format);
    let table_dir = request.table_dir.clone();
    let mut encoded = None;
    engine
        .handle_request(region_id, RegionRequest::Create(request))
        .await?;
    let metadata = engine.get_region(region_id).unwrap().metadata();
    let key = new_sparse_primary_key(&["api"], &metadata, 42, 7);
    let put = |value| test_util::sparse_metric_put(key.clone(), 1000, Some(value));
    engine.handle_request(region_id, put(1.0)).await?;
    if format == "narthex" {
        engine.handle_request(region_id, put(1.0)).await?;
        for memtable in engine
            .find_region(region_id)
            .unwrap()
            .version()
            .memtables
            .list_memtables()
        {
            memtable.compact(false)?;
            let ranges = memtable.ranges(None, crate::memtable::RangesOptions::default())?;
            assert_eq!(ranges.ranges.len(), 1);
            let range = ranges.ranges.values().next().unwrap();
            let crate::memtable::EncodedData::Narthex(part) = range.encoded().unwrap().data else {
                panic!("expected a native encoded range");
            };
            encoded = Some(part);
            let decoded = range
                .build_record_batch_iter(None, None)?
                .collect::<crate::error::Result<Vec<_>>>()?;
            assert_eq!(
                decoded.iter().map(|batch| batch.num_rows()).sum::<usize>(),
                1
            );
        }
    }
    if format == "narthex" {
        let stream = engine
            .scan_to_stream(region_id, ScanRequest::default())
            .await?;
        let batches = RecordBatches::try_collect(stream).await?;
        assert!(batches.pretty_print()?.contains("1.0"));
    }
    test_util::flush_region(&engine, region_id, None).await;
    if let Some(encoded) = encoded {
        reopen_region(&engine, region_id, table_dir, true, HashMap::new()).await;
        let region = engine.get_region(region_id).unwrap();
        let version = region.version();
        let file = version.ssts.levels()[0].files.values().next().unwrap();
        assert_eq!(file.meta_ref().file_id, encoded.file_id());
        let layer = &region.access_layer;
        let prefix = crate::sst::location::narthex_samples_dir(
            &layer.build_region_dir(region_id),
            encoded.file_id(),
        );
        let store = layer.object_store();
        for (i, part) in encoded.parts().iter().enumerate() {
            assert_eq!(
                &store
                    .read(&format!("{prefix}part-{i}.samples"))
                    .await
                    .unwrap()
                    .to_bytes(),
                &part.bytes
            );
        }
    }
    engine
        .handle_request(
            region_id,
            RegionRequest::Alter(RegionAlterRequest {
                kind: AlterKind::AddColumns {
                    columns: vec![AddColumn {
                        column_metadata: ColumnMetadata {
                            column_schema: ColumnSchema::new(
                                "zone",
                                ConcreteDataType::string_datatype(),
                                true,
                            ),
                            semantic_type: SemanticType::Tag,
                            column_id: 3,
                        },
                        location: None,
                    }],
                },
            }),
        )
        .await?;

    // The old SST and the new write must still identify the same series before compaction.
    engine.handle_request(region_id, put(2.0)).await?;
    for flush in [false, true] {
        if flush {
            test_util::flush_region(&engine, region_id, None).await;
        }
        let stream = engine
            .scan_to_stream(
                region_id,
                ScanRequest {
                    projection: Some(vec![0, 1, 2, 5]),
                    ..Default::default()
                },
            )
            .await?;
        let batches = RecordBatches::try_collect(stream).await?;
        let expected = "\
+-------+---------+---------------------+------+
| tag_0 | field_0 | ts                  | zone |
+-------+---------+---------------------+------+
| api   | 2.0     | 1970-01-01T00:00:01 |      |
+-------+---------+---------------------+------+";
        assert_eq!(batches.pretty_print()?, expected);
    }
    engine.stop().await?;
    Ok(())
}

/// The series index cache only omits a row a published index already covers.
///
/// The first flush writes the actual sample range, the second widens that row to the whole
/// coverage bucket, and the third writes no index at all because the published one covers it.
/// Every row stays visible, which is the invariant the cache exists to preserve.
#[tokio::test]
async fn test_narthex_series_cache_skips_covered_rows() -> WhateverResult<()> {
    let mut env = TestEnv::new().await;
    // The cache is off by default, so a case that exercises it turns it on.
    let engine = env
        .create_engine(MitoConfig {
            experimental_series_index_cache_size: ReadableSize::mb(128),
            ..Default::default()
        })
        .await;
    let id = RegionId::new(1024, 0);
    let mut create = sparse_metric_create_request("narthex");
    // A window is cached only while TTL reclamation cannot reach it.
    create.options.insert("ttl".into(), "1d".into());
    engine
        .handle_request(id, RegionRequest::Create(create))
        .await?;
    let region = engine.find_region(id).unwrap();
    let key = new_sparse_primary_key(&["api"], &region.metadata(), 42, 7);
    // Start of the current hour keeps every sample in one coverage bucket.
    let now = common_time::util::current_time_millis();
    let base = now.div_euclid(3_600_000) * 3_600_000;
    for offset in [1_000, 2_000, 3_000] {
        engine
            .handle_request(
                id,
                test_util::sparse_metric_put(key.clone(), base + offset, Some(1.0)),
            )
            .await?;
        test_util::flush_region(&engine, id, None).await;
    }

    let version = region.version();
    // Every flush wrote samples; only the first two wrote an index.
    assert_eq!(version.ssts.levels()[0].files.len(), 3);
    assert_eq!(version.ssts.series_indexes().len(), 2);
    let bucket = base.div_euclid(6 * 3_600_000) * 6 * 3_600_000;
    let covered = version
        .ssts
        .series_indexes()
        .values()
        .find(|file| file.meta_ref().num_series == 1 && file.time_range().0.value() == bucket)
        .expect("the second flush covers the whole bucket");
    assert_eq!(
        covered.time_range().1,
        Timestamp::new_millisecond(bucket + 6 * 3_600_000 - 1)
    );

    let rows = RecordBatches::try_collect(engine.scan_to_stream(id, ScanRequest::default()).await?)
        .await?;
    assert_eq!(3, rows.iter().map(|b| b.num_rows()).sum::<usize>());
    engine.stop().await?;
    Ok(())
}

/// A sample in the last index granularity of a bucket still covers the whole bucket.
///
/// The index stores bounds at 60 s granularity, so such a sample stores the bucket end as its
/// upper bound. Treating that bound as "outside the bucket" would leave every series that ends
/// near a bucket boundary on tight rows forever.
#[tokio::test]
async fn test_narthex_series_cache_covers_the_end_of_a_bucket() -> WhateverResult<()> {
    let mut env = TestEnv::new().await;
    // The cache is off by default, so a case that exercises it turns it on.
    let engine = env
        .create_engine(MitoConfig {
            experimental_series_index_cache_size: ReadableSize::mb(128),
            ..Default::default()
        })
        .await;
    let id = RegionId::new(1024, 0);
    let mut create = sparse_metric_create_request("narthex");
    create.options.insert("ttl".into(), "1d".into());
    engine
        .handle_request(id, RegionRequest::Create(create))
        .await?;
    let region = engine.find_region(id).unwrap();
    let key = new_sparse_primary_key(&["api"], &region.metadata(), 42, 7);
    let now = common_time::util::current_time_millis();
    let bucket = now.div_euclid(6 * 3_600_000) * 6 * 3_600_000;
    let last = bucket + 6 * 3_600_000 - 1;
    for ts in [last - 2, last - 1, last] {
        engine
            .handle_request(id, test_util::sparse_metric_put(key.clone(), ts, Some(1.0)))
            .await?;
        test_util::flush_region(&engine, id, None).await;
    }

    let version = region.version();
    assert_eq!(version.ssts.levels()[0].files.len(), 3);
    assert_eq!(version.ssts.series_indexes().len(), 2);
    let covered = version
        .ssts
        .series_indexes()
        .values()
        .find(|file| file.time_range().0.value() == bucket)
        .expect("the second flush covers the whole bucket");
    assert_eq!(
        covered.time_range().1,
        Timestamp::new_millisecond(bucket + 6 * 3_600_000 - 1)
    );

    let rows = RecordBatches::try_collect(engine.scan_to_stream(id, ScanRequest::default()).await?)
        .await?;
    assert_eq!(3, rows.iter().map(|b| b.num_rows()).sum::<usize>());
    engine.stop().await?;
    Ok(())
}

/// A covering row stands for the whole bucket, so a narrow query still finds a later write.
///
/// The second flush widens the series row from its own sample range to the bucket, and the third
/// only writes samples. Reading `[05:00, 05:02)` of the same bucket after a restart therefore
/// succeeds only while the persisted row, not just the file, spans the bucket: with a full-range
/// scan the reader would skip the per-series pruning that this asserts.
#[tokio::test]
async fn test_narthex_covering_row_serves_a_narrow_query_after_reopen() -> WhateverResult<()> {
    let mut env = TestEnv::new().await;
    // The cache is off by default, so a case that exercises it turns it on.
    let engine = env
        .create_engine(MitoConfig {
            experimental_series_index_cache_size: ReadableSize::mb(128),
            ..Default::default()
        })
        .await;
    let id = RegionId::new(1024, 0);
    let mut request = sparse_metric_create_request("narthex");
    let table_dir = request.table_dir.clone();
    // A window is cached only while TTL reclamation cannot reach it.
    request.options.insert("ttl".into(), "1d".into());
    engine
        .handle_request(id, RegionRequest::Create(request))
        .await?;
    let region = engine.find_region(id).unwrap();
    let key = new_sparse_primary_key(&["api"], &region.metadata(), 42, 7);

    let now = common_time::util::current_time_millis();
    let base = now.div_euclid(6 * 3_600_000) * 6 * 3_600_000;
    let narrow = base + 5 * 3_600_000;
    for (offset, value) in [
        (60_000, 1.0),
        (3_660_000, 2.0),
        (5 * 3_600_000 + 1_000, 3.0),
    ] {
        engine
            .handle_request(
                id,
                test_util::sparse_metric_put(key.clone(), base + offset, Some(value)),
            )
            .await?;
        test_util::flush_region(&engine, id, None).await;
    }

    let version = region.version();
    assert_eq!(version.ssts.levels()[0].files.len(), 3);
    assert_eq!(version.ssts.series_indexes().len(), 2);

    reopen_region(&engine, id, table_dir, true, HashMap::new()).await;
    let batches = RecordBatches::try_collect(
        engine
            .scan_to_stream(
                id,
                ScanRequest {
                    filters: vec![
                        col("ts").gt_eq(lit(ScalarValue::TimestampMillisecond(Some(narrow), None))),
                    ],
                    ..Default::default()
                },
            )
            .await?,
    )
    .await?;
    assert_eq!(
        1,
        batches.iter().map(|batch| batch.num_rows()).sum::<usize>()
    );
    let output = batches.pretty_print()?;
    assert!(output.contains("api"), "{output}");
    assert!(output.contains("3.0"), "{output}");
    engine.stop().await?;
    Ok(())
}

#[tokio::test]
async fn test_narthex_index_counts_rows_across_flushes() -> WhateverResult<()> {
    let mut env = TestEnv::new().await;
    let cache_root = env.data_home().join("write-cache");
    let engine = env
        .create_engine(
            MitoConfig {
                enable_refill_cache_on_read: false,

                ..Default::default()
            }
            .enable_write_cache(
                cache_root.to_string_lossy().into_owned(),
                common_base::readable_size::ReadableSize::mb(64),
                None,
            ),
        )
        .await;
    let id = RegionId::new(1024, 0);
    engine
        .handle_request(
            id,
            RegionRequest::Create(sparse_metric_create_request("narthex")),
        )
        .await?;
    let region = engine.find_region(id).unwrap();
    let key = new_sparse_primary_key(&["api"], &region.metadata(), 42, 7);
    let mut encoded = None;
    for timestamps in [&[1000, 2000][..], &[3000]] {
        for &ts in timestamps {
            engine
                .handle_request(id, test_util::sparse_metric_put(key.clone(), ts, Some(1.0)))
                .await?;
        }
        if timestamps.len() > 1 {
            let version = region.version();
            let memtable = version.memtables.list_memtables().pop().unwrap();
            memtable.compact(false).unwrap();
            let ranges = memtable
                .ranges(None, crate::memtable::RangesOptions::default())
                .unwrap();
            let range = ranges.ranges.values().next().unwrap().encoded().unwrap();
            let crate::memtable::EncodedData::Narthex(part) = range.data else {
                panic!("expected encoded Narthex samples");
            };
            encoded = Some(part);
        }
        test_util::flush_region(&engine, id, None).await;
    }
    let version = region.version();
    let encoded = encoded.unwrap();
    assert!(
        version.ssts.levels()[0]
            .files
            .contains_key(&encoded.file_id())
    );
    assert_eq!(version.ssts.series_indexes().len(), 2);
    assert_eq!(version.ssts.levels()[0].files.len(), 2);
    let file = version
        .ssts
        .series_indexes()
        .values()
        .find(|file| file.time_range().0 == Timestamp::new_millisecond(1000))
        .unwrap();
    let disk = engine.cache_manager().write_cache().unwrap().file_cache();
    for handle in version
        .ssts
        .levels()
        .iter()
        .flat_map(|level| level.files.values())
        .chain(version.ssts.series_indexes().values())
    {
        let objects = crate::cache::file_cache::IndexKey::narthex_objects(
            handle.meta_ref(),
            &region.access_layer.build_region_dir(id),
        );
        for (i, (key, path, size)) in objects.into_iter().enumerate() {
            let range = 0..size;
            let cached = disk
                .read_ranges(key, std::slice::from_ref(&range))
                .await
                .expect("Narthex write-through");
            if key.file_id == encoded.file_id() {
                let bytes = &encoded.parts()[i].bytes;
                assert_eq!(&cached[0], bytes);
            }
            assert_eq!(
                cached[0],
                region
                    .access_layer
                    .object_store()
                    .read(&path)
                    .await
                    .unwrap()
                    .to_bytes()
            );
        }
    }
    let region_dir = region.access_layer.build_region_dir(id);
    let local = disk.local_store();
    let request = crate::series_index::format::SeriesReadRequest {
        projection: vec![
            crate::series_index::ROW_COUNT_COLUMN.to_owned(),
            store_api::metric_engine_consts::DATA_SCHEMA_TSID_COLUMN_NAME.to_owned(),
        ],
        ..Default::default()
    };
    // A cold descriptor read must also surface invalid local metadata while the remote is healthy.
    let final_part = file.meta_ref().narthex_objects(&region_dir).unwrap().len() as u32 - 1;
    let manifest_key = crate::cache::file_cache::IndexKey::new(
        id,
        file.meta_ref().file_id,
        crate::cache::file_cache::FileType::Series(final_part),
    );
    let manifest_path = disk.cache_file_path(manifest_key);
    let mut manifest = local.read(&manifest_path).await.unwrap().to_vec();
    manifest[0] = 0;
    local.write(&manifest_path, manifest).await.unwrap();
    let result = crate::series_index::columnar::reader::ColumnarReader::open_cached(
        region.access_layer.object_store().clone(),
        file.clone(),
        &region_dir,
        crate::cache::columnar::NarthexCache::maintenance(engine.cache_manager().write_cache()),
    )
    .await;
    let error = result
        .err()
        .expect("invalid cached manifest must fail decoding");
    assert!(
        error.to_string().contains("invalid series header magic"),
        "{error}"
    );
    assert!(disk.contains_key(&manifest_key));
    // Read both authoritative series indexes to verify the stored row counts.
    let mut total = 0;
    for file in version.ssts.series_indexes().values() {
        let reader = crate::series_index::columnar::reader::ColumnarReader::open(
            region.access_layer.object_store().clone(),
            file.clone(),
            &region_dir,
        )
        .await?;
        let mut stream = reader.read(request.clone())?;
        let batch = stream.try_next().await?.unwrap();
        let counts = batch.column(0).as_primitive::<UInt64Type>();
        total += counts.value(0);
        assert!(stream.try_next().await?.is_none());
    }
    assert_eq!(total, 3);
    engine.stop().await?;
    Ok(())
}

#[tokio::test]
async fn test_narthex_sample_compaction_preserves_series_files() -> WhateverResult<()> {
    let mut env = TestEnv::new().await;
    let engine = env.create_engine(MitoConfig::default()).await;
    let id = RegionId::new(1024, 0);
    let request = sparse_metric_create_request("narthex");
    let table_dir = request.table_dir.clone();
    engine
        .handle_request(id, RegionRequest::Create(request))
        .await?;
    let region = engine.get_region(id).unwrap();
    // The first IPC page assigns TSID 7 dictionary index 1. The next assigns it 0.
    // Compaction must keep TSID 6 and resolve the duplicate by sequence for TSID 7.
    let other = new_sparse_primary_key(&["web"], &region.metadata(), 42, 6);
    let key = new_sparse_primary_key(&["api"], &region.metadata(), 42, 7);
    let RegionRequest::Put(mut first) = test_util::sparse_metric_put(other, 1000, Some(3.0)) else {
        unreachable!()
    };
    let RegionRequest::Put(second) = test_util::sparse_metric_put(key.clone(), 1000, Some(1.0))
    else {
        unreachable!()
    };
    first.rows.rows.extend(second.rows.rows);
    engine.handle_request(id, RegionRequest::Put(first)).await?;
    test_util::flush_region(&engine, id, None).await;
    engine
        .handle_request(id, test_util::sparse_metric_put(key, 1000, Some(2.0)))
        .await?;
    test_util::flush_region(&engine, id, None).await;
    let snapshot = region.version();
    assert_eq!(snapshot.ssts.series_indexes().len(), 2);
    crate::engine::compaction_test::compact(&engine, id).await;
    let current = region.version();
    assert!(current.ssts.levels()[0].files.is_empty());
    assert_eq!(current.ssts.levels()[1].files.len(), 1);
    assert_eq!(current.ssts.series_indexes().len(), 2);
    assert!(
        snapshot
            .ssts
            .series_indexes()
            .keys()
            .all(|id| { current.ssts.series_indexes().contains_key(id) })
    );
    reopen_region(&engine, id, table_dir, true, HashMap::new()).await;
    let batches =
        RecordBatches::try_collect(engine.scan_to_stream(id, ScanRequest::default()).await?)
            .await?;
    assert_eq!(
        batches.iter().map(|batch| batch.num_rows()).sum::<usize>(),
        2
    );
    let output = batches.pretty_print()?;
    for (label, value) in [("api", "2.0"), ("web", "3.0")] {
        assert!(
            output
                .lines()
                .any(|line| line.contains(label) && line.contains(value)),
            "{output}"
        );
    }
    engine.stop().await?;
    Ok(())
}

#[tokio::test]
async fn test_exemplar_sparse_storage_lifecycle() -> WhateverResult<()> {
    use store_api::storage::consts::ReservedColumnId;

    for default_flat_format in [false, true] {
        let mut env = TestEnv::new().await;
        let engine = env
            .create_engine(MitoConfig {
                default_flat_format,
                ..Default::default()
            })
            .await;
        let region_id = RegionId::new(1024, 0);
        let mut request = CreateRequestBuilder::new()
            .tag_num(2)
            .field_num(2)
            .insert_option("primary_key_encoding", "sparse")
            .insert_option("append_mode", "true")
            .insert_option("sst_format", "primary_key")
            .build();
        request.column_metadatas[3].column_schema.data_type =
            ConcreteDataType::json2(JsonNativeType::Object(JsonObjectType::new()));
        request.column_metadatas[3]
            .column_schema
            .with_extension_type(&Json2ExtensionType::default());
        for (name, column_id, data_type) in [
            (
                "__table_id",
                ReservedColumnId::table_id(),
                ConcreteDataType::uint32_datatype(),
            ),
            (
                "__tsid",
                ReservedColumnId::tsid(),
                ConcreteDataType::uint64_datatype(),
            ),
        ] {
            request.column_metadatas.push(ColumnMetadata {
                column_schema: ColumnSchema::new(name, data_type, false),
                semantic_type: SemanticType::Tag,
                column_id,
            });
        }
        request.primary_key.splice(
            0..0,
            [ReservedColumnId::table_id(), ReservedColumnId::tsid()],
        );
        let table_dir = request.table_dir.clone();
        let schema = test_util::rows_schema(&request);
        engine
            .handle_request(region_id, RegionRequest::Create(request))
            .await?;
        let metadata = engine.get_region(region_id).unwrap().metadata();
        let make_row = |table_id, tags: &[&str]| {
            row(vec![
                ValueData::BinaryValue(new_sparse_primary_key(tags, &metadata, table_id, 7)),
                ValueData::TimestampMillisecondValue(1),
                ValueData::F64Value(1.5),
                ValueData::JsonValue(encode_json_value(JsonValue::from(
                    json!({"trace_id":"abc"}),
                ))),
            ])
        };
        let metric = make_row(42, &["metric", "api"]);
        let rows = Rows {
            schema: vec![
                api::v1::ColumnSchema {
                    column_name: "__primary_key".into(),
                    datatype: ColumnDataType::Binary as i32,
                    semantic_type: SemanticType::Tag as i32,
                    ..Default::default()
                },
                schema[4].clone(),
                schema[2].clone(),
                schema[3].clone(),
            ],
            rows: vec![metric.clone(), metric, make_row(43, &[])],
        };
        let put = || {
            RegionRequest::Put(RegionPutRequest {
                rows: rows.clone(),
                hint: Some(WriteHint {
                    primary_key_encoding: api::v1::PrimaryKeyEncoding::Sparse as i32,
                }),
                skip_wal: false,
                partition_expr_version: None,
            })
        };
        engine.handle_request(region_id, put()).await?;

        // Reopen without encoding options and replay the writes from WAL.
        reopen_region(&engine, region_id, table_dir.clone(), true, HashMap::new()).await;
        assert_eq!(
            engine.get_primary_key_encoding(region_id).unwrap(),
            PrimaryKeyEncoding::Sparse
        );
        test_util::flush_region(&engine, region_id, None).await;
        engine
            .handle_request(
                region_id,
                RegionRequest::Alter(RegionAlterRequest {
                    kind: AlterKind::AddColumns {
                        columns: vec![AddColumn {
                            column_metadata: ColumnMetadata {
                                column_schema: ColumnSchema::new(
                                    "new_tag",
                                    ConcreteDataType::string_datatype(),
                                    true,
                                ),
                                semantic_type: SemanticType::Tag,
                                column_id: 5,
                            },
                            location: None,
                        }],
                    },
                }),
            )
            .await?;
        // A stale writer omits the newly added nullable tag.
        engine.handle_request(region_id, put()).await?;
        test_util::flush_region(&engine, region_id, None).await;
        engine
            .handle_request(
                region_id,
                RegionRequest::Compact(RegionCompactRequest {
                    options: compact_request::Options::StrictWindow(StrictWindow {
                        window_seconds: 86400,
                    }),
                    ..Default::default()
                }),
            )
            .await?;
        reopen_region(
            &engine,
            region_id,
            table_dir.clone(),
            true,
            HashMap::from([
                ("primary_key_encoding".into(), "dense".into()),
                ("sst_format".into(), "primary_key".into()),
            ]),
        )
        .await;
        reopen_region(&engine, region_id, table_dir, true, HashMap::new()).await;
        assert_eq!(
            engine.get_primary_key_encoding(region_id).unwrap(),
            PrimaryKeyEncoding::Sparse
        );
        let mut cases = vec![
            (vec![], 6),
            (vec![col("tag_0").eq(lit("metric"))], 4),
            (vec![col("tag_0").is_null()], 2),
        ];
        cases.extend([
            (vec![col("__table_id").eq(lit(42u32))], 4),
            (vec![col("__table_id").eq(lit(43u32))], 2),
            (vec![col("__tsid").eq(lit(7u64))], 6),
        ]);
        for (filters, expected) in cases {
            let scanner = engine
                .scanner(
                    region_id,
                    ScanRequest {
                        filters,
                        json_type_hint: HashMap::from([(
                            "field_1".into(),
                            JsonNativeType::Variant,
                        )]),
                        ..Default::default()
                    },
                )
                .await?;
            let batches = RecordBatches::try_collect(scanner.scan().await?).await?;
            assert_eq!(
                batches.iter().map(|b| b.num_rows()).sum::<usize>(),
                expected
            );
            for batch in batches.iter() {
                let label_index = batch.schema.column_index_by_name("new_tag").unwrap();
                assert_eq!(batch.column(label_index).null_count(), batch.num_rows());
            }
        }
    }
    Ok(())
}

#[tokio::test]
async fn test_nullable_label_filters_in_memtables_and_ssts() {
    use datafusion_expr::{BinaryExpr as LogicalBinaryExpr, Cast, Expr};

    for (flat, memtable) in [(false, "time_series"), (true, "bulk")] {
        let mut env = TestEnv::new().await;
        let engine = env
            .create_engine(MitoConfig {
                default_flat_format: flat,
                ..Default::default()
            })
            .await;
        let region_id = RegionId::new(1, 1);
        let request = CreateRequestBuilder::new()
            .insert_option("memtable.type", memtable)
            .build();
        let schema = test_util::rows_schema(&request);
        engine
            .handle_request(region_id, RegionRequest::Create(request))
            .await
            .unwrap();
        let rows = [None, Some(""), Some("tmpfs"), Some("ext4")]
            .into_iter()
            .enumerate()
            .map(|(i, label)| {
                let mut row = row(vec![
                    ValueData::StringValue(String::new()),
                    ValueData::F64Value(i as f64),
                    ValueData::TimestampMillisecondValue(i as i64),
                ]);
                row.values[0].value_data = label.map(|v| ValueData::StringValue(v.into()));
                row
            })
            .collect();
        test_util::put_rows(&engine, region_id, Rows { schema, rows }).await;
        for flushed in [false, true] {
            if flushed {
                test_util::flush_region(&engine, region_id, None).await;
            }
            let mut cases = Vec::new();
            for (op, literal, include_null, expected) in [
                (Operator::NotEq, "tmpfs", true, vec![0, 1, 3]),
                (
                    Operator::RegexNotMatch,
                    "^(?:tmpfs|vfat)$",
                    true,
                    vec![0, 1, 3],
                ),
                (Operator::Eq, "", true, vec![0, 1]),
                (Operator::NotEq, "", false, vec![2, 3]),
                (Operator::RegexMatch, "^(?:ext4)$", false, vec![3]),
            ] {
                for cast in [false, true] {
                    let column = if cast {
                        Expr::Cast(Cast::new(Box::new(col("tag_0")), DataType::Utf8))
                    } else {
                        col("tag_0")
                    };
                    let comparison = Expr::BinaryExpr(LogicalBinaryExpr::new(
                        Box::new(column),
                        op,
                        Box::new(lit(literal)),
                    ));
                    let filter = if include_null {
                        col("tag_0").is_null().or(comparison)
                    } else {
                        comparison
                    };
                    cases.push((filter, expected.clone()));
                }
            }
            let column = col("tag_0");
            cases.extend([
                (column.clone().is_null(), vec![0]),
                (column.clone().is_not_null(), vec![1, 2, 3]),
                (
                    column
                        .clone()
                        .is_null()
                        .or(column.clone().not_eq(lit("tmpfs")))
                        .and(column.clone().is_null().or(column.clone().not_eq(lit("")))),
                    vec![0, 3],
                ),
                (
                    column.clone().eq(lit("ext4")).or(column.eq(lit("tmpfs"))),
                    vec![2, 3],
                ),
            ]);
            for (filter, expected) in cases {
                let stream = engine
                    .scan_to_stream(
                        region_id,
                        ScanRequest {
                            filters: vec![filter.clone()],
                            distribution: flat.then_some(TimeSeriesDistribution::PerSeries),
                            ..Default::default()
                        },
                    )
                    .await
                    .unwrap();
                let batches = RecordBatches::try_collect(stream).await.unwrap();
                let mut actual = Vec::new();
                for batch in batches.iter() {
                    let ts = batch
                        .column_by_name("ts")
                        .unwrap()
                        .as_primitive::<TimestampMillisecondType>();
                    actual.extend(ts.values().iter().copied());
                }
                actual.sort_unstable();
                assert_eq!(actual, expected, "flat={flat}, flushed={flushed}, {filter}");
            }
        }
    }
}

#[tokio::test]
async fn test_compound_time_filters_before_last_row() {
    for (flat, memtable) in [
        (false, "time_series"),
        (true, "time_series"),
        (true, "bulk"),
    ] {
        let mut env = TestEnv::new().await;
        let engine = env
            .create_engine(MitoConfig {
                default_flat_format: flat,
                ..Default::default()
            })
            .await;
        let region_id = RegionId::new(1, 1);
        let request = CreateRequestBuilder::new()
            .insert_option("memtable.type", memtable)
            .build();
        let schema = test_util::rows_schema(&request);
        engine
            .handle_request(region_id, RegionRequest::Create(request))
            .await
            .unwrap();
        let rows = (0..5)
            .map(|i| {
                row(vec![
                    ValueData::StringValue("series".into()),
                    ValueData::F64Value(i as f64),
                    ValueData::TimestampMillisecondValue(i),
                ])
            })
            .collect();
        test_util::put_rows(&engine, region_id, Rows { schema, rows }).await;
        let ts = |value| lit(ScalarValue::TimestampMillisecond(Some(value), None));
        let cases = [
            (col("ts").eq(ts(1)).or(col("ts").eq(ts(3))), vec![1, 3]),
            (col("ts").gt_eq(ts(1)).and(col("ts").lt(ts(3))), vec![1, 2]),
            (col("ts").is_null().or(col("ts").lt(ts(2))), vec![0, 1]),
        ];
        for flushed in [false, true] {
            if flushed {
                test_util::flush_region(&engine, region_id, None).await;
            }
            for (filter, expected) in &cases {
                for selector in [
                    None,
                    Some(TimeSeriesRowSelector::LastRow { after_merge: false }),
                    Some(TimeSeriesRowSelector::LastRow { after_merge: true }),
                ] {
                    let stream = engine
                        .scan_to_stream(
                            region_id,
                            ScanRequest {
                                filters: vec![
                                    col("tag_0").is_null().or(col("tag_0").eq(lit("series"))),
                                    filter.clone(),
                                ],
                                distribution: flat.then_some(TimeSeriesDistribution::PerSeries),
                                series_row_selector: selector,
                                ..Default::default()
                            },
                        )
                        .await
                        .unwrap();
                    let batches = RecordBatches::try_collect(stream).await.unwrap();
                    let mut actual = Vec::new();
                    for batch in batches.iter() {
                        actual.extend(
                            batch
                                .column_by_name("ts")
                                .unwrap()
                                .as_primitive::<TimestampMillisecondType>()
                                .values()
                                .iter()
                                .copied(),
                        );
                    }
                    actual.sort_unstable();
                    let expected = if selector.is_some() {
                        expected.last().copied().into_iter().collect::<Vec<_>>()
                    } else {
                        expected.clone()
                    };
                    assert_eq!(
                        actual, expected,
                        "flat={flat}, memtable={memtable}, flushed={flushed}, selector={selector:?}, {filter}"
                    );
                }
            }
        }
    }
}

#[tokio::test]
async fn test_sparse_time_filters_before_last_row() -> WhateverResult<()> {
    for format in ["flat", "narthex"] {
        let mut env = TestEnv::new().await;
        let engine = env.create_engine(MitoConfig::default()).await;
        let region_id = RegionId::new(1024, 0);
        engine
            .handle_request(
                region_id,
                RegionRequest::Create(sparse_metric_create_request(format)),
            )
            .await?;
        let metadata = engine.get_region(region_id).unwrap().metadata();
        let key = new_sparse_primary_key(&["series"], &metadata, 42, 7);
        for ts in [0, 1, 2, 4] {
            engine
                .handle_request(
                    region_id,
                    test_util::sparse_metric_put(key.clone(), ts, Some(ts as f64)),
                )
                .await?;
        }
        let ts = |value| lit(ScalarValue::TimestampMillisecond(Some(value), None));
        // Neither filter is a plain range: the newest row inside the derived
        // time range is rejected, so LastRow must select an older matching row.
        let cases = [
            (col("ts").not_eq(ts(4)), 2),
            (col("ts").eq(ts(1)).or(col("ts").eq(ts(3))), 1),
        ];
        for flushed in [false, true] {
            if flushed {
                test_util::flush_region(&engine, region_id, None).await;
            }
            for (filter, expected) in &cases {
                for distribution in [None, Some(TimeSeriesDistribution::PerSeries)] {
                    for selector in [
                        TimeSeriesRowSelector::LastRow { after_merge: false },
                        TimeSeriesRowSelector::LastRow { after_merge: true },
                    ] {
                        let stream = engine
                            .scan_to_stream(
                                region_id,
                                ScanRequest {
                                    filters: vec![filter.clone()],
                                    distribution,
                                    series_row_selector: Some(selector),
                                    ..Default::default()
                                },
                            )
                            .await?;
                        let batches = RecordBatches::try_collect(stream).await?;
                        let actual = batches
                            .iter()
                            .flat_map(|batch| {
                                batch
                                    .column_by_name("ts")
                                    .unwrap()
                                    .as_primitive::<TimestampMillisecondType>()
                                    .values()
                                    .to_vec()
                            })
                            .collect::<Vec<_>>();
                        assert_eq!(
                            actual,
                            vec![*expected],
                            "format={format}, flushed={flushed}, distribution={distribution:?}, selector={selector:?}, {filter}"
                        );
                    }
                }
            }
        }
        engine.stop().await?;
    }
    Ok(())
}

#[tokio::test]
async fn test_json_type_hint_pushdown_scanner_returns_batches() -> WhateverResult<()> {
    // Create a region with a JSON2 field whose physical Parquet representation is a nested struct.
    // The scan below will only ask for field_0.a.x.

    let request = CreateRequestBuilder::new()
        .field_datatype(ConcreteDataType::json2(JsonNativeType::Object(
            JsonObjectType::from([
                (
                    "a".to_string(),
                    JsonNativeType::Object(JsonObjectType::from([
                        ("x".to_string(), JsonNativeType::i64()),
                        ("y".to_string(), JsonNativeType::String),
                    ])),
                ),
                ("b".to_string(), JsonNativeType::String),
            ]),
        )))
        .build();
    let schema = test_util::rows_schema(&request);

    let mut env = TestEnv::new().await;
    let engine = env.create_engine(MitoConfig::default()).await;
    let region_id = RegionId::new(1024, 0);
    engine
        .handle_request(region_id, RegionRequest::Create(request))
        .await?;

    // Write full JSON objects, then flush them so the scanner has an Parquet file where nested
    // projection can be pushed down.
    for values in [
        vec![
            ValueData::StringValue("tag-1".to_string()),
            ValueData::JsonValue(encode_json_value(JsonValue::from(json!({
                "a": { "x": 10, "y": "ignored-a" },
                "b": "ignored-b"
            })))),
            ValueData::TimestampMillisecondValue(1000),
        ],
        vec![
            ValueData::StringValue("tag-2".to_string()),
            ValueData::JsonValue(encode_json_value(JsonValue::from(json!({
                "a": { "x": 20, "y": "ignored-c" },
                "b": "ignored-d"
            })))),
            ValueData::TimestampMillisecondValue(2000),
        ],
    ] {
        test_util::put_rows(
            &engine,
            region_id,
            Rows {
                schema: schema.clone(),
                rows: vec![row(values)],
            },
        )
        .await;
    }
    test_util::flush_region(&engine, region_id, None).await;

    // Without a type hint, the scanner reads the whole JSON2 root column.
    let request = ScanRequest {
        projection: Some(vec![1, 0]),
        ..Default::default()
    };
    let scanner = engine.scanner(region_id, request).await?;
    let Scanner::Seq(seq_scan) = &scanner else {
        unreachable!();
    };
    assert_eq!(
        seq_scan.input().read_cols,
        ReadColumns::new([1, 0])
            .with_json_target_types(BTreeMap::from([(1, JsonNativeType::Variant)]))
    );

    let stream = scanner.scan().await?;
    let batches = RecordBatches::try_collect(stream).await?;
    let expected = r#"
+------------------------------------------------+-------+
| field_0                                        | tag_0 |
+------------------------------------------------+-------+
| {"a":{"x":10,"y":"ignored-a"},"b":"ignored-b"} | tag-1 |
| {"a":{"x":20,"y":"ignored-c"},"b":"ignored-d"} | tag-2 |
+------------------------------------------------+-------+
"#;
    assert_eq!(batches.pretty_print()?, expected.trim());

    // Simulate a query expression like json_get(field_0, 'a.x'): the logical projection still
    // returns the JSON2 root column, while json_type_hint tells scan input construction which
    // nested physical path is needed.
    let json_type_hint = HashMap::from([(
        "field_0".to_string(),
        JsonNativeType::Object(JsonObjectType::from([(
            "a".to_string(),
            JsonNativeType::Object(JsonObjectType::from([(
                "x".to_string(),
                JsonNativeType::i64(),
            )])),
        )])),
    )]);
    let request = ScanRequest {
        projection: Some(vec![1, 0]),
        json_type_hint: json_type_hint.clone(),
        ..Default::default()
    };
    let scanner = engine.scanner(region_id, request).await?;
    let Scanner::Seq(seq_scan) = &scanner else {
        unreachable!();
    };
    // Verify the scan input only asks storage for field_0.a.x instead of the
    // whole JSON2 struct. tag_0 is still read as a normal root column.
    assert_eq!(
        seq_scan.input().read_cols,
        ReadColumns::new([1, 0])
            .with_json_target_types(BTreeMap::from([(1, json_type_hint["field_0"].clone())]))
    );

    // The scanner should still return a valid RecordBatch in the requested logical projection.
    // Fields outside the pushed-down path are pruned from the returned JSON2 type and value.

    let stream = scanner.scan().await?;
    let batches = RecordBatches::try_collect(stream).await?;
    let expected = r#"
+--------------+-------+
| field_0      | tag_0 |
+--------------+-------+
| {a: {x: 10}} | tag-1 |
| {a: {x: 20}} | tag-2 |
+--------------+-------+
"#;
    assert_eq!(batches.pretty_print()?, expected.trim());

    // A type hint only narrows a projected JSON2 root; it must not add an unprojected root.
    let request = ScanRequest {
        projection: Some(vec![0]),
        json_type_hint,
        ..Default::default()
    };
    let scanner = engine.scanner(region_id, request).await?;
    let Scanner::Seq(seq_scan) = &scanner else {
        unreachable!();
    };
    assert_eq!(seq_scan.input().read_cols, ReadColumns::new([0]));

    let stream = scanner.scan().await?;
    let batches = RecordBatches::try_collect(stream).await?;
    let expected = r#"
+-------+
| tag_0 |
+-------+
| tag-1 |
| tag-2 |
+-------+
"#;
    assert_eq!(batches.pretty_print()?, expected.trim());

    // JSON type hints are derived from the whole query plan, so they may include
    // columns unrelated to this scan. Mito2 should ignore hints for unknown
    // columns (`other_json`) instead of failing.
    let request = ScanRequest {
        projection: Some(vec![0]),
        json_type_hint: HashMap::from([("other_json".to_string(), JsonNativeType::String)]),
        ..Default::default()
    };
    let scanner = engine.scanner(region_id, request).await?;
    let stream = scanner.scan().await?;
    let batches = RecordBatches::try_collect(stream).await?;
    assert_eq!(batches.pretty_print()?, expected.trim());
    Ok(())
}

#[tokio::test]
async fn test_json2_v1_region_reopen_and_compaction() -> WhateverResult<()> {
    let mut request = CreateRequestBuilder::new()
        .field_datatype(ConcreteDataType::json2(JsonNativeType::Object(
            JsonObjectType::new(),
        )))
        .insert_option("memtable.type", "bulk")
        .build();
    let settings = JsonSettings::default();
    request.column_metadatas[1]
        .column_schema
        .with_extension_type(&Json2ExtensionType::new(Arc::new(JsonMetadata::new_v1(
            settings,
        ))));
    let table_dir = request.table_dir.clone();
    let schema = test_util::rows_schema(&request);
    let mut env = TestEnv::new().await;
    let engine = env.create_engine(MitoConfig::default()).await;
    let region_id = RegionId::new(1024, 0);
    engine
        .handle_request(region_id, RegionRequest::Create(request))
        .await?;

    let values = [
        json!({"route": 1}),
        json!({"b": {"c": "x"}}),
        json!({"route": 3, "written_after_reopen": true}),
    ];
    for (i, value) in values[..2].iter().enumerate() {
        test_util::put_rows(
            &engine,
            region_id,
            Rows {
                schema: schema.clone(),
                rows: vec![row(vec![
                    ValueData::StringValue("tag".to_string()),
                    ValueData::JsonValue(encode_json_value(JsonValue::from(value.clone()))),
                    ValueData::TimestampMillisecondValue((i as i64 + 1) * 1000),
                ])],
            },
        )
        .await;
        test_util::flush_region(&engine, region_id, None).await;
    }

    reopen_region(
        &engine,
        region_id,
        table_dir,
        true,
        HashMap::from([("memtable.type".to_string(), "bulk".to_string())]),
    )
    .await;
    let region = engine.get_region(region_id).unwrap();
    let version = region.version();
    let column = &version
        .metadata
        .column_by_name("field_0")
        .unwrap()
        .column_schema;
    let extension = column.extension_type::<Json2ExtensionType>()?.unwrap();
    assert!(extension.metadata().is_version_2());

    test_util::put_rows(
        &engine,
        region_id,
        Rows {
            schema: schema.clone(),
            rows: vec![row(vec![
                ValueData::StringValue("tag".to_string()),
                ValueData::JsonValue(encode_json_value(JsonValue::from(values[2].clone()))),
                ValueData::TimestampMillisecondValue(3000),
            ])],
        },
    )
    .await;
    test_util::flush_region(&engine, region_id, None).await;

    let region = engine.get_region(region_id).unwrap();
    let input_files = region
        .version()
        .ssts
        .levels()
        .iter()
        .map(|level| level.files.len())
        .sum::<usize>();
    assert_eq!(3, input_files);

    // The same requested path is stored as a v1 explicit leaf in the first SST, is absent from
    // the second SST, and lives in the v2 remainder in the third SST. A per-file route preserves
    // those differences while exposing one logical query type to the merge reader.
    let scanner = engine
        .scanner(
            region_id,
            ScanRequest {
                projection: Some(vec![1]),
                json_type_hint: HashMap::from([(
                    "field_0".to_string(),
                    JsonNativeType::Object(JsonObjectType::from([(
                        "route".to_string(),
                        JsonNativeType::i64(),
                    )])),
                )]),
                ..Default::default()
            },
        )
        .await?;
    let batches = RecordBatches::try_collect(scanner.scan().await?).await?;
    let mut routed = Vec::new();
    for batch in batches.iter() {
        let array = batch.column_by_name("field_0").unwrap().clone();
        let json = JsonArray::from(&array);
        for i in 0..array.len() {
            routed.push(json.try_get_value(i)?);
        }
    }
    assert_eq!(
        [json!({"route": 1}), json!(null), json!({"route": 3})],
        routed.as_slice()
    );

    engine
        .handle_request(
            region_id,
            RegionRequest::Compact(RegionCompactRequest::default()),
        )
        .await?;

    let scanner = engine
        .scanner(
            region_id,
            ScanRequest {
                projection: Some(vec![1]),
                ..Default::default()
            },
        )
        .await?;
    let batches = RecordBatches::try_collect(scanner.scan().await?).await?;
    let mut actual = Vec::new();
    for batch in batches.iter() {
        let array = batch.column_by_name("field_0").unwrap().clone();
        let json = JsonArray::from(&array);
        for i in 0..array.len() {
            actual.push(json.try_get_value(i)?);
        }
    }
    assert_eq!(values, actual.as_slice());
    Ok(())
}

#[tokio::test]
async fn test_json2_mixed_subject_compaction_preserves_values() -> WhateverResult<()> {
    let request = CreateRequestBuilder::new()
        .field_datatype(ConcreteDataType::json2(JsonNativeType::Object(
            JsonObjectType::new(),
        )))
        .insert_option("append_mode", "true")
        .insert_option("memtable.type", "bulk")
        .insert_option("sst_format", "flat")
        .build();
    let table_dir = request.table_dir.clone();
    let schema = test_util::rows_schema(&request);
    let mut env = TestEnv::new().await;
    let engine = env
        .create_engine(MitoConfig {
            min_compaction_interval: std::time::Duration::from_secs(3600),
            ..Default::default()
        })
        .await;
    let region_id = RegionId::new(1027, 0);
    engine
        .handle_request(region_id, RegionRequest::Create(request))
        .await?;
    // #9133: the second SST stores a heterogeneous subject in its remainder.
    let values = [
        json!({"subject": {"cid": "first", "uri": "at://first"}}),
        json!({"subject": "did:plc:x"}),
        json!({"subject": {"cid": "last", "uri": "at://last"}}),
        json!({"subject": {"cid": 42}}),
    ];
    for (offset, batch) in [(0, &values[..1]), (1, &values[1..])] {
        test_util::put_rows(
            &engine,
            region_id,
            Rows {
                schema: schema.clone(),
                rows: batch
                    .iter()
                    .enumerate()
                    .map(|(i, value)| {
                        row(vec![
                            ValueData::StringValue("tag".into()),
                            ValueData::JsonValue(encode_json_value(JsonValue::from(value.clone()))),
                            ValueData::TimestampMillisecondValue((offset + i) as i64 * 1000),
                        ])
                    })
                    .collect(),
            },
        )
        .await;
        test_util::flush_region(&engine, region_id, None).await;
    }
    let old_ids = engine
        .scanner(region_id, ScanRequest::default())
        .await?
        .file_ids();
    assert_eq!(2, old_ids.len());
    for _ in 0..2 {
        engine
            .handle_request(
                region_id,
                RegionRequest::Compact(RegionCompactRequest {
                    options: compact_request::Options::StrictWindow(StrictWindow {
                        window_seconds: 86400,
                    }),
                    ..Default::default()
                }),
            )
            .await?;
        let scanner = engine
            .scanner(
                region_id,
                ScanRequest {
                    projection: Some(vec![1]),
                    ..Default::default()
                },
            )
            .await?;
        assert_eq!(
            1,
            scanner.num_files(),
            "a swallowed merge failure must not pass"
        );
        assert!(scanner.file_ids().iter().all(|id| !old_ids.contains(id)));
        let batches = RecordBatches::try_collect(scanner.scan().await?).await?;
        let mut actual = Vec::new();
        for batch in batches.iter() {
            let array = batch.column_by_name("field_0").unwrap().clone();
            for i in 0..array.len() {
                actual.push(JsonArray::from(&array).try_get_value(i)?);
            }
        }
        assert_eq!(values.as_slice(), actual.as_slice());
        reopen_region(&engine, region_id, table_dir.clone(), true, HashMap::new()).await;
        let scanner = engine
            .scanner(
                region_id,
                ScanRequest {
                    projection: Some(vec![1]),
                    json_type_hint: HashMap::from([(
                        "field_0".into(),
                        JsonNativeType::Object(JsonObjectType::from([(
                            "subject".into(),
                            JsonNativeType::String,
                        )])),
                    )]),
                    ..Default::default()
                },
            )
            .await?;
        let batches = RecordBatches::try_collect(scanner.scan().await?).await?;
        let mut subjects = Vec::new();
        for batch in batches.iter() {
            let array = batch.column_by_name("field_0").unwrap().clone();
            for i in 0..array.len() {
                subjects.push(JsonArray::from(&array).try_get_value(i)?);
            }
        }
        let expected = values.iter().map(|value| {
            let subject = &value["subject"];
            json!({"subject": subject.as_str().map(str::to_string).unwrap_or_else(|| subject.to_string())})
        }).collect::<Vec<_>>();
        assert_eq!(
            expected, subjects,
            "projection must read values spilled to remainder"
        );
        let scanner = engine
            .scanner(
                region_id,
                ScanRequest {
                    projection: Some(vec![1]),
                    json_type_hint: HashMap::from([(
                        "field_0".into(),
                        JsonNativeType::Object(JsonObjectType::from([(
                            "subject".into(),
                            JsonNativeType::Object(JsonObjectType::from([(
                                "cid".into(),
                                JsonNativeType::String,
                            )])),
                        )])),
                    )]),
                    ..Default::default()
                },
            )
            .await?;
        let batches = RecordBatches::try_collect(scanner.scan().await?).await?;
        let mut cids = Vec::new();
        for batch in batches.iter() {
            let array = batch.column_by_name("field_0").unwrap().clone();
            for i in 0..array.len() {
                cids.push(JsonArray::from(&array).try_get_value(i)?["subject"]["cid"].clone());
            }
        }
        assert_eq!(
            vec![json!("first"), json!(null), json!("last"), json!("42")],
            cids
        );
    }
    Ok(())
}

#[tokio::test]
async fn test_json_key_projection_memtable_and_sst() -> WhateverResult<()> {
    let mut request = CreateRequestBuilder::new()
        .field_datatype(ConcreteDataType::json2(JsonNativeType::object()))
        .insert_option("append_mode", "true")
        .insert_option("memtable.type", "bulk")
        .build();
    let settings = JsonSettings::try_new(vec![], Some(1))?;
    request.column_metadatas[1]
        .column_schema
        .with_extension_type(&Json2ExtensionType::new(Arc::new(JsonMetadata::new(
            settings,
        ))));
    let schema = test_util::rows_schema(&request);
    let mut env = TestEnv::new().await;
    let engine = env.create_engine(MitoConfig::default()).await;
    let region_id = RegionId::new(1031, 0);
    engine
        .handle_request(region_id, RegionRequest::Create(request))
        .await?;

    let docs = [
        json!({"agent.id": "A", "keys": "user", "paths": {"a": {"x":1, "y":null}}, "paths.a":{"literal":1}, "z": null}),
        json!({"agent.id": "B", "nested": {"b": true}}),
    ];
    for (i, doc) in docs.iter().enumerate() {
        if i == 1 {
            test_util::flush_region(&engine, region_id, None).await;
        }
        test_util::put_rows(
            &engine,
            region_id,
            Rows {
                schema: schema.clone(),
                rows: vec![row(vec![
                    ValueData::StringValue("tag".to_string()),
                    ValueData::JsonValue(encode_json_value(JsonValue::from(doc.clone()))),
                    ValueData::TimestampMillisecondValue(i as i64),
                ])],
            },
        )
        .await;
        for (path, names) in [
            (vec![], Some(vec!["agent.id", "keys"])),
            (vec![], None),
            (vec![], Some(vec![])),
            (vec!["paths", "a"], Some(vec!["agent.id"])),
            (vec!["paths.a"], Some(vec!["agent.id"])),
            (vec!["nested"], Some(vec!["agent.id"])),
            (vec![], Some(vec!["agent.id"])),
        ] {
            let mut scan = ScanRequest {
                projection: Some(vec![1]),
                ..Default::default()
            };
            if let Some(names) = &names {
                scan.json_key_projections.insert(
                    "field_0".into(),
                    JsonKeyProjection {
                        path: path.iter().map(|s| s.to_string()).collect(),
                        strings: names.iter().map(|s| s.to_string()).collect(),
                    },
                );
            }
            let scanner = engine.scanner(region_id, scan).await?;
            let batches = RecordBatches::try_collect(scanner.scan().await?).await?;
            let mut actual = Vec::new();
            for batch in batches.iter() {
                let array = batch.column(0);
                for j in 0..batch.num_rows() {
                    actual.push(JsonArray::from(array).try_get_value(j)?);
                }
            }
            let expected = docs[..=i]
                .iter()
                .map(|doc| {
                    let Some(names) = &names else {
                        return doc.clone();
                    };
                    let selected = path.iter().fold(doc, |v, &segment| &v[segment]);
                    let mut result =
                        json!({"keys": selected.as_object().map(|obj| obj.keys().collect::<Vec<_>>())});
                    for &name in names {
                        result["paths"][name] = doc[name].clone();
                    }
                    result
                })
                .collect::<Vec<_>>();
            // Append scans can return the memtable and SST in either order.
            assert_eq!(actual.len(), expected.len());
            for value in expected {
                assert!(actual.contains(&value), "missing {value} in {actual:?}");
            }
        }
    }
    Ok(())
}

#[tokio::test]
async fn test_flush_aligns_different_json2_layouts() -> WhateverResult<()> {
    let mut request = CreateRequestBuilder::new()
        .field_datatype(ConcreteDataType::json2(JsonNativeType::Object(
            JsonObjectType::new(),
        )))
        .insert_option("append_mode", "true")
        .insert_option("memtable.type", "bulk")
        .build();
    let settings = JsonSettings::try_new(vec![], Some(1))?;
    request.column_metadatas[1]
        .column_schema
        .with_extension_type(&Json2ExtensionType::new(Arc::new(JsonMetadata::new(
            settings,
        ))));
    let schema = test_util::rows_schema(&request);
    let mut env = TestEnv::new().await;
    let engine = env.create_engine(MitoConfig::default()).await;
    let region_id = RegionId::new(1025, 0);
    engine
        .handle_request(region_id, RegionRequest::Create(request))
        .await?;

    for (offset, name) in [(0, "a"), (1024, "b")] {
        let rows = (0..1024)
            .map(|i| {
                row(vec![
                    ValueData::StringValue("tag".to_string()),
                    ValueData::JsonValue(encode_json_value(JsonValue::from(json!({(name): i})))),
                    ValueData::TimestampMillisecondValue(offset + i),
                ])
            })
            .collect();
        test_util::put_rows(
            &engine,
            region_id,
            Rows {
                schema: schema.clone(),
                rows,
            },
        )
        .await;
    }

    test_util::flush_region(&engine, region_id, None).await;

    let scanner = engine
        .scanner(
            region_id,
            ScanRequest {
                projection: Some(vec![1]),
                ..Default::default()
            },
        )
        .await?;
    let batches = RecordBatches::try_collect(scanner.scan().await?).await?;
    let mut counts = HashMap::new();
    for batch in batches.iter() {
        let array = batch.column_by_name("field_0").unwrap().clone();
        let json = JsonArray::from(&array);
        for i in 0..array.len() {
            let value = json.try_get_value(i)?;
            let name = match (value.get("a"), value.get("b")) {
                (Some(_), None) => "a",
                (None, Some(_)) => "b",
                _ => panic!("expected exactly one dynamic JSON2 field, got {value}"),
            };
            *counts.entry(name).or_insert(0) += 1;
        }
    }
    assert_eq!(Some(&1024), counts.get("a"));
    assert_eq!(Some(&1024), counts.get("b"));
    Ok(())
}

#[tokio::test]
async fn test_incremental_query_stale_error() {
    let mut env = TestEnv::with_prefix("test_incremental_query_stale_error").await;
    let engine = env.create_engine(MitoConfig::default()).await;

    let region_id = RegionId::new(1, 1);
    let request = CreateRequestBuilder::new().build();
    let column_schemas = test_util::rows_schema(&request);

    engine
        .handle_request(region_id, RegionRequest::Create(request))
        .await
        .unwrap();

    let rows = Rows {
        schema: column_schemas.clone(),
        rows: test_util::build_rows(0, 3),
    };
    test_util::put_rows(&engine, region_id, rows).await;
    test_util::flush_region(&engine, region_id, None).await;

    let err = engine
        .scanner(
            region_id,
            ScanRequest {
                memtable_min_sequence: Some(0),
                ..Default::default()
            },
        )
        .await
        .err()
        .expect("expect stale incremental error");

    let min_readable_seq = match &err {
        Error::IncrementalQueryStale {
            region_id: err_region_id,
            given_seq,
            min_readable_seq,
            ..
        } => {
            assert_eq!(*err_region_id, region_id);
            assert_eq!(*given_seq, 0);
            assert!(*min_readable_seq > 0);
            *min_readable_seq
        }
        _ => panic!("unexpected err: {err}"),
    };
    assert_eq!(StatusCode::RequestOutdated, err.status_code());
    let err_msg = err.to_string();
    assert!(err_msg.contains("STALE_CURSOR"));
    assert!(err_msg.contains(&region_id.to_string()));
    assert!(err_msg.contains("given_seq: 0"));
    assert!(err_msg.contains(&format!("min_readable_seq: {min_readable_seq}")));

    let incremental_rows = Rows {
        schema: column_schemas,
        rows: test_util::build_rows(3, 5),
    };
    test_util::put_rows(&engine, region_id, incremental_rows).await;

    let scanner = engine
        .scanner(
            region_id,
            ScanRequest {
                memtable_min_sequence: Some(min_readable_seq),
                skip_sst_files: true,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let stream = scanner.scan().await.unwrap();
    let batches = RecordBatches::try_collect(stream).await.unwrap();
    assert_eq!(
        batches.pretty_print().unwrap(),
        "\
+-------+---------+---------------------+
| tag_0 | field_0 | ts                  |
+-------+---------+---------------------+
| 3     | 3.0     | 1970-01-01T00:00:03 |
| 4     | 4.0     | 1970-01-01T00:00:04 |
+-------+---------+---------------------+"
    );
}

#[tokio::test]
async fn test_scan_with_min_sst_sequence() {
    test_scan_with_min_sst_sequence_with_format(false).await;
    test_scan_with_min_sst_sequence_with_format(true).await;
}

#[tokio::test]
async fn test_full_snapshot_upper_bound_returns_outdated_after_late_flush() {
    let mut env =
        TestEnv::with_prefix("test_full_snapshot_upper_bound_returns_outdated_after_late_flush")
            .await;
    let engine = env.create_engine(MitoConfig::default()).await;

    let region_id = RegionId::new(1, 1);
    let request = CreateRequestBuilder::new().build();
    let column_schemas = test_util::rows_schema(&request);

    engine
        .handle_request(region_id, RegionRequest::Create(request))
        .await
        .unwrap();

    let first_rows = Rows {
        schema: column_schemas.clone(),
        rows: test_util::build_rows(0, 3),
    };
    test_util::put_rows(&engine, region_id, first_rows).await;
    test_util::flush_region(&engine, region_id, None).await;

    let snapshot_upper_bound = engine.get_committed_sequence(region_id).await.unwrap();

    let second_rows = Rows {
        schema: column_schemas,
        rows: test_util::build_rows(3, 5),
    };
    test_util::put_rows(&engine, region_id, second_rows).await;
    test_util::flush_region(&engine, region_id, None).await;

    let err = engine
        .scanner(
            region_id,
            ScanRequest {
                memtable_max_sequence: Some(snapshot_upper_bound),
                ..Default::default()
            },
        )
        .await
        .err()
        .expect("expect stale snapshot fence error");

    assert_eq!(StatusCode::RequestOutdated, err.status_code());
    let err_msg = err.to_string();
    assert!(err_msg.contains("STALE_SNAPSHOT_FENCE"));
    assert!(err_msg.contains(&region_id.to_string()));
    assert!(err_msg.contains(&format!("given_seq: {snapshot_upper_bound}")));
}

#[tokio::test]
async fn test_snapshot_bound_query_binds_memtable_upper_bound_at_scan_open() {
    let mut env =
        TestEnv::with_prefix("test_snapshot_bound_query_binds_memtable_upper_bound_at_scan_open")
            .await;
    let engine = env.create_engine(MitoConfig::default()).await;

    let region_id = RegionId::new(1, 1);
    let request = CreateRequestBuilder::new().build();
    let column_schemas = test_util::rows_schema(&request);

    engine
        .handle_request(region_id, RegionRequest::Create(request))
        .await
        .unwrap();

    let first_rows = Rows {
        schema: column_schemas.clone(),
        rows: test_util::build_rows(0, 3),
    };
    test_util::put_rows(&engine, region_id, first_rows).await;

    let expected_snapshot = engine.get_committed_sequence(region_id).await.unwrap();
    let scanner = engine
        .scanner(
            region_id,
            ScanRequest {
                snapshot_on_scan: true,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(scanner.snapshot_sequence(), Some(expected_snapshot));

    let second_rows = Rows {
        schema: column_schemas,
        rows: test_util::build_rows(3, 5),
    };
    test_util::put_rows(&engine, region_id, second_rows).await;

    let stream = scanner.scan().await.unwrap();
    let batches = RecordBatches::try_collect(stream).await.unwrap();
    assert_eq!(
        batches.pretty_print().unwrap(),
        "\
+-------+---------+---------------------+
| tag_0 | field_0 | ts                  |
+-------+---------+---------------------+
| 0     | 0.0     | 1970-01-01T00:00:00 |
| 1     | 1.0     | 1970-01-01T00:00:01 |
| 2     | 2.0     | 1970-01-01T00:00:02 |
+-------+---------+---------------------+"
    );
}

#[tokio::test]
async fn test_snapshot_bound_query_keeps_open_snapshot_after_late_flush() {
    let mut env =
        TestEnv::with_prefix("test_snapshot_bound_query_keeps_open_snapshot_after_late_flush")
            .await;
    let engine = env.create_engine(MitoConfig::default()).await;

    let region_id = RegionId::new(1, 1);
    let request = CreateRequestBuilder::new().build();
    let column_schemas = test_util::rows_schema(&request);

    engine
        .handle_request(region_id, RegionRequest::Create(request))
        .await
        .unwrap();

    let first_rows = Rows {
        schema: column_schemas.clone(),
        rows: test_util::build_rows(0, 3),
    };
    test_util::put_rows(&engine, region_id, first_rows).await;

    let expected_snapshot = engine.get_committed_sequence(region_id).await.unwrap();
    let scanner = engine
        .scanner(
            region_id,
            ScanRequest {
                snapshot_on_scan: true,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(scanner.snapshot_sequence(), Some(expected_snapshot));

    let second_rows = Rows {
        schema: column_schemas,
        rows: test_util::build_rows(3, 5),
    };
    test_util::put_rows(&engine, region_id, second_rows).await;
    test_util::flush_region(&engine, region_id, None).await;

    assert_eq!(scanner.snapshot_sequence(), Some(expected_snapshot));
}

#[tokio::test]
async fn test_snapshot_bound_query_keeps_correct_result_after_late_flush() {
    let mut env =
        TestEnv::with_prefix("test_snapshot_bound_query_keeps_correct_result_after_late_flush")
            .await;
    let engine = env.create_engine(MitoConfig::default()).await;

    let region_id = RegionId::new(1, 1);
    let request = CreateRequestBuilder::new().build();
    let column_schemas = test_util::rows_schema(&request);

    engine
        .handle_request(region_id, RegionRequest::Create(request))
        .await
        .unwrap();

    let first_rows = Rows {
        schema: column_schemas.clone(),
        rows: test_util::build_rows(0, 3),
    };
    test_util::put_rows(&engine, region_id, first_rows).await;

    let expected_snapshot = engine.get_committed_sequence(region_id).await.unwrap();
    let scanner = engine
        .scanner(
            region_id,
            ScanRequest {
                snapshot_on_scan: true,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(scanner.snapshot_sequence(), Some(expected_snapshot));

    let second_rows = Rows {
        schema: column_schemas,
        rows: test_util::build_rows(3, 5),
    };
    test_util::put_rows(&engine, region_id, second_rows).await;
    test_util::flush_region(&engine, region_id, None).await;

    assert_eq!(scanner.snapshot_sequence(), Some(expected_snapshot));

    let stream = scanner.scan().await.unwrap();
    let batches = RecordBatches::try_collect(stream).await.unwrap();
    assert_eq!(
        batches.pretty_print().unwrap(),
        "\
+-------+---------+---------------------+
| tag_0 | field_0 | ts                  |
+-------+---------+---------------------+
| 0     | 0.0     | 1970-01-01T00:00:00 |
| 1     | 1.0     | 1970-01-01T00:00:01 |
| 2     | 2.0     | 1970-01-01T00:00:02 |
+-------+---------+---------------------+"
    );
}

async fn test_scan_with_min_sst_sequence_with_format(flat_format: bool) {
    let mut env = TestEnv::with_prefix("test_scan_with_min_sst_sequence").await;
    let engine = env
        .create_engine(MitoConfig {
            default_flat_format: flat_format,
            ..Default::default()
        })
        .await;

    let region_id = RegionId::new(1, 1);
    let request = CreateRequestBuilder::new().build();
    let column_schemas = test_util::rows_schema(&request);

    engine
        .handle_request(region_id, RegionRequest::Create(request))
        .await
        .unwrap();

    let put_rows = async |start, end| {
        let rows = Rows {
            schema: column_schemas.clone(),
            rows: test_util::build_rows(start, end),
        };
        test_util::put_rows(&engine, region_id, rows).await;
        test_util::flush_region(&engine, region_id, None).await;
    };
    // generates 3 SST files
    put_rows(0, 3).await;
    put_rows(3, 6).await;
    put_rows(6, 9).await;

    let scan_engine = async |file_min_sequence, expected_files, expected_data| {
        let request = ScanRequest {
            sst_min_sequence: file_min_sequence,
            ..Default::default()
        };
        let scanner = engine.scanner(region_id, request).await.unwrap();
        assert_eq!(scanner.num_files(), expected_files);

        let stream = scanner.scan().await.unwrap();
        let batches = RecordBatches::try_collect(stream).await.unwrap();
        assert_eq!(batches.pretty_print().unwrap(), expected_data);
    };

    // scans with no sst minimal sequence limit
    scan_engine(
        None,
        3,
        "\
+-------+---------+---------------------+
| tag_0 | field_0 | ts                  |
+-------+---------+---------------------+
| 0     | 0.0     | 1970-01-01T00:00:00 |
| 1     | 1.0     | 1970-01-01T00:00:01 |
| 2     | 2.0     | 1970-01-01T00:00:02 |
| 3     | 3.0     | 1970-01-01T00:00:03 |
| 4     | 4.0     | 1970-01-01T00:00:04 |
| 5     | 5.0     | 1970-01-01T00:00:05 |
| 6     | 6.0     | 1970-01-01T00:00:06 |
| 7     | 7.0     | 1970-01-01T00:00:07 |
| 8     | 8.0     | 1970-01-01T00:00:08 |
+-------+---------+---------------------+",
    )
    .await;

    // scans with sst minimal sequence > 2
    scan_engine(
        Some(2),
        3,
        "\
+-------+---------+---------------------+
| tag_0 | field_0 | ts                  |
+-------+---------+---------------------+
| 0     | 0.0     | 1970-01-01T00:00:00 |
| 1     | 1.0     | 1970-01-01T00:00:01 |
| 2     | 2.0     | 1970-01-01T00:00:02 |
| 3     | 3.0     | 1970-01-01T00:00:03 |
| 4     | 4.0     | 1970-01-01T00:00:04 |
| 5     | 5.0     | 1970-01-01T00:00:05 |
| 6     | 6.0     | 1970-01-01T00:00:06 |
| 7     | 7.0     | 1970-01-01T00:00:07 |
| 8     | 8.0     | 1970-01-01T00:00:08 |
+-------+---------+---------------------+",
    )
    .await;

    // scans with sst minimal sequence > 3
    scan_engine(
        Some(3),
        2,
        "\
+-------+---------+---------------------+
| tag_0 | field_0 | ts                  |
+-------+---------+---------------------+
| 3     | 3.0     | 1970-01-01T00:00:03 |
| 4     | 4.0     | 1970-01-01T00:00:04 |
| 5     | 5.0     | 1970-01-01T00:00:05 |
| 6     | 6.0     | 1970-01-01T00:00:06 |
| 7     | 7.0     | 1970-01-01T00:00:07 |
| 8     | 8.0     | 1970-01-01T00:00:08 |
+-------+---------+---------------------+",
    )
    .await;

    // scans with sst minimal sequence > 7
    scan_engine(
        Some(7),
        1,
        "\
+-------+---------+---------------------+
| tag_0 | field_0 | ts                  |
+-------+---------+---------------------+
| 6     | 6.0     | 1970-01-01T00:00:06 |
| 7     | 7.0     | 1970-01-01T00:00:07 |
| 8     | 8.0     | 1970-01-01T00:00:08 |
+-------+---------+---------------------+",
    )
    .await;

    // scans with sst minimal sequence > 9 (no sst files will be selected to scan)
    scan_engine(
        Some(9),
        0,
        "\
+-------+---------+----+
| tag_0 | field_0 | ts |
+-------+---------+----+
+-------+---------+----+",
    )
    .await;
}

#[tokio::test]
async fn test_max_concurrent_scan_files() {
    test_max_concurrent_scan_files_with_format(false, false).await;
    test_max_concurrent_scan_files_with_format(true, false).await;
}

#[tokio::test]
async fn test_scan_memory_limit_small_legacy_files() {
    test_max_concurrent_scan_files_with_format(false, true).await;
    test_max_concurrent_scan_files_with_format(true, true).await;
}

async fn test_max_concurrent_scan_files_with_format(flat_format: bool, estimated: bool) {
    let mut env = TestEnv::with_prefix("test_max_concurrent_scan_files").await;
    let config = MitoConfig {
        default_flat_format: flat_format,
        max_concurrent_scan_files: 2,
        scan_memory_limit: if estimated {
            common_base::memory_limit::MemoryLimit::Size(ReadableSize::mb(1))
        } else {
            common_base::memory_limit::MemoryLimit::Unlimited
        },
        ..Default::default()
    };
    let engine = env.create_engine(config).await;

    let region_id = RegionId::new(1, 1);
    let request = CreateRequestBuilder::new().build();
    let column_schemas = test_util::rows_schema(&request);

    engine
        .handle_request(region_id, RegionRequest::Create(request))
        .await
        .unwrap();

    let put_and_flush = async |start, end| {
        let rows = Rows {
            schema: column_schemas.clone(),
            rows: test_util::build_rows(start, end),
        };
        test_util::put_rows(&engine, region_id, rows).await;
        test_util::flush_region(&engine, region_id, None).await;
    };

    // Write overlapping files.
    put_and_flush(0, 4).await;
    put_and_flush(3, 7).await;
    put_and_flush(6, 9).await;

    if estimated {
        // Simulate SSTs created before the manifest recorded row-group sizes.
        let region = engine.get_region(region_id).unwrap();
        let version = region.version_control.current().version;
        let legacy_files = version
            .ssts
            .levels()
            .iter()
            .flat_map(|level| level.files())
            .map(|file| {
                let mut meta = file.meta_ref().clone();
                meta.max_row_group_uncompressed_size = 0;
                meta
            })
            .collect::<Vec<_>>();
        let version = crate::region::version::VersionBuilder::from_version(version)
            .clear_files()
            .add_files(
                Arc::new(crate::sst::file_purger::NoopFilePurger),
                legacy_files.into_iter(),
            )
            .build();
        region.version_control.overwrite_current(Arc::new(version));
    }

    let request = ScanRequest::default();
    let scanner = engine.scanner(region_id, request).await.unwrap();
    let Scanner::Seq(scanner) = scanner else {
        panic!("Scanner should be seq scan");
    };
    if estimated {
        scanner.check_scan_limit().unwrap();
        RecordBatches::try_collect(scanner.build_stream().unwrap())
            .await
            .unwrap();
    } else {
        let error = scanner.check_scan_limit().unwrap_err();
        assert_eq!(StatusCode::RateLimited, error.status_code());
    }

    let request = ScanRequest {
        distribution: Some(TimeSeriesDistribution::PerSeries),
        ..Default::default()
    };
    let scanner = engine.scanner(region_id, request).await.unwrap();
    let Scanner::Series(scanner) = scanner else {
        panic!("Scanner should be series scan");
    };
    if estimated {
        scanner.check_scan_limit().unwrap();
        RecordBatches::try_collect(scanner.build_stream().await.unwrap())
            .await
            .unwrap();
    } else {
        let error = scanner.check_scan_limit().unwrap_err();
        assert_eq!(StatusCode::RateLimited, error.status_code());
    }
}

#[tokio::test]
async fn test_scan_tree_render() -> Result<(), Box<dyn std::error::Error>> {
    let mut env = TestEnv::new().await;
    let engine = env.create_engine(MitoConfig::default()).await;
    for (id, append_mode, distribution, expected) in [
        (
            1,
            false,
            None,
            "\
┌───────────────────────────┐
│       RegionScanExec      │
│    --------------------   │
│          SeqScan          │
│                           │
│       partitions: 1       │
│      region: 1(0, 1)      │
└───────────────────────────┘
",
        ),
        (
            2,
            true,
            None,
            "\
┌───────────────────────────┐
│       RegionScanExec      │
│    --------------------   │
│       UnorderedScan       │
│                           │
│       partitions: 1       │
│      region: 2(0, 2)      │
└───────────────────────────┘
",
        ),
        (
            3,
            false,
            Some(TimeSeriesDistribution::PerSeries),
            "\
┌───────────────────────────┐
│       RegionScanExec      │
│    --------------------   │
│         SeriesScan        │
│                           │
│        mode: legacy       │
│       partitions: 1       │
│      region: 3(0, 3)      │
└───────────────────────────┘
",
        ),
    ] {
        let region_id = RegionId::new(0, id);
        let create = CreateRequestBuilder::new()
            .insert_option("append_mode", &append_mode.to_string())
            .build();
        engine
            .handle_request(region_id, RegionRequest::Create(create))
            .await?;

        let request = ScanRequest {
            distribution,
            ..Default::default()
        };
        let scanner = engine.handle_query(region_id, request.clone()).await?;
        let plan = RegionScanExec::new(scanner, request, None)?;
        let tree = displayable(&plan).tree_render().to_string();
        assert_eq!(expected, tree, "Expected:\n{expected}Actual:\n{tree}");
    }
    Ok(())
}

#[tokio::test]
async fn test_series_scan() {
    test_series_scan_with_format(false).await;
    test_series_scan_with_format(true).await;
}

async fn test_series_scan_with_format(flat_format: bool) {
    let mut env = TestEnv::with_prefix("test_series_scan").await;
    let engine = env
        .create_engine(MitoConfig {
            default_flat_format: flat_format,
            ..Default::default()
        })
        .await;

    let region_id = RegionId::new(1, 1);
    let request = CreateRequestBuilder::new()
        .insert_option("compaction.type", "twcs")
        .insert_option("compaction.twcs.time_window", "1h")
        .build();
    let column_schemas = test_util::rows_schema(&request);

    engine
        .handle_request(region_id, RegionRequest::Create(request))
        .await
        .unwrap();

    let put_flush_rows = async |start, end| {
        let rows = Rows {
            schema: column_schemas.clone(),
            rows: test_util::build_rows(start, end),
        };
        test_util::put_rows(&engine, region_id, rows).await;
        test_util::flush_region(&engine, region_id, None).await;
    };
    // generates 3 SST files
    put_flush_rows(0, 3).await;
    put_flush_rows(2, 6).await;
    put_flush_rows(3600, 3603).await;
    // Put to memtable.
    let rows = Rows {
        schema: column_schemas.clone(),
        rows: test_util::build_rows(7200, 7203),
    };
    test_util::put_rows(&engine, region_id, rows).await;

    let request = ScanRequest {
        distribution: Some(TimeSeriesDistribution::PerSeries),
        preserve_pk_dictionary_encoding: true,
        ..Default::default()
    };
    let scanner = engine.scanner(region_id, request).await.unwrap();
    let Scanner::Series(mut scanner) = scanner else {
        panic!("Scanner should be series scan");
    };
    assert_eq!("legacy", scanner.mode());
    // 3 partition ranges for 3 time window.
    assert_eq!(
        3,
        scanner.properties().partitions[0].len(),
        "unexpected ranges: {:?}",
        scanner.properties().partitions
    );
    let raw_ranges: Vec<_> = scanner
        .properties()
        .partitions
        .iter()
        .flatten()
        .cloned()
        .collect();
    let mut new_ranges = Vec::with_capacity(3);
    for range in raw_ranges {
        new_ranges.push(vec![range]);
    }
    scanner
        .prepare(PrepareRequest {
            ranges: Some(new_ranges),
            ..Default::default()
        })
        .unwrap();

    let actual_rows = collect_partition_rows_round_robin(&scanner, 3).await;

    let mut expected_rows = Vec::new();
    for value in [0_i64, 1, 2, 3, 4, 5, 3600, 3601, 3602, 7200, 7201, 7202] {
        expected_rows.push((value.to_string(), value as f64, value * 1000));
    }
    expected_rows.sort_by(|a, b| a.0.cmp(&b.0).then(a.2.cmp(&b.2)));

    assert_eq!(expected_rows, actual_rows);

    scanner.reset_state();
    assert_eq!("legacy", scanner.mode());
    assert_eq!(
        vec![1, 1, 1],
        scanner
            .properties()
            .partitions
            .iter()
            .map(Vec::len)
            .collect::<Vec<_>>()
    );
    assert_eq!(
        expected_rows,
        collect_partition_rows_round_robin(&scanner, 3).await
    );
}

/// Cross-range merges split long series but preserve larger batches for short series.
#[tokio::test]
async fn test_series_scan_single_source_range_batches() {
    for rows_per_series in [16, 49, 50, 64] {
        check_series_scan_single_source_range_batches(rows_per_series).await;
    }
}

async fn check_series_scan_single_source_range_batches(rows_per_series: usize) {
    let mut env = TestEnv::with_prefix("test_series_scan_single_source_range_batches").await;
    let engine = env
        .create_engine(MitoConfig {
            default_flat_format: true,
            range_result_cache_size: ReadableSize::mb(64),
            ..Default::default()
        })
        .await;
    let region_id = RegionId::new(1, 1);
    let request = CreateRequestBuilder::new()
        .insert_option("compaction.type", "twcs")
        .insert_option("compaction.twcs.time_window", "1h")
        .build();
    let schema = test_util::rows_schema(&request);
    engine
        .handle_request(region_id, RegionRequest::Create(request))
        .await
        .unwrap();

    let mut expected = Vec::new();
    for start in [0, 3600] {
        let mut rows = Vec::new();
        for key in ["a", "b", "c", "d"] {
            rows.extend(test_util::build_rows_for_key(
                key,
                start,
                start + rows_per_series,
                0,
            ));
            expected.extend(
                (0..rows_per_series)
                    .map(|i| (key.to_string(), i as f64, (start + i) as i64 * 1000)),
            );
        }
        test_util::put_rows(
            &engine,
            region_id,
            Rows {
                schema: schema.clone(),
                rows,
            },
        )
        .await;
        test_util::flush_region(&engine, region_id, None).await;
    }
    expected.sort_by(|a, b| a.0.cmp(&b.0).then(a.2.cmp(&b.2)));

    // Exercise both newly read and cached range streams at the same merge boundary.
    for last_row in [false, true] {
        let expected = if last_row {
            expected
                .iter()
                .filter(|(_, _, ts)| *ts == (3600 + rows_per_series as i64 - 1) * 1000)
                .cloned()
                .collect::<Vec<_>>()
        } else {
            expected.clone()
        };
        for with_cache in [false, true] {
            let request = ScanRequest {
                series_row_selector: last_row
                    .then_some(TimeSeriesRowSelector::LastRow { after_merge: true }),
                // Range caching requires a tag predicate; this one retains every row.
                filters: if with_cache {
                    vec![col("tag_0").gt_eq(lit("a"))]
                } else {
                    vec![]
                },
                ..Default::default()
            };
            // Populate the ordinary scan cache first. Its unsplit batches must not
            // replace the batches prepared for a later cross-range merge.
            if with_cache {
                tokio::time::timeout(Duration::from_secs(10), async {
                    loop {
                        let Scanner::Seq(scanner) =
                            engine.scanner(region_id, request.clone()).await.unwrap()
                        else {
                            panic!("expected sequential scan");
                        };
                        let ctx = store_api::region_engine::QueryScanContext {
                            explain_verbose: true,
                            ..Default::default()
                        };
                        let stream = scanner
                            .scan_partition(&ctx, &ExecutionPlanMetricsSet::default(), 0)
                            .unwrap();
                        RecordBatches::try_collect(stream).await.unwrap();
                        if format!("{}", VerboseDisplay(scanner)).contains("\"range_cache_hit\":") {
                            break;
                        }
                        tokio::task::yield_now().await;
                    }
                })
                .await
                .unwrap();
            }
            let mut first_scan = true;
            tokio::time::timeout(Duration::from_secs(10), async {
                loop {
                    let scanner = engine
                        .scanner(
                            region_id,
                            ScanRequest {
                                distribution: Some(TimeSeriesDistribution::PerSeries),
                                ..request.clone()
                            },
                        )
                        .await
                        .unwrap();
                    let Scanner::Series(scanner) = scanner else {
                        panic!("expected series scan");
                    };
                    assert_eq!(2, scanner.properties().partitions[0].len());

                    let ctx = store_api::region_engine::QueryScanContext {
                        explain_verbose: true,
                        ..Default::default()
                    };
                    let metrics = ExecutionPlanMetricsSet::default();
                    let stream = scanner.scan_partition(&ctx, &metrics, 0).unwrap();
                    let batches = RecordBatches::try_collect(stream).await.unwrap();
                    let actual = collect_and_assert_partition_rows(
                        batches.schema(),
                        vec![batches.iter().cloned().collect()],
                    );
                    assert_eq!(expected, actual);
                    let display = format!("{}", VerboseDisplay(scanner));
                    let details: serde_json::Value =
                        serde_json::from_str(&display[display.find('{').unwrap()..]).unwrap();
                    let partitions = details["metrics_per_partition"].as_array().unwrap();
                    let rows: u64 = partitions
                        .iter()
                        .map(|p| {
                            p["metrics"]["merge_metrics"]["num_fetch_by_rows"]
                                .as_u64()
                                .unwrap_or(0)
                        })
                        .sum();
                    if last_row {
                        // LastRow coalesces the source splits before the cross-range
                        // merge. Do not turn its output into one batch per series.
                        let batches: u64 = partitions
                            .iter()
                            .map(|p| {
                                p["metrics"]["merge_metrics"]["num_fetch_by_batches"]
                                    .as_u64()
                                    .unwrap_or(0)
                            })
                            .sum();
                        assert!(batches <= 2, "{display}");
                    } else if rows_per_series >= 50 {
                        assert_eq!(0, rows, "{display}");
                    } else {
                        // Short series retain batches spanning multiple series instead
                        // of sending one tiny batch per series through the distributor.
                        assert!(rows > 0, "{display}");
                    }
                    if with_cache && first_scan {
                        assert!(
                            partitions.iter().all(|p| {
                                p["metrics"]["range_cache_hit"].as_u64().unwrap_or(0) == 0
                            }),
                            "ordinary scan cache was reused: {display}"
                        );
                    }
                    first_scan = false;
                    if !with_cache
                        || partitions
                            .iter()
                            .any(|p| p["metrics"]["range_cache_hit"].as_u64().unwrap_or(0) > 0)
                    {
                        break;
                    }
                    tokio::task::yield_now().await;
                }
            })
            .await
            .unwrap();
        }
    }
}

/// Runs one series scan over `filters` and returns `(tag_0, field_0, ts)` per row.
async fn sparse_rows(
    engine: &crate::engine::MitoEngine,
    region_id: RegionId,
    filters: Vec<datafusion_expr::Expr>,
) -> Vec<(String, u64, i64)> {
    let request = ScanRequest {
        distribution: Some(TimeSeriesDistribution::PerSeries),
        filters,
        ..Default::default()
    };
    let Scanner::Series(mut scanner) = engine.scanner(region_id, request).await.unwrap() else {
        panic!("sparse PerSeries request must use SeriesScan");
    };
    assert_eq!("legacy", scanner.mode());
    let ranges = scanner
        .properties()
        .partitions
        .iter()
        .flatten()
        .copied()
        .collect::<Vec<_>>();
    scanner
        .prepare(
            PrepareRequest::default()
                .with_ranges(vec![ranges])
                .with_target_partitions(1),
        )
        .unwrap();
    let metrics_set = ExecutionPlanMetricsSet::default();
    let context = store_api::region_engine::QueryScanContext::default();
    let batches = scanner
        .scan_partition(&context, &metrics_set, 0)
        .unwrap()
        .try_collect::<Vec<_>>()
        .await
        .unwrap();
    let mut rows = Vec::new();
    for batch in batches {
        let tags = batch.column_by_name("tag_0").unwrap();
        let fields = batch
            .column_by_name("field_0")
            .unwrap()
            .as_primitive::<UInt64Type>();
        let timestamps = batch
            .column_by_name("ts")
            .unwrap()
            .as_primitive::<TimestampMillisecondType>();
        for row in 0..batch.num_rows() {
            rows.push((
                datatypes::arrow_array::string_array_value_at_index(tags, row)
                    .unwrap()
                    .to_string(),
                fields.value(row),
                timestamps.value(row),
            ));
        }
    }
    rows.sort();
    rows
}

/// `tsid` is a hash, so two series that share one are still two series. Candidate discovery
/// collapses them into a single identifier, so the data read must apply the tag predicates
/// instead of trusting the assignment as an exact series name.
#[tokio::test]
async fn test_series_scan_never_reads_a_colliding_partner() {
    let mut env = TestEnv::with_prefix("test_colliding_series").await;
    let engine = env
        .create_engine(MitoConfig {
            ..Default::default()
        })
        .await;
    let region_id = RegionId::new(1, 1);
    let (metadata, row_schema) = create_sparse_region(&engine, region_id).await;
    let rows = [
        // One tsid, two label sets.
        (
            new_sparse_primary_key(&["host-a", "x"], &metadata, 10, 7),
            1000,
            1,
        ),
        (
            new_sparse_primary_key(&["host-b", "x"], &metadata, 10, 7),
            2000,
            2,
        ),
        // A distinct tsid collides with nothing.
        (
            new_sparse_primary_key(&["host-c", "x"], &metadata, 10, 8),
            3000,
            3,
        ),
    ];
    put_sparse_rows(&engine, region_id, &row_schema, rows.to_vec()).await;
    test_util::flush_region(&engine, region_id, None).await;

    // Selecting one owner must never return the colliding partner's rows.
    assert_eq!(
        vec![("host-a".to_string(), 1, 1000)],
        sparse_rows(&engine, region_id, vec![col("tag_0").eq(lit("host-a"))]).await
    );
    // A series without a collision still answers its own selection.
    assert_eq!(
        vec![("host-c".to_string(), 3, 3000)],
        sparse_rows(&engine, region_id, vec![col("tag_0").eq(lit("host-c"))]).await
    );
    // Without a predicate the path still serves the whole assignment, colliding partner
    // included: the fix applies the predicates rather than disabling the scan.
    assert_eq!(
        vec![
            ("host-a".to_string(), 1, 1000),
            ("host-b".to_string(), 2, 2000),
            ("host-c".to_string(), 3, 3000),
        ],
        sparse_rows(&engine, region_id, Vec::new()).await
    );
    engine.stop().await.unwrap();
}

/// Scans all partitions in round-robin fashion and returns rows sorted by (tag, ts).
/// Also asserts that each series appears in only one partition.
async fn collect_partition_rows_round_robin(
    scanner: &dyn RegionScanner,
    num_partitions: usize,
) -> Vec<(String, f64, i64)> {
    let metrics_set = ExecutionPlanMetricsSet::default();

    let mut partition_batches = vec![vec![]; num_partitions];
    let mut streams: Vec<_> = (0..num_partitions)
        .map(|partition| {
            let stream = scanner
                .scan_partition(&Default::default(), &metrics_set, partition)
                .unwrap();
            Some(stream)
        })
        .collect();
    let mut num_done = 0;
    let mut schema = None;
    // Pull streams in round-robin fashion to get the consistent output from the sender.
    while num_done < num_partitions {
        if schema.is_none() {
            schema = Some(streams[0].as_ref().unwrap().schema().clone());
        }
        for i in 0..num_partitions {
            let Some(mut stream) = streams[i].take() else {
                continue;
            };
            let Some(rb) = stream.try_next().await.unwrap() else {
                num_done += 1;
                continue;
            };
            partition_batches[i].push(rb);
            streams[i] = Some(stream);
        }
    }

    let schema = schema.unwrap();
    collect_and_assert_partition_rows(schema, partition_batches)
}

/// Collects rows sorted by (tag, ts) from partition batches.
/// Also asserts that each series appears in only one partition.
fn collect_and_assert_partition_rows(
    schema: datatypes::schema::SchemaRef,
    partition_batches: Vec<Vec<common_recordbatch::RecordBatch>>,
) -> Vec<(String, f64, i64)> {
    let mut series_to_partition = BTreeMap::new();
    let mut actual_rows = Vec::new();

    for (partition, batches) in partition_batches.into_iter().enumerate() {
        let batches = RecordBatches::try_new(schema.clone(), batches).unwrap();
        let mut partition_series = Vec::new();

        for batch in batches.iter() {
            let tags = batch.column_by_name("tag_0").unwrap();
            let fields = batch
                .column_by_name("field_0")
                .unwrap()
                .as_primitive::<Float64Type>();
            let ts = batch
                .column_by_name("ts")
                .unwrap()
                .as_primitive::<TimestampMillisecondType>();

            for row in 0..batch.num_rows() {
                let tag = datatypes::arrow_array::string_array_value_at_index(tags, row)
                    .unwrap()
                    .to_string();
                let field = fields.value(row);
                let ts = ts.value(row);
                partition_series.push(tag.clone());
                actual_rows.push((tag, field, ts));
            }
        }

        partition_series.sort();
        partition_series.dedup();
        for tag in partition_series {
            let prev = series_to_partition.insert(tag.clone(), partition);
            assert_eq!(
                None, prev,
                "series {tag} appears in multiple partitions: {prev:?} and {partition}"
            );
        }
    }

    actual_rows.sort_by(|a, b| a.0.cmp(&b.0).then(a.2.cmp(&b.2)));
    actual_rows
}

/// Tests series scan with multiple partition ranges (each with multiple overlapping sources)
/// and small semaphore permits (controlled by num_partitions).
#[tokio::test]
async fn test_series_scan_flat_small_permits() {
    let mut env = TestEnv::with_prefix("test_series_scan_small_permits").await;
    let engine = env
        .create_engine(MitoConfig {
            default_flat_format: true,
            ..Default::default()
        })
        .await;

    let region_id = RegionId::new(1, 1);
    let request = CreateRequestBuilder::new()
        .insert_option("compaction.type", "twcs")
        .insert_option("compaction.twcs.time_window", "1h")
        .build();
    let column_schemas = test_util::rows_schema(&request);

    engine
        .handle_request(region_id, RegionRequest::Create(request))
        .await
        .unwrap();

    // Create overlapping SSTs in each time window so partition ranges have multiple sources.
    let put_flush_rows = async |start, end| {
        let rows = Rows {
            schema: column_schemas.clone(),
            rows: test_util::build_rows(start, end),
        };
        test_util::put_rows(&engine, region_id, rows).await;
        test_util::flush_region(&engine, region_id, None).await;
    };
    // Window 0 (0s-999s): 3 overlapping SSTs
    put_flush_rows(0, 3).await;
    put_flush_rows(1, 5).await;
    put_flush_rows(3, 7).await;
    // Window 1 (3600s-4599s): 2 overlapping SSTs
    put_flush_rows(3600, 3603).await;
    put_flush_rows(3601, 3605).await;
    // Window 2 (7200s-8199s): 2 overlapping SSTs
    put_flush_rows(7200, 7203).await;
    put_flush_rows(7201, 7204).await;

    let mut expected_rows = Vec::new();
    for value in [
        0_i64, 1, 2, 3, 4, 5, 6, 3600, 3601, 3602, 3603, 3604, 7200, 7201, 7202, 7203,
    ] {
        expected_rows.push((value.to_string(), value as f64, value * 1000));
    }
    expected_rows.sort_by(|a, b| a.0.cmp(&b.0).then(a.2.cmp(&b.2)));

    // Test with different semaphore sizes (num_partitions controls Semaphore::new(num_partitions)).
    for num_partitions in [1, 2] {
        let request = ScanRequest {
            distribution: Some(TimeSeriesDistribution::PerSeries),
            ..Default::default()
        };
        let scanner = engine.scanner(region_id, request).await.unwrap();
        let Scanner::Series(mut scanner) = scanner else {
            panic!("Scanner should be series scan");
        };

        // Collect all partition ranges and redistribute into `num_partitions` partitions.
        let raw_ranges: Vec<_> = scanner
            .properties()
            .partitions
            .iter()
            .flatten()
            .cloned()
            .collect();
        assert!(
            raw_ranges.len() >= 3,
            "expected at least 3 partition ranges, got {}",
            raw_ranges.len()
        );

        let mut new_ranges = vec![vec![]; num_partitions];
        for (i, range) in raw_ranges.into_iter().enumerate() {
            new_ranges[i % num_partitions].push(range);
        }
        scanner
            .prepare(PrepareRequest {
                ranges: Some(new_ranges),
                ..Default::default()
            })
            .unwrap();

        let actual_rows = collect_partition_rows_round_robin(&scanner, num_partitions).await;
        assert_eq!(
            expected_rows, actual_rows,
            "mismatch with num_partitions={num_partitions}"
        );
    }
}

#[rstest::rstest]
#[case(true)]
#[case(false)]
#[tokio::test]
async fn test_range_cache_bypasses_zoned_timestamp_literals(#[case] utc_first: bool) {
    use datafusion_expr::Expr;
    use datafusion_expr::expr::Cast;

    let mut env = TestEnv::new().await;
    let mut config = MitoConfig {
        range_result_cache_size: ReadableSize::mb(64),
        prefilter_result_cache_size: ReadableSize(0),
        ..Default::default()
    };
    config.index.result_cache_size = ReadableSize(0);
    let engine = env.create_engine(config).await;
    let region_id = RegionId::new(1, 1);
    let create = CreateRequestBuilder::new()
        .field_datatype(ConcreteDataType::date_datatype())
        .build();
    let rows = Rows {
        schema: test_util::rows_schema(&create),
        rows: vec![row(vec![
            ValueData::StringValue("a".to_string()),
            ValueData::DateValue(-1),
            ValueData::TimestampMillisecondValue(0),
        ])],
    };
    engine
        .handle_request(region_id, RegionRequest::Create(create))
        .await
        .unwrap();
    test_util::put_rows(&engine, region_id, rows).await;
    test_util::flush_region(&engine, region_id, None).await;

    // Epoch zero is 1969-12-31 in Los Angeles but 1970-01-01 in UTC.
    // DataFusion considers the two timestamp literals equal.
    for utc in [utc_first, !utc_first] {
        let zone = if utc { "UTC" } else { "America/Los_Angeles" };
        let timestamp = lit(ScalarValue::TimestampSecond(Some(0), Some(zone.into())));
        let lower = Expr::Cast(Cast::new(Box::new(timestamp), DataType::Date32));
        let request = ScanRequest {
            filters: vec![
                col("tag_0").eq(lit("a")),
                col("field_0").between(lower, lit(ScalarValue::Date32(Some(0)))),
            ],
            ..Default::default()
        };
        let batches =
            RecordBatches::try_collect(engine.scan_to_stream(region_id, request).await.unwrap())
                .await
                .unwrap();
        assert_eq!(
            batches.iter().map(|batch| batch.num_rows()).sum::<usize>(),
            usize::from(!utc),
            "{zone}"
        );
    }
    engine.stop().await.unwrap();
}

/// Regression test: `ts = a OR ts = b` extracts to a `TimestampRange` that
/// `GenericRange::or` widens into `[min(a, b), max(a, b) + 1)`. Two such
/// predicates with different `a` values can both extract to ranges that cover
/// the same partition while selecting different (or no) rows. The previous
/// cover check would strip both predicates from the cache key, letting the
/// second scan return the first scan's cached row.
#[tokio::test]
async fn test_range_cache_separates_or_equality_time_filters() {
    let mut env = TestEnv::new().await;
    let engine = env
        .create_engine(MitoConfig {
            default_flat_format: true,
            // Explicitly enable the range result cache: the bug only reproduces
            // when the second scan can replay the first scan's cached batches.
            range_result_cache_size: ReadableSize::mb(64),
            ..Default::default()
        })
        .await;

    let region_id = RegionId::new(1, 1);
    let request = CreateRequestBuilder::new().build();
    let column_schemas = test_util::rows_schema(&request);

    engine
        .handle_request(region_id, RegionRequest::Create(request))
        .await
        .unwrap();

    // Partition rows ts=5..10 (5000ms..9000ms), flushed to SST.
    test_util::put_rows(
        &engine,
        region_id,
        Rows {
            schema: column_schemas.clone(),
            rows: test_util::build_rows(5, 10),
        },
    )
    .await;
    test_util::flush_region(&engine, region_id, None).await;

    let ts_lit = |ms: i64| lit(ScalarValue::TimestampMillisecond(Some(ms), None));
    let tag_filter = || col("tag_0").gt_eq(lit(ScalarValue::Utf8(Some("0".to_string()))));

    // First scan: (ts = 5000) OR (ts = 100000) -- extracts to `[5000, 100001)`,
    // which covers the partition `[5000, 9000]`. Selects ts=5.
    let stream = engine
        .scan_to_stream(
            region_id,
            ScanRequest {
                filters: vec![
                    tag_filter(),
                    col("ts").eq(ts_lit(5000)).or(col("ts").eq(ts_lit(100000))),
                ],
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let batches = RecordBatches::try_collect(stream).await.unwrap();
    let expected_first = "\
+-------+---------+---------------------+
| tag_0 | field_0 | ts                  |
+-------+---------+---------------------+
| 5     | 5.0     | 1970-01-01T00:00:05 |
+-------+---------+---------------------+";
    assert_eq!(expected_first, batches.pretty_print().unwrap());

    // Second scan: (ts = 3000) OR (ts = 100000) -- extracts to `[3000, 100001)`,
    // which also covers the partition. Selects nothing. With the buggy cover
    // check both scans built the same cache key (tag filter only), so this scan
    // would replay the first scan's cached row and incorrectly return ts=5.
    let stream = engine
        .scan_to_stream(
            region_id,
            ScanRequest {
                filters: vec![
                    tag_filter(),
                    col("ts").eq(ts_lit(3000)).or(col("ts").eq(ts_lit(100000))),
                ],
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let batches = RecordBatches::try_collect(stream).await.unwrap();
    let row_count: usize = batches.iter().map(|b| b.num_rows()).sum();
    assert_eq!(
        0,
        row_count,
        "expected empty result, got: {}",
        batches.pretty_print().unwrap()
    );
}

#[tokio::test]
async fn test_exact_sequence_read_compacted_sst_with_preserve_row_sequence() {
    let mut env = TestEnv::new().await;
    // Keep the explicit compaction below as the only compaction, so this test
    // proves that the files are rewritten rather than observing an earlier
    // background compaction.
    let engine = env
        .create_engine(MitoConfig {
            min_compaction_interval: std::time::Duration::from_secs(60 * 60),
            schedule_compaction_after_edit: false,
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
        .insert_option("compaction.twcs.trigger_file_num", "2")
        .insert_option("append_mode", "true")
        .insert_option("preserve_row_sequence", "true")
        .build();
    let column_schemas = test_util::rows_schema(&request);

    engine
        .handle_request(region_id, RegionRequest::Create(request))
        .await
        .unwrap();

    // Flush 3 SSTs so the twcs compaction (trigger file num 2) can merge them.
    for (start, end) in [(0, 3), (3, 6), (6, 9)] {
        let rows = Rows {
            schema: column_schemas.clone(),
            rows: test_util::build_rows(start, end),
        };
        test_util::put_rows(&engine, region_id, rows).await;
        test_util::flush_region(&engine, region_id, None).await;
    }

    engine
        .handle_request(
            region_id,
            RegionRequest::Compact(RegionCompactRequest::default()),
        )
        .await
        .unwrap();

    let region = engine.get_region(region_id).unwrap();
    let version = region.version();
    let output_files = version
        .ssts
        .levels()
        .iter()
        .flat_map(|level| level.files.values())
        .collect::<Vec<_>>();
    assert_eq!(1, output_files.len(), "three input SSTs must be rewritten");
    assert!(output_files[0].meta_ref().preserve_row_sequence);

    // The compacted SST still preserves per-row sequences: the exact (2, 7] range
    // returns rows with sequence 3..=7 even though C and H are older than the
    // flushed frontier (which would normally fail the stale fences).
    let stream = engine
        .scan_to_stream(
            region_id,
            ScanRequest {
                memtable_min_sequence: Some(2),
                memtable_max_sequence: Some(7),
                exact_sequence_range: true,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let batches = RecordBatches::try_collect(stream).await.unwrap();
    assert_eq!(
        batches.pretty_print().unwrap(),
        "\
+-------+---------+---------------------+
| tag_0 | field_0 | ts                  |
+-------+---------+---------------------+
| 2     | 2.0     | 1970-01-01T00:00:02 |
| 3     | 3.0     | 1970-01-01T00:00:03 |
| 4     | 4.0     | 1970-01-01T00:00:04 |
| 5     | 5.0     | 1970-01-01T00:00:05 |
| 6     | 6.0     | 1970-01-01T00:00:06 |
+-------+---------+---------------------+"
    );
}

/// P0 regression: historical MemtableOnly reads must keep every fence even when
/// the region preserves per-row sequences. The exact capability is only granted
/// to the explicit `sequence_range` mode; a memtable-only scan whose checkpoint
/// is behind the flushed frontier must stay stale instead of silently returning
/// an incomplete delta.
#[tokio::test]
async fn test_exact_sequence_read_memtable_only_keeps_fences_with_preserve_option() {
    let mut env = TestEnv::with_prefix("test_exact_sequence_read_memtable_only_keeps_fences").await;
    let engine = env.create_engine(MitoConfig::default()).await;

    let region_id = RegionId::new(1, 1);
    let request = CreateRequestBuilder::new()
        .insert_option("append_mode", "true")
        .insert_option("preserve_row_sequence", "true")
        .build();
    let column_schemas = test_util::rows_schema(&request);

    engine
        .handle_request(region_id, RegionRequest::Create(request))
        .await
        .unwrap();

    let rows = Rows {
        schema: column_schemas,
        rows: test_util::build_rows(0, 3),
    };
    test_util::put_rows(&engine, region_id, rows).await;
    test_util::flush_region(&engine, region_id, None).await;

    let err = engine
        .scanner(
            region_id,
            ScanRequest {
                memtable_min_sequence: Some(0),
                memtable_max_sequence: Some(3),
                skip_sst_files: true,
                ..Default::default()
            },
        )
        .await
        .err()
        .expect("expected stale cursor error for memtable-only after flush");
    assert!(
        matches!(err, Error::IncrementalQueryStale { .. }),
        "unexpected err: {err}"
    );
}

/// SequenceRange mode on a region without preserve_row_sequence:
/// the exact capability is unavailable, both bounds are enforceable, so the
/// engine must return a structured unsupported error instead of approximating.
#[tokio::test]
async fn test_exact_sequence_range_unsupported_when_option_off() {
    let mut env = TestEnv::with_prefix("test_exact_sequence_range_unsupported_option_off").await;
    let engine = env.create_engine(MitoConfig::default()).await;

    let region_id = RegionId::new(1, 1);
    let request = CreateRequestBuilder::new()
        .insert_option("append_mode", "true")
        .build();
    let column_schemas = test_util::rows_schema(&request);

    engine
        .handle_request(region_id, RegionRequest::Create(request))
        .await
        .unwrap();

    let rows = Rows {
        schema: column_schemas,
        rows: test_util::build_rows(0, 3),
    };
    test_util::put_rows(&engine, region_id, rows).await;
    test_util::flush_region(&engine, region_id, None).await;

    // Bounds (3, 4] are both >= flushed frontier (3), so neither fence fires;
    // the region still cannot serve exact row-level filtering -> unsupported.
    let err = engine
        .scanner(
            region_id,
            ScanRequest {
                memtable_min_sequence: Some(3),
                memtable_max_sequence: Some(4),
                exact_sequence_range: true,
                ..Default::default()
            },
        )
        .await
        .err()
        .expect("expected sequence-range unsupported error");
    assert!(
        matches!(err, Error::SequenceRangeUnsupported { .. }),
        "unexpected err: {err}"
    );
    assert_eq!(err.status_code(), StatusCode::Unsupported);

    // A stale checkpoint still yields the structured stale error (rebind path).
    let err = engine
        .scanner(
            region_id,
            ScanRequest {
                memtable_min_sequence: Some(0),
                memtable_max_sequence: Some(4),
                exact_sequence_range: true,
                ..Default::default()
            },
        )
        .await
        .err()
        .expect("expected stale cursor error");
    assert!(
        matches!(err, Error::IncrementalQueryStale { .. }),
        "unexpected err: {err}"
    );
}

/// SequenceRange mode when a legacy file without the preserved-sequence marker
/// is present: exact capability unavailable -> structured unsupported error.
#[tokio::test]
async fn test_exact_sequence_range_unsupported_when_legacy_file() {
    let mut env = TestEnv::with_prefix("test_exact_sequence_range_unsupported_legacy_file").await;
    let engine = env.create_engine(MitoConfig::default()).await;

    let region_id = RegionId::new(1, 1);
    let request = CreateRequestBuilder::new()
        .insert_option("append_mode", "true")
        .insert_option("preserve_row_sequence", "true")
        .build();
    let column_schemas = test_util::rows_schema(&request);

    engine
        .handle_request(region_id, RegionRequest::Create(request))
        .await
        .unwrap();

    let rows = Rows {
        schema: column_schemas,
        rows: test_util::build_rows(0, 3),
    };
    test_util::put_rows(&engine, region_id, rows).await;
    test_util::flush_region(&engine, region_id, None).await;

    // Inject a legacy file without the preserved-sequence marker. The region
    // edit handler fills its max sequence with `committed + 1` (4), which is
    // greater than C=3: the unmarked file may still contain in-range rows, so
    // the exact capability is unavailable and the scan must fail with the
    // structured unsupported error. (An unmarked file with an unknown max
    // sequence fails closed in `files_allow_exact_sequence_range`, covered by
    // the unit test.)
    let edit = RegionEdit {
        series_indexes_to_add: Vec::new(),
        series_indexes_to_remove: Vec::new(),
        files_to_add: vec![
            FileMeta {
                region_id,
                file_id: FileId::random(),
                time_range: (
                    Timestamp::new_millisecond(0),
                    Timestamp::new_millisecond(1000),
                ),
                level: 0,
                file_size: 0,
                max_row_group_uncompressed_size: 0,
                available_indexes: Default::default(),
                indexes: vec![],
                index_file_size: 0,
                index_version: 0,
                num_rows: 0,
                num_row_groups: 0,
                sequence: None,
                partition_expr: None,
                num_series: 0,
                preserve_row_sequence: false,
                ..Default::default()
            }
            .into(),
        ],
        files_to_remove: vec![],
        timestamp_ms: None,
        compaction_time_window: None,
        flushed_entry_id: None,
        flushed_sequence: None,
        committed_sequence: None,
        ..Default::default()
    };
    engine.edit_region(region_id, edit).await.unwrap();

    let err = engine
        .scanner(
            region_id,
            ScanRequest {
                memtable_min_sequence: Some(3),
                memtable_max_sequence: Some(4),
                exact_sequence_range: true,
                ..Default::default()
            },
        )
        .await
        .err()
        .expect("expected sequence-range unsupported error");
    assert!(
        matches!(err, Error::SequenceRangeUnsupported { .. }),
        "unexpected err: {err}"
    );
    assert_eq!(err.status_code(), StatusCode::Unsupported);
}

/// Region edit assigns a target-local barrier to an imported foreign SST, so
/// exact sequence-range capability can admit it without trusting its source
/// region marker.
#[tokio::test]
async fn test_exact_sequence_range_accepts_foreign_file_with_target_barrier() {
    let mut env =
        TestEnv::with_prefix("test_exact_sequence_range_accepts_foreign_file_with_target_barrier")
            .await;
    let engine = env.create_engine(MitoConfig::default()).await;

    let region_id = RegionId::new(1, 1);
    let request = CreateRequestBuilder::new()
        .insert_option("append_mode", "true")
        .insert_option("preserve_row_sequence", "true")
        .build();
    let column_schemas = test_util::rows_schema(&request);
    engine
        .handle_request(region_id, RegionRequest::Create(request))
        .await
        .unwrap();

    test_util::put_rows(
        &engine,
        region_id,
        Rows {
            schema: column_schemas,
            rows: test_util::build_rows(0, 3),
        },
    )
    .await;
    test_util::flush_region(&engine, region_id, None).await;

    engine
        .edit_region(
            region_id,
            RegionEdit {
                series_indexes_to_add: Vec::new(),
                series_indexes_to_remove: Vec::new(),
                files_to_add: vec![
                    FileMeta {
                        region_id: RegionId::new(1, 2),
                        file_id: FileId::random(),
                        time_range: (
                            Timestamp::new_millisecond(0),
                            Timestamp::new_millisecond(1000),
                        ),
                        level: 0,
                        file_size: 0,
                        max_row_group_uncompressed_size: 0,
                        available_indexes: Default::default(),
                        indexes: vec![],
                        index_file_size: 0,
                        index_version: 0,
                        num_rows: 0,
                        num_row_groups: 0,
                        sequence: None,
                        partition_expr: None,
                        num_series: 0,
                        preserve_row_sequence: true,
                        ..Default::default()
                    }
                    .into(),
                ],
                files_to_remove: vec![],
                timestamp_ms: None,
                compaction_time_window: None,
                flushed_entry_id: None,
                flushed_sequence: None,
                committed_sequence: None,
                ..Default::default()
            },
        )
        .await
        .unwrap();

    let version = engine.get_region(region_id).unwrap().version();
    let foreign_file = version
        .ssts
        .levels()
        .iter()
        .flat_map(|level| level.files.values())
        .find(|file| file.region_id() != region_id)
        .expect("foreign file should remain source-owned");
    assert!(
        foreign_file.meta_ref().sequence.is_some(),
        "region edit must assign a target-local barrier"
    );

    engine
        .scanner(
            region_id,
            ScanRequest {
                memtable_min_sequence: Some(3),
                memtable_max_sequence: Some(4),
                exact_sequence_range: true,
                ..Default::default()
            },
        )
        .await
        .expect("foreign file with target barrier should be exact-capable");
}

/// Exact sequence-range reads only require preserved row sequences in the
/// SSTs selected by their time range. A legacy SST outside that range cannot
/// contain a row in `(C, H]` for this request.
#[tokio::test]
async fn test_exact_sequence_range_ignores_time_pruned_unmarked_sst() {
    let mut env =
        TestEnv::with_prefix("test_exact_sequence_range_ignores_time_pruned_unmarked_sst").await;
    let engine = env.create_engine(MitoConfig::default()).await;

    let region_id = RegionId::new(1, 1);
    let request = CreateRequestBuilder::new()
        .insert_option("append_mode", "true")
        .build();
    let column_schemas = test_util::rows_schema(&request);
    engine
        .handle_request(region_id, RegionRequest::Create(request))
        .await
        .unwrap();

    // The old, unmarked SST covers timestamps 0s..2s.
    test_util::put_rows(
        &engine,
        region_id,
        Rows {
            schema: column_schemas.clone(),
            rows: test_util::build_rows(0, 3),
        },
    )
    .await;
    test_util::flush_region(&engine, region_id, None).await;

    engine
        .handle_request(
            region_id,
            RegionRequest::Alter(RegionAlterRequest {
                kind: AlterKind::SetRegionOptions {
                    options: vec![SetRegionOption::PreserveRowSequence(true)],
                },
            }),
        )
        .await
        .unwrap();

    // The selected SST covers timestamps 10s..12s and carries the marker.
    test_util::put_rows(
        &engine,
        region_id,
        Rows {
            schema: column_schemas,
            rows: test_util::build_rows(10, 13),
        },
    )
    .await;
    test_util::flush_region(&engine, region_id, None).await;

    let stream = engine
        .scan_to_stream(
            region_id,
            ScanRequest {
                filters: vec![
                    col("ts").gt_eq(lit(ScalarValue::TimestampMillisecond(Some(10_000), None))),
                ],
                memtable_min_sequence: Some(3),
                memtable_max_sequence: Some(6),
                exact_sequence_range: true,
                ..Default::default()
            },
        )
        .await
        .expect("time-pruned unmarked SST must not disable exact reads");
    let batches = RecordBatches::try_collect(stream).await.unwrap();
    assert_eq!(
        3,
        batches.iter().map(|batch| batch.num_rows()).sum::<usize>()
    );
}

/// Regression for #8865: a legacy (unmarked) SST written before the preserve
/// option was enabled is excluded from exact scans once Flow's cursor reaches
/// its admission barrier. A newer barrier still fails closed; normal scans
/// continue to return every row.
#[tokio::test]
async fn test_exact_sequence_after_enable_with_old_unmarked_sst() {
    let mut env =
        TestEnv::with_prefix("test_exact_sequence_after_enable_with_old_unmarked_sst").await;
    let engine = env.create_engine(MitoConfig::default()).await;

    let region_id = RegionId::new(1, 1);
    let request = CreateRequestBuilder::new()
        .insert_option("append_mode", "true")
        .build();
    let column_schemas = test_util::rows_schema(&request);

    engine
        .handle_request(region_id, RegionRequest::Create(request))
        .await
        .unwrap();

    // Old data flushed while the option was off: unmarked SST with max seq 3.
    test_util::put_rows(
        &engine,
        region_id,
        Rows {
            schema: column_schemas.clone(),
            rows: test_util::build_rows(0, 3),
        },
    )
    .await;
    test_util::flush_region(&engine, region_id, None).await;

    // Enable the preserve option; later flushes carry the marker.
    engine
        .handle_request(
            region_id,
            RegionRequest::Alter(RegionAlterRequest {
                kind: AlterKind::SetRegionOptions {
                    options: vec![SetRegionOption::PreserveRowSequence(true)],
                },
            }),
        )
        .await
        .unwrap();

    // New marked data: seq 4..9 in two flushed SSTs.
    for (start, end) in [(3, 6), (6, 9)] {
        test_util::put_rows(
            &engine,
            region_id,
            Rows {
                schema: column_schemas.clone(),
                rows: test_util::build_rows(start, end),
            },
        )
        .await;
        test_util::flush_region(&engine, region_id, None).await;
    }

    let mut markers = engine
        .get_region(region_id)
        .unwrap()
        .version()
        .ssts
        .levels()
        .iter()
        .flat_map(|level| level.files.values())
        .map(|file| file.meta_ref().preserve_row_sequence)
        .collect::<Vec<_>>();
    markers.sort_unstable();
    assert_eq!(vec![false, true, true], markers);

    // The legacy file's barrier is 3, so C=9 excludes it and the marked SSTs
    // are row-level filtered normally.
    let scanner = engine
        .scanner(
            region_id,
            ScanRequest {
                memtable_min_sequence: Some(9),
                memtable_max_sequence: Some(10),
                exact_sequence_range: true,
                ..Default::default()
            },
        )
        .await
        .expect("barrier should permit the exact scan");
    assert_eq!(0, scanner.num_files(), "barrier file must be skipped");

    // Normal scans still return everything.
    let stream = engine
        .scan_to_stream(region_id, ScanRequest::default())
        .await
        .unwrap();
    let batches = RecordBatches::try_collect(stream).await.unwrap();
    assert_eq!(9, batches.iter().map(|b| b.num_rows()).sum::<usize>());
}

/// Exact sequence-range mode must read every time-matching SST, so the legacy
/// `sst_min_sequence` file-pruning hint is incompatible: it could silently skip
/// a preserved file that still contains rows inside `(min, max]`. The request
/// must be rejected with the structured unsupported error, not approximated.
#[tokio::test]
async fn test_exact_sequence_range_rejects_sst_min_sequence_hint() {
    let mut env =
        TestEnv::with_prefix("test_exact_sequence_range_rejects_sst_min_sequence_hint").await;
    let engine = env.create_engine(MitoConfig::default()).await;

    let region_id = RegionId::new(1, 1);
    let request = CreateRequestBuilder::new()
        .insert_option("append_mode", "true")
        .insert_option("preserve_row_sequence", "true")
        .build();
    let column_schemas = test_util::rows_schema(&request);

    engine
        .handle_request(region_id, RegionRequest::Create(request))
        .await
        .unwrap();

    let rows = Rows {
        schema: column_schemas,
        rows: test_util::build_rows(0, 3),
    };
    test_util::put_rows(&engine, region_id, rows).await;
    test_util::flush_region(&engine, region_id, None).await;

    // Non-trivial `sst_min_sequence` hint combined with an exact range: the
    // pruning hint could drop the preserved file (whose max sequence is 3)
    // for lower thresholds, losing in-range rows, so reject explicitly.
    let err = engine
        .scanner(
            region_id,
            ScanRequest {
                memtable_min_sequence: Some(0),
                memtable_max_sequence: Some(1),
                sst_min_sequence: Some(2),
                exact_sequence_range: true,
                ..Default::default()
            },
        )
        .await
        .err()
        .expect("expected sequence-range unsupported error");
    assert!(
        matches!(err, Error::SequenceRangeUnsupported { .. }),
        "unexpected err: {err}"
    );
    assert_eq!(err.status_code(), StatusCode::Unsupported);

    // Without the hint the exact scan must still read the SST (no data loss).
    let stream = engine
        .scan_to_stream(
            region_id,
            ScanRequest {
                memtable_min_sequence: Some(0),
                memtable_max_sequence: Some(1),
                exact_sequence_range: true,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let batches = RecordBatches::try_collect(stream).await.unwrap();
    let row_count: usize = batches.iter().map(|b| b.num_rows()).sum();
    assert_eq!(1, row_count, "expected seq 1 only");
}

/// Exact `(0, 1]` scans must not let the row-group-level `LastRow` shortcut drop
/// in-range rows: a series with seq 1 at t1 and seq 2 at t2 must return seq 1
/// (t1) instead of being reduced to seq 2 (t2) and then filtered out. Non-exact
/// `LastRow` scans keep their existing behavior (only the last row per series).
#[tokio::test]
async fn test_exact_sequence_read_with_last_row_selector_keeps_in_range_rows() {
    let mut env = TestEnv::with_prefix("test_exact_sequence_read_with_last_row_selector").await;
    let engine = env.create_engine(MitoConfig::default()).await;

    let region_id = RegionId::new(1, 1);
    let request = CreateRequestBuilder::new()
        .insert_option("append_mode", "true")
        .insert_option("preserve_row_sequence", "true")
        .build();
    let column_schemas = test_util::rows_schema(&request);

    engine
        .handle_request(region_id, RegionRequest::Create(request))
        .await
        .unwrap();

    // Same series/tag: seq 1 at t1 (field 1.0), seq 2 at t2 (field 2.0).
    let rows = Rows {
        schema: column_schemas,
        rows: test_util::build_rows_for_key("series", 1, 3, 1),
    };
    test_util::put_rows(&engine, region_id, rows).await;
    test_util::flush_region(&engine, region_id, None).await;

    let scan = async |request: ScanRequest| -> String {
        let stream = engine.scan_to_stream(region_id, request).await.unwrap();
        let batches = RecordBatches::try_collect(stream).await.unwrap();
        batches.pretty_print().unwrap()
    };

    // Exact (0, 1] with the LastRow selector: seq 1 (t1) must survive the
    // row-level sequence filter and be selected as the last row.
    assert_eq!(
        "\
+--------+---------+---------------------+
| tag_0  | field_0 | ts                  |
+--------+---------+---------------------+
| series | 1.0     | 1970-01-01T00:00:01 |
+--------+---------+---------------------+",
        scan(ScanRequest {
            memtable_min_sequence: Some(0),
            memtable_max_sequence: Some(1),
            exact_sequence_range: true,
            series_row_selector: Some(TimeSeriesRowSelector::LastRow { after_merge: false }),
            ..Default::default()
        })
        .await
    );

    // Non-exact LastRow scan (no regression): still returns only the last row
    // of the series, seq 2 (t2).
    assert_eq!(
        "\
+--------+---------+---------------------+
| tag_0  | field_0 | ts                  |
+--------+---------+---------------------+
| series | 2.0     | 1970-01-01T00:00:02 |
+--------+---------+---------------------+",
        scan(ScanRequest {
            series_row_selector: Some(TimeSeriesRowSelector::LastRow { after_merge: false }),
            ..Default::default()
        })
        .await
    );
}

/// Exact delta spanning both SSTs and the memtable: rows after C that are partly
/// flushed and partly still in the memtable must all be returned, with the H
/// watermark respected.
#[tokio::test]
async fn test_exact_sequence_read_partial_sst_partial_memtable() {
    let mut env =
        TestEnv::with_prefix("test_exact_sequence_read_partial_sst_partial_memtable").await;
    let engine = env.create_engine(MitoConfig::default()).await;

    let region_id = RegionId::new(1, 1);
    let request = CreateRequestBuilder::new()
        .insert_option("append_mode", "true")
        .insert_option("preserve_row_sequence", "true")
        .build();
    let column_schemas = test_util::rows_schema(&request);

    engine
        .handle_request(region_id, RegionRequest::Create(request))
        .await
        .unwrap();

    // seq 1..3 flushed into an SST.
    let rows = Rows {
        schema: column_schemas.clone(),
        rows: test_util::build_rows(0, 3),
    };
    test_util::put_rows(&engine, region_id, rows).await;
    test_util::flush_region(&engine, region_id, None).await;

    // seq 4..6 stay in the memtable.
    let rows = Rows {
        schema: column_schemas,
        rows: test_util::build_rows(3, 6),
    };
    test_util::put_rows(&engine, region_id, rows).await;

    let scan_exact = async |min: Option<u64>, max: Option<u64>| -> String {
        let stream = engine
            .scan_to_stream(
                region_id,
                ScanRequest {
                    memtable_min_sequence: min,
                    memtable_max_sequence: max,
                    exact_sequence_range: true,
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        let batches = RecordBatches::try_collect(stream).await.unwrap();
        batches.pretty_print().unwrap()
    };

    // The merged output order across SST + memtable sources is not guaranteed,
    // and each source batch repeats the pretty-printed header row, so compare
    // only the data rows (excluding header/separator lines).
    let result = scan_exact(Some(2), Some(6)).await;
    let mut rows = result
        .lines()
        .filter(|l| l.starts_with("| ") && !l.starts_with("| tag_0 "))
        .collect::<Vec<_>>();
    rows.sort_unstable();
    assert_eq!(
        vec![
            "| 2     | 2.0     | 1970-01-01T00:00:02 |",
            "| 3     | 3.0     | 1970-01-01T00:00:03 |",
            "| 4     | 4.0     | 1970-01-01T00:00:04 |",
            "| 5     | 5.0     | 1970-01-01T00:00:05 |",
        ],
        rows,
        "unexpected set for (2, 6]:\n{result}"
    );
}

/// Builds a bulk insert request with rows `[start, end)` in the flat schema.
fn build_bulk_insert_request(
    region_id: RegionId,
    start: usize,
    end: usize,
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
        (start..end).map(|value| value.to_string()),
    )) as ArrayRef;
    let field = Arc::new(Float64Array::from_iter_values(
        (start..end).map(|value| value as f64),
    )) as ArrayRef;
    let ts = Arc::new(TimestampMillisecondArray::from_iter_values(
        (start..end).map(|value| value as i64 * 1000),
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

async fn create_bulk_regions(engine: &crate::engine::MitoEngine, src: RegionId, dst: RegionId) {
    for (id, dir) in [(src, "src/"), (dst, "dst/")] {
        let request = CreateRequestBuilder::new()
            .table_dir(dir)
            .insert_option("memtable.type", "bulk")
            .build();
        engine
            .handle_request(id, RegionRequest::Create(request))
            .await
            .unwrap();
    }
}

async fn open_partial_bulk_scan(
    engine: &crate::engine::MitoEngine,
    src: RegionId,
    rows: usize,
) -> SendableRecordBatchStream {
    // Keep the first part small so the scan can return a batch with data still unread.
    for range in [0..128, 128..rows] {
        let bulk = build_bulk_insert_request(src, range.start, range.end);
        engine
            .handle_request(src, RegionRequest::BulkInserts(bulk))
            .await
            .unwrap();
    }
    let mut scan = engine
        .scan_to_stream(src, ScanRequest::default())
        .await
        .unwrap();
    let first_rows = scan.try_next().await.unwrap().unwrap().num_rows();
    assert!(first_rows < rows);
    scan
}

#[rstest::rstest]
#[case::allows_rolling_writes(ReadableSize::mb(4), false)]
#[case::rejects_write(ReadableSize::kb(128), true)]
#[tokio::test]
async fn test_flushed_bulk_scan_write_pressure(
    #[case] reject_size: ReadableSize,
    #[case] reject: bool,
) {
    use tokio::time::timeout;

    let mut env = TestEnv::new().await;
    let config = MitoConfig {
        num_workers: 1,
        global_write_buffer_size: ReadableSize::kb(64),
        global_write_buffer_reject_size: reject_size,
        ..Default::default()
    };
    let stall_threshold = config.global_write_buffer_size.as_bytes() as usize;
    let engine = env.create_engine_with(config, None, None, None).await;
    let src = RegionId::new(1, 1);
    let dst = RegionId::new(2, 1);
    let source = CreateRequestBuilder::new()
        .insert_option("memtable.type", "bulk")
        .build();
    let target = CreateRequestBuilder::new()
        .table_dir("dst/")
        .insert_option("memtable.type", "bulk")
        .build();
    for (id, request) in [(src, source), (dst, target)] {
        engine
            .handle_request(id, RegionRequest::Create(request))
            .await
            .unwrap();
    }

    const ROWS: usize = 32_768;
    let scan = open_partial_bulk_scan(&engine, src, ROWS).await;

    // Flush first so the worker's retry on flush completion cannot mask a stalled write.
    test_util::flush_region(&engine, src, None).await;
    let workers = &engine.inner.workers;
    let retained = workers.write_buffer_usage();
    assert!(
        retained >= stall_threshold,
        "scan retained only {retained} bytes"
    );

    if reject {
        let bulk = build_bulk_insert_request(dst, 0, 1);
        let result = timeout(
            Duration::from_secs(10),
            engine.handle_request(dst, RegionRequest::BulkInserts(bulk)),
        )
        .await
        .expect("write stalled instead of rejecting at the hard limit");
        assert!(matches!(
            result
                .unwrap_err()
                .into_inner()
                .as_any()
                .downcast_ref::<Error>(),
            Some(Error::RejectWrite { .. })
        ));
    } else {
        assert!(
            retained < reject_size.as_bytes() as usize,
            "retained bytes ({retained}) already reached reject threshold ({reject_size})"
        );
        // Exhaust the allowance repeatedly while the source scan stays open.
        const BATCH_ROWS: usize = 4_096;
        for batch_idx in 0..(ROWS / BATCH_ROWS) {
            let start = batch_idx * BATCH_ROWS;
            let bulk = build_bulk_insert_request(dst, start, start + BATCH_ROWS);
            let resp = timeout(
                Duration::from_secs(10),
                engine.handle_request(dst, RegionRequest::BulkInserts(bulk)),
            )
            .await
            .expect("destination write stalled on memory retained by the flushed scan")
            .unwrap();
            assert_eq!(BATCH_ROWS, resp.affected_rows);
        }
        assert!(
            engine.region_statistic(dst).unwrap().sst_num >= 1,
            "proactive flushes never ran on dst under retained scan pressure"
        );
    }
    assert!(workers.write_buffer_usage() >= retained);

    drop(scan);
    // Drain any remaining destination data before checking the scan's memory charge.
    if !reject {
        test_util::flush_region(&engine, dst, None).await;
    }
    super::object_store_wal_test::wait_until(|| workers.write_buffer_usage() < stall_threshold)
        .await;
}

#[tokio::test]
async fn test_bulk_scan_charges_retire_with_last_memtable_owner() {
    use crate::flush::{WriteBufferManager, WriteBufferManagerImpl};

    let mut env = TestEnv::new().await;
    let config = MitoConfig::default();
    let manager = Arc::new(WriteBufferManagerImpl::from_config(&config));
    let engine = env
        .create_engine_with(config, Some(manager.clone()), None, None)
        .await;
    let src = RegionId::new(1, 1);
    let request = CreateRequestBuilder::new()
        .insert_option("memtable.type", "bulk")
        .build();
    engine
        .handle_request(src, RegionRequest::Create(request))
        .await
        .unwrap();

    let scan = open_partial_bulk_scan(&engine, src, 8_192).await;
    let snapshot = engine.read_snapshot(src).unwrap();
    test_util::flush_region(&engine, src, None).await;
    // The snapshot holds the old memtable. Only the scan's parts outlive it.
    assert!(!manager.has_retained_bytes());
    drop(snapshot);
    assert!(manager.has_retained_bytes());
    drop(scan);
}

#[tokio::test]
async fn test_retiring_scan_rechecks_pressure_before_retrying_writes() {
    use tokio::time::timeout;

    use crate::engine::listener::StallListener;

    let mut env = TestEnv::new().await;
    let listener = Arc::new(StallListener::default());
    let config = MitoConfig {
        num_workers: 2,
        global_write_buffer_size: ReadableSize::kb(640),
        global_write_buffer_reject_size: ReadableSize::mb(4),
        ..Default::default()
    };
    let engine = env
        .create_engine_with(config, None, Some(listener.clone()), None)
        .await;
    let src = RegionId::new(1, 1);
    let dst = RegionId::new(2, 1);
    create_bulk_regions(&engine, src, dst).await;

    // Pin two successive memtables across flushes. The second alone exceeds the soft limit.
    let scan = open_partial_bulk_scan(&engine, src, 8_192).await;
    let first = engine.read_snapshot(src).unwrap();
    test_util::flush_region(&engine, src, None).await;
    let bulk = build_bulk_insert_request(src, 8_192, 24_576);
    engine
        .handle_request(src, RegionRequest::BulkInserts(bulk))
        .await
        .unwrap();
    let second = engine.read_snapshot(src).unwrap();
    test_util::flush_region(&engine, src, None).await;

    let bulk = build_bulk_insert_request(dst, 0, 1);
    let write = engine.handle_request(dst, RegionRequest::BulkInserts(bulk));
    tokio::pin!(write);
    let limit = Duration::from_secs(10);
    tokio::select! {
        result = &mut write => panic!("write did not stall: {result:?}"),
        result = timeout(limit, listener.wait()) => result.expect("write did not stall"),
    }

    // Retiring the first memtable wakes the destination worker. A control request
    // drains any writes it submitted on that notification before replying.
    drop(first);
    let _pause = engine.pause_compaction(dst).await.unwrap();
    assert_eq!(0, engine.get_committed_sequence(dst).await.unwrap());

    drop(second);
    let response = timeout(limit, write).await.unwrap().unwrap();
    assert_eq!(1, response.affected_rows);
    drop(scan);
}

#[tokio::test]
async fn test_retained_scan_starts_target_flush_before_next_write() {
    use tokio::sync::Notify;
    use tokio::time::timeout;

    use super::object_store_wal_test::count_rows;

    #[derive(Default)]
    struct TargetFlushGate {
        started: Notify,
        stalled: Notify,
        resume: Notify,
    }

    const SRC: RegionId = RegionId::new(1, 1);
    const DST: RegionId = RegionId::new(2, 1);
    const WAIT: Duration = Duration::from_secs(10);

    #[async_trait]
    impl EventListener for TargetFlushGate {
        async fn on_flush_begin(&self, region_id: RegionId) {
            if region_id == DST {
                self.started.notify_one();
                self.resume.notified().await;
            }
        }

        fn on_write_stall(&self) {
            self.stalled.notify_one();
        }
    }

    let mut env = TestEnv::new().await;
    let gate = Arc::new(TargetFlushGate::default());
    let config = MitoConfig {
        num_workers: 1,
        global_write_buffer_size: ReadableSize::kb(640),
        global_write_buffer_reject_size: ReadableSize::mb(2),
        ..Default::default()
    };
    let soft_limit = config.global_write_buffer_size.as_bytes() as usize;
    let reject_limit = config.global_write_buffer_reject_size.as_bytes() as usize;
    let engine = env
        .create_engine_with(config, None, Some(gate.clone()), None)
        .await;
    create_bulk_regions(&engine, SRC, DST).await;

    let scan = open_partial_bulk_scan(&engine, SRC, 8_192).await;
    test_util::flush_region(&engine, SRC, None).await;

    let workers = &engine.inner.workers;
    let retained = workers.write_buffer_usage();
    let allowance = soft_limit / 2;
    assert!((allowance..soft_limit).contains(&retained));

    // Cross the flush threshold halfway through the allowance, before writes stall.
    let write_batch = |start, end| {
        let bulk = build_bulk_insert_request(DST, start, end);
        engine.handle_request(DST, RegionRequest::BulkInserts(bulk))
    };
    write_batch(0, 4_096).await.unwrap();
    let written = workers.write_buffer_usage() - retained;
    assert!((allowance / 2..allowance).contains(&written));
    timeout(WAIT, gate.started.notified())
        .await
        .expect("the first batch did not start a flush");

    // The second batch can still enter. It exhausts the allowance, stalling the third.
    timeout(WAIT, write_batch(4_096, 6_144))
        .await
        .expect("write stalled before exhausting the allowance")
        .unwrap();
    assert!((retained + allowance..reject_limit).contains(&workers.write_buffer_usage()));
    let write = write_batch(6_144, 6_145);
    tokio::pin!(write);
    tokio::select! {
        result = &mut write => panic!("write completed before the flush: {result:?}"),
        stalled = timeout(WAIT, gate.stalled.notified()) => stalled.expect("write did not stall"),
    }
    gate.resume.notify_one();
    let result = timeout(WAIT, write).await.unwrap().unwrap();
    assert_eq!(1, result.affected_rows);
    assert_eq!(6_145, count_rows(&engine, DST).await);
    drop(scan);
}

#[tokio::test]
async fn test_retained_scan_rejects_staging_write_at_dynamic_limit() {
    use tokio::time::timeout;

    let mut env = TestEnv::new().await;
    let config = MitoConfig {
        num_workers: 1,
        global_write_buffer_size: ReadableSize::kb(280),
        global_write_buffer_reject_size: ReadableSize::kb(560),
        ..Default::default()
    };
    let soft_limit = config.global_write_buffer_size.as_bytes() as usize;
    let reject_limit = config.global_write_buffer_reject_size.as_bytes() as usize;
    let engine = env.create_engine_with(config, None, None, None).await;
    let src = RegionId::new(1, 1);
    let dst = RegionId::new(2, 1);
    create_bulk_regions(&engine, src, dst).await;
    super::staging_test::enter_staging(&engine, dst).await;

    let scan = open_partial_bulk_scan(&engine, src, 8_192).await;
    test_util::flush_region(&engine, src, None).await;
    let workers = &engine.inner.workers;
    let retained = workers.write_buffer_usage();
    assert!((soft_limit..reject_limit).contains(&retained));

    // The first batch exhausts the window without reaching either fixed rejection limit.
    let write_batch = |start, end| {
        let bulk = build_bulk_insert_request(dst, start, end);
        engine.handle_request(dst, RegionRequest::BulkInserts(bulk))
    };
    write_batch(0, 512).await.unwrap();
    let used = workers.write_buffer_usage();
    let window = (reject_limit - retained).div_ceil(2);
    assert!(used < reject_limit);
    assert!((window..soft_limit / 4).contains(&(used - retained)));

    let err = timeout(Duration::from_secs(5), write_batch(512, 513))
        .await
        .expect("staging write waited after the retained window was exhausted")
        .unwrap_err();
    assert!(matches!(
        err.into_inner().as_any().downcast_ref::<Error>(),
        Some(Error::RejectWrite { .. })
    ));

    // Background scan tasks can hold the buffers briefly after the stream drops.
    drop(scan);
    super::object_store_wal_test::wait_until(|| workers.write_buffer_usage() < soft_limit).await;
    write_batch(512, 513).await.unwrap();
}

#[tokio::test]
async fn test_retirement_rejects_a_queued_staging_write() {
    use tokio::time::timeout;

    use crate::engine::listener::StallListener;

    let mut env = TestEnv::new().await;
    let listener = Arc::new(StallListener::default());
    let config = MitoConfig {
        num_workers: 2,
        global_write_buffer_size: ReadableSize::kb(530),
        global_write_buffer_reject_size: ReadableSize::kb(560),
        ..Default::default()
    };
    let engine = env
        .create_engine_with(config, None, Some(listener.clone()), None)
        .await;
    let src = RegionId::new(1, 1);
    let dst = RegionId::new(2, 1);
    create_bulk_regions(&engine, src, dst).await;
    super::staging_test::enter_staging(&engine, dst).await;
    let write_batch = |start, end| {
        let bulk = build_bulk_insert_request(dst, start, end);
        engine.handle_request(dst, RegionRequest::BulkInserts(bulk))
    };
    write_batch(0, 512).await.unwrap();
    let scan = open_partial_bulk_scan(&engine, src, 8_192).await;
    let snapshot = engine.read_snapshot(src).unwrap();
    test_util::flush_region(&engine, src, None).await;

    let write = write_batch(512, 513);
    tokio::pin!(write);
    let limit = Duration::from_secs(10);
    tokio::select! {
        result = &mut write => panic!("write did not stall: {result:?}"),
        result = timeout(limit, listener.wait()) => result.expect("write did not stall"),
    }

    // Retirement shrinks the staging cap below the first batch's size even
    // though the global stall limit stays at 530 KiB.
    drop(snapshot);
    let err = timeout(limit, write).await.unwrap().unwrap_err();
    assert!(matches!(
        err.into_inner().as_any().downcast_ref::<Error>(),
        Some(Error::RejectWrite { .. })
    ));
    drop(scan);
}

#[tokio::test]
async fn test_truncate_with_open_bulk_scan_resumes_stalled_write() {
    use store_api::region_request::RegionTruncateRequest;
    use tokio::time::timeout;

    use crate::engine::listener::StallListener;

    let mut env = TestEnv::new().await;
    let listener = Arc::new(StallListener::default());
    let config = MitoConfig {
        // Keep the destination worker from flushing the source and retrying
        // the stalled write before truncation retires the source memtable.
        num_workers: 2,
        global_write_buffer_size: ReadableSize::kb(64),
        global_write_buffer_reject_size: ReadableSize::mb(16),
        ..Default::default()
    };
    let stall_threshold = config.global_write_buffer_size.as_bytes() as usize;
    let engine = env
        .create_engine_with(config, None, Some(listener.clone()), None)
        .await;
    let src = RegionId::new(1, 1);
    let dst = RegionId::new(2, 1);
    let source = CreateRequestBuilder::new()
        .insert_option("memtable.type", "bulk")
        .build();
    let target = CreateRequestBuilder::new().table_dir("dst/").build();
    let rows = Rows {
        schema: test_util::rows_schema(&target),
        rows: test_util::build_rows(0, 1),
    };
    for (id, request) in [(src, source), (dst, target)] {
        engine
            .handle_request(id, RegionRequest::Create(request))
            .await
            .unwrap();
    }

    const ROWS: usize = 32_768;
    let scan = open_partial_bulk_scan(&engine, src, ROWS).await;

    // `src` is still unflushed, so a destination write must stall on pressure.
    let write = test_util::put_rows(&engine, dst, rows);
    tokio::pin!(write);
    let limit = Duration::from_secs(10);
    tokio::select! {
        _ = &mut write => panic!("write completed while unflushed memtable exceeded stall limit"),
        result = timeout(limit, listener.wait()) => result.expect("write did not stall"),
    }

    // Truncating `src` drops its unflushed bulk memtable while `scan` keeps the buffers pinned.
    // Retiring the dropped memtable's charges must wake and admit the stalled write.
    engine
        .handle_request(src, RegionRequest::Truncate(RegionTruncateRequest::All))
        .await
        .unwrap();
    timeout(limit, write)
        .await
        .expect("truncating the scanned region did not resume the stalled write");

    let workers = &engine.inner.workers;
    assert!(
        workers.write_buffer_usage() >= stall_threshold,
        "open scan lost its memory charge after truncate"
    );
    drop(scan);
    super::object_store_wal_test::wait_until(|| workers.write_buffer_usage() < stall_threshold)
        .await;
}

#[tokio::test]
async fn test_bulk_skip_wal_recovery() {
    check_bulk_skip_wal_recovery(false, false, false).await;
    check_bulk_skip_wal_recovery(false, true, false).await;
    check_bulk_skip_wal_recovery(true, false, false).await;
    check_bulk_skip_wal_recovery(true, true, false).await;
}

#[tokio::test]
async fn test_bulk_skip_wal_close_recovery() {
    check_bulk_skip_wal_recovery(false, false, true).await;
    check_bulk_skip_wal_recovery(false, true, true).await;
    check_bulk_skip_wal_recovery(true, false, true).await;
    check_bulk_skip_wal_recovery(true, true, true).await;
}

async fn check_bulk_skip_wal_recovery(skip_wal: bool, flush: bool, close: bool) {
    let mut env = TestEnv::new().await;
    let engine = env.create_engine(MitoConfig::default()).await;
    let region_id = RegionId::new(1, 1);
    let request = CreateRequestBuilder::new()
        .insert_option("memtable.type", "bulk")
        .build();
    let table_dir = request.table_dir.clone();
    engine
        .handle_request(region_id, RegionRequest::Create(request))
        .await
        .unwrap();
    let mut request = build_bulk_insert_request(region_id, 0, 4);
    request.skip_wal = skip_wal;
    let affected = engine
        .handle_request(region_id, RegionRequest::BulkInserts(request))
        .await
        .unwrap();
    assert_eq!(affected.affected_rows, 4);
    let region = engine.get_region(region_id).unwrap();
    let current = region.version_control.current();
    assert_eq!(current.committed_sequence, 4);
    assert_eq!(current.last_entry_id, u64::from(!skip_wal));
    assert_eq!(current.version.flushed_entry_id, 0);
    let stream = engine
        .scan_to_stream(region_id, ScanRequest::default())
        .await
        .unwrap();
    assert_eq!(
        RecordBatches::try_collect(stream)
            .await
            .unwrap()
            .iter()
            .map(|b| b.num_rows())
            .sum::<usize>(),
        4
    );
    if flush {
        test_util::flush_region(&engine, region_id, None).await;
        let current = region.version_control.current();
        assert_eq!(current.last_entry_id, u64::from(!skip_wal));
        assert_eq!(current.version.flushed_sequence, 4);
        assert_eq!(
            engine
                .region_statistic(region_id)
                .unwrap()
                .manifest
                .data_flushed_entry_id(),
            u64::from(!skip_wal)
        );
    }
    let engine = if close {
        reopen_region(&engine, region_id, table_dir, false, HashMap::new()).await;
        assert_eq!(
            region.version().flushed_sequence,
            if flush || skip_wal { 4 } else { 0 }
        );
        engine
    } else {
        // Stopping the engine directly exercises recovery without close-time flush.
        let engine = env.reopen_engine(engine, MitoConfig::default()).await;
        engine
            .handle_request(
                region_id,
                RegionRequest::Open(RegionOpenRequest {
                    engine: String::new(),
                    table_dir,
                    path_type: store_api::region_request::PathType::Bare,
                    options: HashMap::new(),
                    skip_wal_replay: false,
                    checkpoint: None,
                    requirements: Default::default(),
                }),
            )
            .await
            .unwrap();
        engine
    };
    assert!(
        !engine
            .get_region(region_id)
            .unwrap()
            .version()
            .memtables
            .has_skip_wal_writes()
    );
    let stream = engine
        .scan_to_stream(region_id, ScanRequest::default())
        .await
        .unwrap();
    assert_eq!(
        RecordBatches::try_collect(stream)
            .await
            .unwrap()
            .iter()
            .map(|b| b.num_rows())
            .sum::<usize>(),
        if skip_wal && !flush && !close { 0 } else { 4 }
    );
}

#[tokio::test]
async fn test_bulk_skip_wal_flush_watermarks() {
    let mut env = TestEnv::new().await;
    let engine = env.create_engine(MitoConfig::default()).await;
    let region_id = RegionId::new(1, 1);
    engine
        .handle_request(
            region_id,
            RegionRequest::Create(
                CreateRequestBuilder::new()
                    .insert_option("memtable.type", "bulk")
                    .build(),
            ),
        )
        .await
        .unwrap();
    // Establish a persisted baseline, skip one bulk write, then resume WAL.
    for (round, skip_wal) in [false, true, false].into_iter().enumerate() {
        let region = engine.get_region(region_id).unwrap();
        let before = region.version_control.current();
        let mut request = build_bulk_insert_request(region_id, round * 4, (round + 1) * 4);
        request.skip_wal = skip_wal;
        let affected = engine
            .handle_request(region_id, RegionRequest::BulkInserts(request))
            .await
            .unwrap();
        assert_eq!(affected.affected_rows, 4);
        let expected_entry_id = before.last_entry_id + u64::from(!skip_wal);
        let after = region.version_control.current();
        assert_eq!(after.last_entry_id, expected_entry_id);
        assert_eq!(after.committed_sequence, before.committed_sequence + 4);
        assert_eq!(
            after.version.flushed_sequence,
            before.version.flushed_sequence
        );
        assert_eq!(
            engine
                .region_statistic(region_id)
                .unwrap()
                .manifest
                .data_flushed_entry_id(),
            before.version.flushed_entry_id
        );
        test_util::flush_region(&engine, region_id, None).await;
        let after = region.version_control.current();
        assert_eq!(after.last_entry_id, expected_entry_id);
        assert_eq!(after.version.flushed_sequence, (round as u64 + 1) * 4);
        assert_eq!(
            engine
                .region_statistic(region_id)
                .unwrap()
                .manifest
                .data_flushed_entry_id(),
            expected_entry_id
        );
    }
}

/// Bulk parts fold per-part sequences (commit-unit granularity): an exact range
/// keeps or drops each whole part. The same set must hold before and after flush.
#[tokio::test]
async fn test_exact_sequence_read_bulk_parts() {
    let mut env = TestEnv::with_prefix("test_exact_sequence_read_bulk_parts").await;
    let engine = env.create_engine(MitoConfig::default()).await;

    let region_id = RegionId::new(1, 1);
    let request = CreateRequestBuilder::new()
        .insert_option("append_mode", "true")
        .insert_option("preserve_row_sequence", "true")
        .insert_option("memtable.type", "bulk")
        .build();
    engine
        .handle_request(region_id, RegionRequest::Create(request))
        .await
        .unwrap();

    // Two bulk parts: [0,3) and [3,6). Each part carries one folded sequence.
    engine
        .handle_request(
            region_id,
            RegionRequest::BulkInserts(build_bulk_insert_request(region_id, 0, 3)),
        )
        .await
        .unwrap();
    engine
        .handle_request(
            region_id,
            RegionRequest::BulkInserts(build_bulk_insert_request(region_id, 3, 6)),
        )
        .await
        .unwrap();

    let scan_exact = async |min: Option<u64>, max: Option<u64>| -> String {
        let stream = engine
            .scan_to_stream(
                region_id,
                ScanRequest {
                    memtable_min_sequence: min,
                    memtable_max_sequence: max,
                    exact_sequence_range: true,
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        let batches = RecordBatches::try_collect(stream).await.unwrap();
        batches.pretty_print().unwrap()
    };

    let expected_all = "\
+-------+---------+---------------------+
| tag_0 | field_0 | ts                  |
+-------+---------+---------------------+
| 0     | 0.0     | 1970-01-01T00:00:00 |
| 1     | 1.0     | 1970-01-01T00:00:01 |
| 2     | 2.0     | 1970-01-01T00:00:02 |
| 3     | 3.0     | 1970-01-01T00:00:03 |
| 4     | 4.0     | 1970-01-01T00:00:04 |
| 5     | 5.0     | 1970-01-01T00:00:05 |
+-------+---------+---------------------+";

    // A wide range covering every folded part sequence returns all rows.
    assert_eq!(expected_all, scan_exact(Some(0), Some(100)).await);

    // Commit-unit granularity: a lower bound that excludes the first part's
    // folded sequence drops the whole first part, keeps the second.
    let scan = scan_exact(Some(2), Some(100)).await;
    assert!(
        !scan.contains("| 0 ") && !scan.contains("| 1 ") && !scan.contains("| 2 "),
        "first bulk part should be fully excluded, got:\n{scan}"
    );
    assert!(scan.contains("| 3 "), "second bulk part missing:\n{scan}");

    test_util::flush_region(&engine, region_id, None).await;
    assert_eq!(scan_exact(Some(2), Some(100)).await, scan);
}

/// Bulk commit publication ordering: the committed sequence must never cover a
/// bulk part before its rows are physically installed in the memtable. A scan
/// opening in the window between ordinary-memtable handling and bulk
/// installation binds H to the pre-bulk committed sequence, sees no bulk rows,
/// and a follow-up exact scan over the fresh range returns the bulk rows once.
#[tokio::test]
async fn test_bulk_write_sequence_not_committed_before_install() {
    let mut env =
        TestEnv::with_prefix("test_bulk_write_sequence_not_committed_before_install").await;
    let engine = env.create_engine(MitoConfig::default()).await;

    let region_id = RegionId::new(1, 1);
    let request = CreateRequestBuilder::new()
        .insert_option("append_mode", "true")
        .insert_option("preserve_row_sequence", "true")
        .insert_option("memtable.type", "bulk")
        .build();
    engine
        .handle_request(region_id, RegionRequest::Create(request))
        .await
        .unwrap();

    let committed_sequence = || {
        engine
            .find_region(region_id)
            .unwrap()
            .find_committed_sequence()
    };
    assert_eq!(0, committed_sequence());

    let mut barrier = crate::region_write_ctx::test_hooks::arm_bulk_install_barrier(
        region_id,
        engine
            .get_region(region_id)
            .unwrap()
            .version_control
            .clone(),
    );

    // Start a bulk write in the background; it pauses before installation.
    let engine_clone = engine.clone();
    let write_handle = tokio::spawn(async move {
        engine_clone
            .handle_request(
                region_id,
                RegionRequest::BulkInserts(build_bulk_insert_request(region_id, 0, 3)),
            )
            .await
            .unwrap();
    });

    // Wait until the write paused between memtable handling and bulk install.
    tokio::time::timeout(
        std::time::Duration::from_secs(10),
        barrier.wait_until_reached(),
    )
    .await
    .expect("bulk write never reached the install barrier");

    // Open the snapshot-bound scanner while the write is still paused at the
    // barrier: it must bind H to the pre-bulk committed sequence (0) because
    // the bulk part is not installed yet.
    let scanner = engine
        .scanner(
            region_id,
            ScanRequest {
                memtable_min_sequence: Some(0),
                snapshot_on_scan: true,
                exact_sequence_range: true,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(
        Some(0),
        scanner.snapshot_sequence(),
        "snapshot-bound scan must bind H to the pre-bulk committed sequence"
    );

    // The committed sequence must still be the pre-bulk value: publication
    // happens strictly after the bulk part is in the memtable.
    assert_eq!(
        0,
        committed_sequence(),
        "committed sequence leaked before the bulk part was installed"
    );

    // Release the barrier: the bulk part installs and the committed sequence
    // advances to cover it.
    barrier.release();
    write_handle.await.expect("bulk write should complete");
    assert_eq!(3, committed_sequence());

    // The scanner opened while paused stays bound at the pre-bulk H and so
    // sees no bulk rows.
    let stream = scanner.scan().await.unwrap();
    let batches = RecordBatches::try_collect(stream).await.unwrap();
    assert_eq!(
        0,
        batches.iter().map(|b| b.num_rows()).sum::<usize>(),
        "bulk rows visible to a snapshot bound before installation:\n{}",
        batches.pretty_print().unwrap()
    );

    // The follow-up exact scan over (pre_H, post_H] returns the bulk rows once.
    let stream = engine
        .scan_to_stream(
            region_id,
            ScanRequest {
                memtable_min_sequence: Some(0),
                memtable_max_sequence: Some(3),
                exact_sequence_range: true,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let batches = RecordBatches::try_collect(stream).await.unwrap();
    assert_eq!(
        3,
        batches.iter().map(|b| b.num_rows()).sum::<usize>(),
        "bulk rows must be returned exactly once:\n{}",
        batches.pretty_print().unwrap()
    );
    let pretty = batches.pretty_print().unwrap();
    for tag in ["0", "1", "2"] {
        assert!(
            pretty.contains(&format!("| {tag} ")),
            "bulk row {tag} missing from (0, 3]:\n{pretty}"
        );
    }
}

/// Compaction must not allocate a new sequence that can collide with the next
/// write. Preserve the input's effective row sequence and file-level bound.
#[tokio::test]
async fn test_non_preserve_compaction_sequence_collision() {
    for flat_format in [false, true] {
        test_non_preserve_compaction_sequence_collision_with_format(flat_format).await;
    }
}

async fn test_non_preserve_compaction_sequence_collision_with_format(flat_format: bool) {
    let mut env = TestEnv::with_prefix("test_non_preserve_compaction_sequence_collision").await;
    let engine = env
        .create_engine(MitoConfig {
            default_flat_format: flat_format,
            min_compaction_interval: std::time::Duration::from_secs(60 * 60),
            schedule_compaction_after_edit: false,
            ..Default::default()
        })
        .await;
    let region_id = RegionId::new(1, 1);
    let request = CreateRequestBuilder::new()
        .insert_option("compaction.type", "twcs")
        .insert_option("compaction.twcs.trigger_file_num", "2")
        .build();
    let schema = test_util::rows_schema(&request);
    engine
        .handle_request(region_id, RegionRequest::Create(request))
        .await
        .unwrap();

    async fn last_row(engine: &crate::engine::MitoEngine, region_id: RegionId) -> String {
        let stream = engine
            .scan_to_stream(
                region_id,
                ScanRequest {
                    series_row_selector: Some(TimeSeriesRowSelector::LastRow {
                        after_merge: false,
                    }),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        RecordBatches::try_collect(stream)
            .await
            .unwrap()
            .pretty_print()
            .unwrap()
    }

    // SST1 and SST2 contain the same key and timestamp. Their physical/file
    // sequences are 1 and 2, so ordinary LastRow selects value 2.
    for value in [1, 2] {
        test_util::put_rows(
            &engine,
            region_id,
            Rows {
                schema: schema.clone(),
                rows: test_util::build_rows_for_key("a", 0, 1, value),
            },
        )
        .await;
        test_util::flush_region(&engine, region_id, None).await;
    }
    let before = last_row(&engine, region_id).await;
    assert!(
        before.contains("| a     | 2.0"),
        "before compaction: {before}"
    );

    // Both current SSTs are compacted through the real picker, merger, writer,
    // and manifest update. Both the row version and inherited file bound stay 2.
    engine
        .handle_request(
            region_id,
            RegionRequest::Compact(RegionCompactRequest::default()),
        )
        .await
        .unwrap();

    let region = engine.get_region(region_id).unwrap();
    let version = region.version();
    let files = version
        .ssts
        .levels()
        .iter()
        .flat_map(|level| level.files.values())
        .collect::<Vec<_>>();
    assert_eq!(1, files.len(), "both input SSTs must be replaced");
    let compacted = files[0];
    assert_eq!(1, compacted.meta_ref().level);
    assert!(!compacted.meta_ref().preserve_row_sequence);
    assert_eq!(1, compacted.num_rows());
    assert_eq!(
        Some(std::num::NonZeroU64::new(2).unwrap()),
        compacted.meta_ref().sequence,
        "compaction must inherit the input bound without allocating a sequence"
    );

    // Hide FileMeta.sequence so this is a direct physical read, not a reader
    // override. The output must contain physical sequence 2, not zero or 3.
    let mut physical_meta = compacted.meta_ref().clone();
    physical_meta.sequence = None;
    let mut reader = region
        .access_layer
        .read_sst(FileHandle::new(
            physical_meta,
            Arc::new(crate::sst::file_purger::NoopFilePurger),
        ))
        .build()
        .await
        .unwrap()
        .expect("compaction output reader");
    let batch = reader.next_record_batch().await.unwrap().unwrap();
    let sequences = batch
        .column(batch.num_columns() - 2)
        .as_any()
        .downcast_ref::<datatypes::arrow::array::UInt64Array>()
        .unwrap();
    assert_eq!(&[2], sequences.values());

    let after_compaction = last_row(&engine, region_id).await;
    assert!(
        after_compaction.contains("| a     | 2.0"),
        "after compaction: {after_compaction}"
    );

    // The next write receives sequence 3 and must win. The old zero/barrier
    // encoding promoted the compacted row to 3 and could incorrectly retain 2.
    test_util::put_rows(
        &engine,
        region_id,
        Rows {
            schema,
            rows: test_util::build_rows_for_key("a", 0, 1, 3),
        },
    )
    .await;
    test_util::flush_region(&engine, region_id, None).await;

    let region = engine.get_region(region_id).unwrap();
    let version = region.version();
    let files = version
        .ssts
        .levels()
        .iter()
        .flat_map(|level| level.files.values())
        .collect::<Vec<_>>();
    assert_eq!(2, files.len(), "compacted L1 plus newest L0 SST");
    let newest = files
        .iter()
        .find(|file| file.meta_ref().level == 0)
        .expect("newest L0 SST");
    assert_eq!(1, newest.num_rows());
    assert_eq!(
        Some(std::num::NonZeroU64::new(3).unwrap()),
        newest.meta_ref().sequence
    );
    let compacted = files
        .iter()
        .find(|file| file.meta_ref().level == 1)
        .expect("compacted L1 SST");
    assert_eq!(
        Some(std::num::NonZeroU64::new(2).unwrap()),
        compacted.meta_ref().sequence
    );

    let after_newer_write = last_row(&engine, region_id).await;
    assert!(
        after_newer_write.contains("| a     | 3.0"),
        "after newer sequence-3 write: {after_newer_write}"
    );
}

/// A legacy input must retain its admission boundary without gaining row trust.
/// A later flush can advance beyond manifest.committed_sequence, so compaction
/// must inherit the maximum input bound rather than sample that stale frontier.
#[rstest::rstest]
#[tokio::test]
async fn test_compaction_output_non_preserve_not_laundered_from_legacy_input(
    #[values(false, true)] flat_format: bool,
    #[values(false, true)] flush_after_edit: bool,
) {
    let mut env =
        TestEnv::with_prefix("test_compaction_output_not_laundered_from_legacy_input").await;
    // Suppress automatic edit-triggered compactions. The high TWCS trigger below
    // also prevents flush-triggered compaction from consuming the inputs, so the
    // explicit Compact below is the only compaction in flight (deterministic).
    let config = MitoConfig {
        default_flat_format: flat_format,
        min_compaction_interval: std::time::Duration::from_secs(60 * 60),
        schedule_compaction_after_edit: false,
        ..Default::default()
    };
    let engine = env.create_engine(config.clone()).await;

    let region_id = RegionId::new(1, 1);
    let request = CreateRequestBuilder::new()
        .insert_option("append_mode", "true")
        .insert_option("preserve_row_sequence", "true")
        .insert_option("compaction.type", "twcs")
        .insert_option("compaction.twcs.trigger_file_num", "100")
        .build();
    let column_schemas = test_util::rows_schema(&request);
    let table_dir = request.table_dir.clone();
    let region_options = request.options.clone();

    engine
        .handle_request(region_id, RegionRequest::Create(request))
        .await
        .unwrap();

    // Two real marked SSTs on disk so the strict-window compaction rewrites them.
    for (start, end) in [(0, 3), (3, 6)] {
        let rows = Rows {
            schema: column_schemas.clone(),
            rows: test_util::build_rows(start, end),
        };
        test_util::put_rows(&engine, region_id, rows).await;
        test_util::flush_region(&engine, region_id, None).await;
    }

    let region = engine.get_region(region_id).unwrap();
    let version = region.version();
    let level0 = &version.ssts.levels()[0].files;
    assert_eq!(2, level0.len());
    let first_file = level0
        .values()
        .next()
        .expect("flushed SST")
        .meta_ref()
        .clone();
    assert!(first_file.preserve_row_sequence);

    // Seed the first physical file as a legacy (unmarked) file: replace the
    // version's FileMeta so the marker is false while the file stays on disk.
    let mut unmarked = first_file.clone();
    unmarked.preserve_row_sequence = false;
    engine
        .edit_region(
            region_id,
            RegionEdit {
                series_indexes_to_add: Vec::new(),
                series_indexes_to_remove: Vec::new(),
                files_to_add: vec![unmarked.into()],
                files_to_remove: vec![],
                timestamp_ms: None,
                compaction_time_window: None,
                flushed_entry_id: None,
                flushed_sequence: None,
                committed_sequence: None,
                ..Default::default()
            },
        )
        .await
        .unwrap();

    let region = engine.get_region(region_id).unwrap();
    let version = region.version();
    let level0 = &version.ssts.levels()[0].files;
    assert_eq!(2, level0.len());
    assert!(
        level0
            .values()
            .any(|file| !file.meta_ref().preserve_row_sequence),
        "seeded file should be unmarked"
    );

    let mut expected_sequences = vec![1, 2, 3, 4, 5, 6];
    let expected_bound = if flush_after_edit {
        test_util::put_rows(
            &engine,
            region_id,
            Rows {
                schema: column_schemas,
                rows: test_util::build_rows(6, 9),
            },
        )
        .await;
        test_util::flush_region(&engine, region_id, None).await;
        expected_sequences.extend([8, 9, 10]);
        10
    } else {
        7
    };
    let manifest = region.region_ctx.manifest().await;
    assert_eq!(Some(7), manifest.committed_sequence);
    assert_eq!(
        if flush_after_edit { 10 } else { 6 },
        manifest.flushed_sequence
    );

    // Compact: the rewritten output must NOT be laundered back to marked.
    engine
        .handle_request(
            region_id,
            RegionRequest::Compact(RegionCompactRequest {
                options: compact_request::Options::StrictWindow(StrictWindow {
                    window_seconds: 60,
                }),
                parallelism: None,
                time_range: None,
            }),
        )
        .await
        .unwrap();

    let region = engine.get_region(region_id).unwrap();
    let version = region.version();
    let outputs = version
        .ssts
        .levels()
        .iter()
        .flat_map(|level| level.files.values())
        .collect::<Vec<_>>();
    assert_eq!(
        1,
        outputs.len(),
        "all inputs should rewrite into one output file"
    );
    assert!(
        !outputs[0].meta_ref().preserve_row_sequence,
        "legacy input must not be laundered into a marked output"
    );

    // Inherit the admitted legacy bound and, if present, the newer flush bound.
    let barrier = outputs[0]
        .meta_ref()
        .sequence
        .expect("compaction output barrier")
        .get();
    assert_eq!(expected_bound, barrier);

    // Reinstalling the legacy input assigns its metadata sequence 7, but the
    // existing rows keep sequences 1..=6. Compaction must not rewrite them to
    // the metadata bound, including when newer flushed rows join the merge.
    let mut sequence_meta = outputs[0].meta_ref().clone();
    sequence_meta.sequence = None;
    let sequence_handle = FileHandle::new(
        sequence_meta,
        Arc::new(crate::sst::file_purger::NoopFilePurger),
    );
    let mut reader = region
        .access_layer
        .read_sst(sequence_handle)
        .build()
        .await
        .unwrap()
        .expect("compaction output reader");
    let mut sequences = Vec::new();
    while let Some(batch) = reader.next_record_batch().await.unwrap() {
        let sequence = batch
            .column(batch.num_columns() - 2)
            .as_any()
            .downcast_ref::<datatypes::arrow::array::UInt64Array>()
            .expect("sequence column");
        sequences.extend_from_slice(sequence.values());
    }
    sequences.sort_unstable();
    assert_eq!(expected_sequences, sequences);

    // The inherited bound and untrusted marker must survive manifest recovery.
    let engine = env.reopen_engine(engine, config).await;
    test_util::reopen_region(&engine, region_id, table_dir, false, region_options).await;
    let version = engine.get_region(region_id).unwrap().version();
    let files: Vec<_> = version
        .ssts
        .levels()
        .iter()
        .flat_map(|level| level.files())
        .collect();
    assert_eq!(1, files.len());
    assert_eq!(
        Some(expected_bound),
        files[0].meta_ref().sequence.map(|s| s.get())
    );
    assert!(!files[0].meta_ref().preserve_row_sequence);

    // A cursor before the barrier must fail closed.
    let err = engine
        .scanner(
            region_id,
            ScanRequest {
                memtable_min_sequence: Some(barrier - 1),
                memtable_max_sequence: Some(barrier),
                exact_sequence_range: true,
                ..Default::default()
            },
        )
        .await
        .err()
        .expect("newer barrier must disable exact scanning");
    if flush_after_edit {
        // Without exact capability, the lower-bound fence is checked first.
        assert!(
            matches!(
                err,
                Error::IncrementalQueryStale {
                    given_seq: 9,
                    min_readable_seq: 10,
                    ..
                }
            ),
            "unexpected error: {err:?}"
        );
    } else {
        assert!(
            matches!(err, Error::SequenceRangeUnsupported { .. }),
            "unexpected error: {err:?}"
        );
    }

    // Once C reaches the barrier the untrusted file is skipped, so exact
    // capability is restored without attempting row-level filtering.
    let scanner = engine
        .scanner(
            region_id,
            ScanRequest {
                memtable_min_sequence: Some(barrier),
                memtable_max_sequence: Some(barrier + 1),
                exact_sequence_range: true,
                ..Default::default()
            },
        )
        .await
        .expect("barrier should restore exact capability");
    assert_eq!(0, scanner.num_files());
}

/// Multi-input primary-key-format compaction: two preserved pk-format files
/// rewrite into one output that still carries the marker, and an exact scan
/// over the compacted output returns every row in range.
#[tokio::test]
async fn test_exact_sequence_read_pk_format_compaction_multiple_inputs() {
    let mut env =
        TestEnv::with_prefix("test_exact_sequence_read_pk_format_compaction_multiple_inputs").await;
    let engine = env.create_engine(MitoConfig::default()).await;

    let region_id = RegionId::new(1, 1);
    let request = CreateRequestBuilder::new()
        .insert_option("append_mode", "true")
        .insert_option("preserve_row_sequence", "true")
        .insert_option("sst_format", "primary_key")
        .insert_option("compaction.type", "twcs")
        .insert_option("compaction.twcs.trigger_file_num", "100")
        .build();
    let column_schemas = test_util::rows_schema(&request);

    engine
        .handle_request(region_id, RegionRequest::Create(request))
        .await
        .unwrap();

    // Two preserved pk-format input files: seq 1..3 and seq 4..6.
    for (start, end) in [(0, 3), (3, 6)] {
        let rows = Rows {
            schema: column_schemas.clone(),
            rows: test_util::build_rows(start, end),
        };
        test_util::put_rows(&engine, region_id, rows).await;
        test_util::flush_region(&engine, region_id, None).await;
    }

    engine
        .handle_request(
            region_id,
            RegionRequest::Compact(RegionCompactRequest {
                options: compact_request::Options::StrictWindow(StrictWindow {
                    window_seconds: 60,
                }),
                parallelism: None,
                time_range: None,
            }),
        )
        .await
        .unwrap();

    // The rewritten output still carries the preserved-sequence marker.
    let region = engine.get_region(region_id).unwrap();
    let version = region.version();
    let outputs = version
        .ssts
        .levels()
        .iter()
        .flat_map(|level| level.files.values())
        .collect::<Vec<_>>();
    assert_eq!(
        1,
        outputs.len(),
        "two pk inputs should rewrite into one output file"
    );
    assert!(outputs[0].meta_ref().preserve_row_sequence);

    // Exact scan over the compacted pk-format output returns all rows in range.
    let stream = engine
        .scan_to_stream(
            region_id,
            ScanRequest {
                memtable_min_sequence: Some(1),
                memtable_max_sequence: Some(5),
                exact_sequence_range: true,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let batches = RecordBatches::try_collect(stream).await.unwrap();
    let pretty = batches.pretty_print().unwrap();
    for tag in ["1", "2", "3", "4"] {
        assert!(
            pretty.contains(&format!("| {tag} ")),
            "row {tag} missing from compacted pk output:\n{pretty}"
        );
    }
    assert_eq!(
        4,
        batches.iter().map(|b| b.num_rows()).sum::<usize>(),
        "exact range rows:\n{pretty}"
    );
    assert!(
        !pretty.contains("| 0 ") && !pretty.contains("| 5 "),
        "rows outside (1, 5] leaked:\n{pretty}"
    );
}

/// Exact sequence-range reads through the legacy `PerSeries` path: row-level
/// filtering must hold across the flushed SST and the memtable.
#[tokio::test]
async fn test_exact_sequence_read_series_scan_per_series() {
    let mut env = TestEnv::with_prefix("test_exact_sequence_read_series_scan_per_series").await;
    let engine = env
        .create_engine(MitoConfig {
            default_flat_format: true,
            ..Default::default()
        })
        .await;

    let region_id = RegionId::new(1, 1);
    let request = CreateRequestBuilder::new()
        .insert_option("append_mode", "true")
        .insert_option("preserve_row_sequence", "true")
        .build();
    let column_schemas = test_util::rows_schema(&request);

    engine
        .handle_request(region_id, RegionRequest::Create(request))
        .await
        .unwrap();

    // seq 1..3 flushed into an SST, seq 4..6 stay in the memtable.
    let rows = Rows {
        schema: column_schemas.clone(),
        rows: test_util::build_rows(0, 3),
    };
    test_util::put_rows(&engine, region_id, rows).await;
    test_util::flush_region(&engine, region_id, None).await;
    let rows = Rows {
        schema: column_schemas,
        rows: test_util::build_rows(3, 6),
    };
    test_util::put_rows(&engine, region_id, rows).await;

    let scan_exact_series = async |min: Option<u64>, max: Option<u64>| -> String {
        let stream = engine
            .scan_to_stream(
                region_id,
                ScanRequest {
                    memtable_min_sequence: min,
                    memtable_max_sequence: max,
                    exact_sequence_range: true,
                    distribution: Some(TimeSeriesDistribution::PerSeries),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        let batches = RecordBatches::try_collect(stream).await.unwrap();
        batches.pretty_print().unwrap()
    };

    for (min, max) in [(Some(2), Some(6)), (Some(0), Some(2))] {
        let result = scan_exact_series(min, max).await;
        let mut rows = result
            .lines()
            .filter(|l| l.starts_with("| ") && !l.starts_with("| tag_0 "))
            .collect::<Vec<_>>();
        rows.sort_unstable();
        let expected = if min == Some(2) {
            vec![
                "| 2     | 2.0     | 1970-01-01T00:00:02 |",
                "| 3     | 3.0     | 1970-01-01T00:00:03 |",
                "| 4     | 4.0     | 1970-01-01T00:00:04 |",
                "| 5     | 5.0     | 1970-01-01T00:00:05 |",
            ]
        } else {
            vec![
                "| 0     | 0.0     | 1970-01-01T00:00:00 |",
                "| 1     | 1.0     | 1970-01-01T00:00:01 |",
            ]
        };
        assert_eq!(
            expected, rows,
            "unexpected set for ({min:?}, {max:?}]:\n{result}"
        );
    }
}

async fn build_sparse_exact_metric_engine(
    prefix: &str,
    range_result_cache_size: ReadableSize,
) -> (TestEnv, crate::engine::MitoEngine, RegionId) {
    let mut env = TestEnv::with_prefix(prefix).await;
    let engine = env
        .create_engine(MitoConfig {
            range_result_cache_size,
            ..Default::default()
        })
        .await;

    let region_id = RegionId::new(1, 1);
    let metadata = Arc::new(sst_region_metadata_with_encoding(
        PrimaryKeyEncoding::Sparse,
    ));
    let mut request = CreateRequestBuilder::new()
        .insert_option("append_mode", "true")
        .insert_option("preserve_row_sequence", "true")
        .build();
    request.column_metadatas = metadata.column_metadatas.clone();
    request.primary_key = metadata.primary_key.clone();
    request
        .options
        .insert(PRIMARY_KEY_ENCODING.to_string(), "sparse".to_string());
    request
        .options
        .insert("memtable.type".to_string(), "bulk".to_string());
    request
        .options
        .insert("sst_format".to_string(), "flat".to_string());
    let full_row_schema = test_util::rows_schema(&request);
    let mut encoded_primary_key_schema = full_row_schema[0].clone();
    encoded_primary_key_schema.column_name = PRIMARY_KEY_COLUMN_NAME.to_string();
    encoded_primary_key_schema.datatype = ColumnDataType::Binary.into();
    encoded_primary_key_schema.semantic_type = SemanticType::Tag.into();
    let row_schema = vec![
        encoded_primary_key_schema,
        full_row_schema[5].clone(),
        full_row_schema[4].clone(),
    ];

    engine
        .handle_request(region_id, RegionRequest::Create(request))
        .await
        .unwrap();

    let rows = |values: &[(u32, u64, &str, &str, u64, i64)]| Rows {
        schema: row_schema.clone(),
        rows: values
            .iter()
            .map(|(table_id, tsid, tag_0, tag_1, field, ts)| {
                row(vec![
                    ValueData::BinaryValue(new_sparse_primary_key(
                        &[*tag_0, *tag_1],
                        &metadata,
                        *table_id,
                        *tsid,
                    )),
                    ValueData::TimestampMillisecondValue(*ts),
                    ValueData::U64Value(*field),
                ])
            })
            .collect(),
    };
    let put = |rows| {
        RegionRequest::Put(RegionPutRequest {
            skip_wal: false,
            rows,
            hint: Some(WriteHint {
                primary_key_encoding: api::v1::PrimaryKeyEncoding::Sparse.into(),
            }),
            partition_expr_version: None,
        })
    };

    // Older SST: sequences 1 and 2.
    engine
        .handle_request(
            region_id,
            put(rows(&[
                (10, 0, "a", "x", 10, 1000),
                (20, 0, "c", "z", 30, 1000),
            ])),
        )
        .await
        .unwrap();
    test_util::flush_region(&engine, region_id, None).await;
    // Newer SST: sequences 3 and 4.
    engine
        .handle_request(
            region_id,
            put(rows(&[
                (10, 0, "a", "x", 11, 2000),
                (10, u64::MAX, "b", "y", 20, 1000),
            ])),
        )
        .await
        .unwrap();
    test_util::flush_region(&engine, region_id, None).await;
    // Memtable: sequences 5 and 6.
    engine
        .handle_request(
            region_id,
            put(rows(&[
                (10, 0, "a", "x", 12, 3000),
                (20, u64::MAX, "d", "w", 40, 1000),
            ])),
        )
        .await
        .unwrap();

    (env, engine, region_id)
}

fn canonical_sparse_rows(batches: &RecordBatches) -> Vec<(u32, u64, String, String, u64, i64)> {
    let schema = batches.schema();
    // Verify the complete output schema before looking at batches so empty
    // scans are checked too.
    assert_eq!(6, schema.num_columns());
    assert_eq!(
        vec!["__table_id", "__tsid", "tag_0", "tag_1", "field_0", "ts"],
        (0..schema.num_columns())
            .map(|index| schema.column_name_by_index(index))
            .collect::<Vec<_>>(),
    );

    let mut rows = Vec::new();
    for batch in batches.iter() {
        let table_id = batch
            .column_by_name("__table_id")
            .unwrap()
            .as_primitive::<UInt32Type>();
        let tsid = batch
            .column_by_name("__tsid")
            .unwrap()
            .as_primitive::<UInt64Type>();
        let tag_0 = batch.column_by_name("tag_0").unwrap();
        let tag_1 = batch.column_by_name("tag_1").unwrap();
        let field = batch
            .column_by_name("field_0")
            .unwrap()
            .as_primitive::<UInt64Type>();
        let ts = batch
            .column_by_name("ts")
            .unwrap()
            .as_primitive::<TimestampMillisecondType>();
        for row in 0..batch.num_rows() {
            rows.push((
                table_id.value(row),
                tsid.value(row),
                datatypes::arrow_array::string_array_value_at_index(tag_0, row)
                    .unwrap()
                    .to_string(),
                datatypes::arrow_array::string_array_value_at_index(tag_1, row)
                    .unwrap()
                    .to_string(),
                field.value(row),
                ts.value(row),
            ));
        }
    }
    rows.sort();
    rows
}

async fn scan_sparse_exact_metric(
    engine: &crate::engine::MitoEngine,
    region_id: RegionId,
    min: Option<u64>,
    max: Option<u64>,
    selector: Option<TimeSeriesRowSelector>,
    expected_mode: &str,
) -> (
    datatypes::schema::SchemaRef,
    Vec<(u32, u64, String, String, u64, i64)>,
) {
    let scanner = engine
        .scanner(
            region_id,
            ScanRequest {
                memtable_min_sequence: min,
                memtable_max_sequence: max,
                exact_sequence_range: min.is_some(),
                distribution: Some(TimeSeriesDistribution::PerSeries),
                // A tag predicate is required for range-result-cache eligibility.
                // It selects every fixture row while keeping cache keys comparable.
                filters: vec![col("tag_0").gt_eq(lit(ScalarValue::Utf8(Some("a".to_string()))))],
                series_row_selector: selector,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let Scanner::Series(scanner) = scanner else {
        panic!("sparse metric scan must use SeriesScan");
    };
    assert_eq!(expected_mode, scanner.mode());
    let batches = RecordBatches::try_collect(scanner.build_stream().await.unwrap())
        .await
        .unwrap();
    let schema = batches.schema();
    (schema, canonical_sparse_rows(&batches))
}

/// Exact sparse-metric reads return complete rows at each sequence boundary.
#[tokio::test]
async fn test_sparse_metric_exact_sequence_cases() {
    let (_legacy_env, legacy, legacy_region) = build_sparse_exact_metric_engine(
        "test_sparse_metric_exact_sequence_cases_legacy",
        ReadableSize::mb(0),
    )
    .await;

    let cases = [
        // (min, max], selector, expected canonical rows.
        (
            "boundaries_and_newer_sst_outside",
            Some(0),
            Some(2),
            None,
            vec![("a", "x", 10, 1000), ("c", "z", 30, 1000)],
        ),
        (
            "lower_boundary_excluded_upper_boundary_included",
            Some(2),
            Some(4),
            None,
            vec![("a", "x", 11, 2000), ("b", "y", 20, 1000)],
        ),
        // Candidates are present in the memtable but all are outside (4, 4].
        (
            "candidate_outside_only_empty",
            Some(4),
            Some(4),
            None,
            vec![],
        ),
        // One delta spans the older SST, newer SST, and memtable.
        (
            "mixed_sst_mem_no_dropped_rows",
            Some(1),
            Some(5),
            None,
            vec![
                ("a", "x", 11, 2000),
                ("a", "x", 12, 3000),
                ("b", "y", 20, 1000),
                ("c", "z", 30, 1000),
            ],
        ),
        // Selector is applied after the exact filter: a's newer seq 5 row is
        // excluded, so its seq 3 row survives as the last selected row.
        (
            "last_row_selector_excludes_newer_sequence",
            Some(0),
            Some(4),
            Some(TimeSeriesRowSelector::LastRow { after_merge: false }),
            vec![
                ("a", "x", 11, 2000),
                ("b", "y", 20, 1000),
                ("c", "z", 30, 1000),
            ],
        ),
    ];

    for (name, min, max, selector, expected) in cases {
        let expected = expected
            .into_iter()
            .map(|(tag_0, tag_1, field, ts)| {
                let (table_id, tsid) = match tag_0 {
                    "a" => (10, 0),
                    "b" => (10, u64::MAX),
                    "c" => (20, 0),
                    "d" => (20, u64::MAX),
                    _ => unreachable!("unknown fixture series: {tag_0}"),
                };
                (
                    table_id,
                    tsid,
                    tag_0.to_string(),
                    tag_1.to_string(),
                    field,
                    ts,
                )
            })
            .collect::<Vec<_>>();
        let (_, legacy_rows) =
            scan_sparse_exact_metric(&legacy, legacy_region, min, max, selector, "legacy").await;
        assert_eq!(expected, legacy_rows, "{name}");
    }
}

/// A warmed exact series scan must hit the existing range-result cache; a
/// second upper bound over the same files and an unbounded scan must not reuse
/// its rows.
#[tokio::test]
async fn test_sparse_metric_exact_sequence_cache_isolation() {
    let (_env, engine, region_id) = build_sparse_exact_metric_engine(
        "test_sparse_metric_exact_sequence_cache_isolation",
        ReadableSize::mb(64),
    )
    .await;
    // Make the fixture file-only so both series scan modes can cache their ranges.
    test_util::flush_region(&engine, region_id, None).await;

    let restrictive = ScanRequest {
        memtable_min_sequence: Some(0),
        memtable_max_sequence: Some(4),
        exact_sequence_range: true,
        distribution: Some(TimeSeriesDistribution::PerSeries),
        filters: vec![col("tag_0").gt_eq(lit(ScalarValue::Utf8(Some("a".to_string()))))],
        ..Default::default()
    };
    let scan = |request| async {
        let scanner = engine.scanner(region_id, request).await.unwrap();
        let Scanner::Series(scanner) = scanner else {
            panic!("sparse metric scan must use SeriesScan");
        };
        assert_eq!("legacy", scanner.mode());
        assert_eq!(1, scanner.properties().num_partitions());
        let batches = RecordBatches::try_collect(scanner.build_stream().await.unwrap())
            .await
            .unwrap();
        (
            canonical_sparse_rows(&batches),
            format!("{}", VerboseDisplay(scanner)),
        )
    };

    let (cold, _) = scan(restrictive.clone()).await;
    // Cache insertion is performed by the range stream's async concat task.
    let warm = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let (rows, verbose) = scan(restrictive.clone()).await;
            let data_metrics = verbose
                .split("\"partition\":1, \"metrics\":")
                .nth(1)
                .and_then(|metrics| metrics.split("\"partition\":").next())
                .expect("missing output-partition metrics");
            if data_metrics.contains("\"range_cache_hit\":") {
                return rows;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("series-data range cache did not complete and replay within timeout");
    assert_eq!(cold, warm);

    assert_eq!(
        vec![
            (10, 0, "a".to_string(), "x".to_string(), 10, 1000),
            (10, 0, "a".to_string(), "x".to_string(), 11, 2000),
            (10, u64::MAX, "b".to_string(), "y".to_string(), 20, 1000),
            (20, 0, "c".to_string(), "z".to_string(), 30, 1000),
        ],
        cold,
        "unexpected restrictive exact rows"
    );

    // (0, 5] selects the same three flushed files as (0, 4] but its output
    // includes a's sequence-5 row, so it must not reuse the restrictive rows.
    let (different_upper, _) = scan(ScanRequest {
        memtable_max_sequence: Some(5),
        ..restrictive.clone()
    })
    .await;
    assert_eq!(
        vec![
            (10, 0, "a".to_string(), "x".to_string(), 10, 1000),
            (10, 0, "a".to_string(), "x".to_string(), 11, 2000),
            (10, 0, "a".to_string(), "x".to_string(), 12, 3000),
            (10, u64::MAX, "b".to_string(), "y".to_string(), 20, 1000),
            (20, 0, "c".to_string(), "z".to_string(), 30, 1000),
        ],
        different_upper,
        "different upper bound reused restrictive rows"
    );

    let (unbounded, _) = scan(ScanRequest {
        distribution: Some(TimeSeriesDistribution::PerSeries),
        filters: restrictive.filters.clone(),
        ..Default::default()
    })
    .await;
    assert_eq!(
        vec![
            (10, 0, "a".to_string(), "x".to_string(), 10, 1000),
            (10, 0, "a".to_string(), "x".to_string(), 11, 2000),
            (10, 0, "a".to_string(), "x".to_string(), 12, 3000),
            (10, u64::MAX, "b".to_string(), "y".to_string(), 20, 1000),
            (20, 0, "c".to_string(), "z".to_string(), 30, 1000),
            (20, u64::MAX, "d".to_string(), "w".to_string(), 40, 1000),
        ],
        unbounded,
        "unbounded scan reused exact rows"
    );
}

/// Range-cache fingerprint: identical files and filters with different (C, H]
/// sequence ranges must never share a cache entry, otherwise the second scan
/// would replay the first scan's filtered rows.
#[tokio::test]
async fn test_range_cache_key_separates_sequence_ranges() {
    let mut env = TestEnv::new().await;
    let engine = env
        .create_engine(MitoConfig {
            default_flat_format: true,
            // Explicitly enable the range result cache: the sharing bug only
            // reproduces when the second scan can replay the first scan's
            // cached batches.
            range_result_cache_size: ReadableSize::mb(64),
            ..Default::default()
        })
        .await;

    let region_id = RegionId::new(1, 1);
    let request = CreateRequestBuilder::new()
        .insert_option("append_mode", "true")
        .insert_option("preserve_row_sequence", "true")
        .build();
    let column_schemas = test_util::rows_schema(&request);

    engine
        .handle_request(region_id, RegionRequest::Create(request))
        .await
        .unwrap();

    // Single flushed flat SST with rows seq 1..6.
    test_util::put_rows(
        &engine,
        region_id,
        Rows {
            schema: column_schemas,
            rows: test_util::build_rows(0, 6),
        },
    )
    .await;
    test_util::flush_region(&engine, region_id, None).await;

    let tag_filter = || col("tag_0").gt_eq(lit(ScalarValue::Utf8(Some("0".to_string()))));
    let scan_exact = async |min: Option<u64>, max: Option<u64>| -> Vec<String> {
        let stream = engine
            .scan_to_stream(
                region_id,
                ScanRequest {
                    filters: vec![tag_filter()],
                    memtable_min_sequence: min,
                    memtable_max_sequence: max,
                    exact_sequence_range: true,
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        let batches = RecordBatches::try_collect(stream).await.unwrap();
        let mut rows = batches
            .pretty_print()
            .unwrap()
            .lines()
            .filter(|l| l.starts_with("| ") && !l.starts_with("| tag_0 "))
            .map(|l| l.to_string())
            .collect::<Vec<_>>();
        rows.sort_unstable();
        rows
    };

    // (1, 3] -> rows with sequences 2..3: tags "1" and "2".
    let first = scan_exact(Some(1), Some(3)).await;
    assert_eq!(
        vec![
            "| 1     | 1.0     | 1970-01-01T00:00:01 |",
            "| 2     | 2.0     | 1970-01-01T00:00:02 |",
        ],
        first
    );

    // (3, 4] -> row with sequence 4: tag "3" only. If the cache key ignored
    // the sequence range, this would replay the (1, 3] cached rows instead.
    let second = scan_exact(Some(3), Some(4)).await;
    assert_eq!(
        vec!["| 3     | 3.0     | 1970-01-01T00:00:03 |"],
        second,
        "different (C, H] shared a range-cache entry"
    );
}

#[tokio::test]
async fn test_bulk_once_scan_leaves_range_and_page_caches_untouched() {
    for distribution in [None, Some(TimeSeriesDistribution::PerSeries)] {
        check_bulk_once_scan_leaves_range_and_page_caches_untouched(distribution).await;
    }
}

async fn check_bulk_once_scan_leaves_range_and_page_caches_untouched(
    distribution: Option<TimeSeriesDistribution>,
) {
    let mut env = TestEnv::new().await;
    let engine = env
        .create_engine(MitoConfig {
            default_flat_format: true,
            range_result_cache_size: ReadableSize::mb(64),
            page_cache_size: ReadableSize::mb(64),
            ..Default::default()
        })
        .await;
    let region_id = RegionId::new(1, 1);
    let request = CreateRequestBuilder::new().build();
    let schema = test_util::rows_schema(&request);
    engine
        .handle_request(region_id, RegionRequest::Create(request))
        .await
        .unwrap();
    let rows = test_util::build_rows(0, 6);
    test_util::put_rows(&engine, region_id, Rows { schema, rows }).await;
    test_util::flush_region(&engine, region_id, None).await;
    let cache = CacheStrategy::EnableAll(engine.cache_manager());
    let version = engine.get_region(region_id).unwrap().version();
    let file_id = version.ssts.levels()[0]
        .files
        .values()
        .next()
        .unwrap()
        .file_id();
    // The first page holds the first column chunk, which every scan here reads.
    let first_page = 4..5;

    // Returns the rows, how many scans and results the range cache has seen so far,
    // and whether the page cache holds the first page of the file.
    let scan = async |read_policy| {
        let request = ScanRequest {
            filters: vec![col("tag_0").gt_eq(lit("2"))],
            read_policy,
            distribution,
            ..Default::default()
        };
        let scanner = engine.scanner(region_id, request).await.unwrap();
        assert!(!matches!(scanner, Scanner::Unordered(_)));
        let stream = scanner.scan().await.unwrap();
        let batches = RecordBatches::try_collect(stream).await.unwrap();
        let pages = cache.sst_page_cache().unwrap();
        (
            batches.pretty_print().unwrap(),
            cache.range_result_cache().unwrap().generation(),
            pages
                .known_parquet_file_size(file_id, std::slice::from_ref(&first_page))
                .await
                .is_some(),
        )
    };

    let (bulk_rows, generation, cached) = scan(ScanReadPolicy::BulkOnce).await;
    assert_eq!(0, generation);
    assert!(!cached);
    let (rows, generation, cached) = scan(ScanReadPolicy::Default).await;
    assert!(generation > 0);
    assert!(cached);
    assert_eq!(rows, bulk_rows);
}

#[rstest::rstest]
#[tokio::test]
async fn test_single_source_ranges_preserve_batches(
    #[values("last_row", "last_non_null")] merge_mode: &str,
) {
    for (file_count, row_group_size) in [(1, 64), (1, 16), (2, 16)] {
        let mut env = TestEnv::new().await;
        let engine = env
            .create_engine(MitoConfig {
                default_flat_format: true,
                ..Default::default()
            })
            .await;
        let region_id = RegionId::new(1, 1);
        let request = CreateRequestBuilder::new()
            .insert_option("memtable.type", "bulk")
            .insert_option("merge_mode", merge_mode)
            .insert_option("max_row_group_row_count", &row_group_size.to_string())
            .build();
        let schema = test_util::rows_schema(&request);
        engine
            .handle_request(region_id, RegionRequest::Create(request))
            .await
            .unwrap();
        let rows_per_file = 64 / file_count;
        for file in 0..file_count {
            test_util::put_rows(
                &engine,
                region_id,
                Rows {
                    schema: schema.clone(),
                    rows: test_util::build_rows(file * rows_per_file, (file + 1) * rows_per_file),
                },
            )
            .await;
            test_util::flush_region(&engine, region_id, None).await;
        }
        let Scanner::Seq(scanner) = engine
            .scanner(region_id, ScanRequest::default())
            .await
            .unwrap()
        else {
            panic!("expected a sequential scan");
        };
        assert_eq!(file_count, scanner.input().files.len());
        assert_eq!(
            64 / row_group_size,
            scanner.properties().partitions[0].len()
        );
        let stream = scanner
            .scan_partition(&Default::default(), &ExecutionPlanMetricsSet::default(), 0)
            .unwrap();
        let batches = stream.try_collect::<Vec<_>>().await.unwrap();
        assert_eq!(
            vec![row_group_size; 64 / row_group_size],
            batches
                .iter()
                .map(|batch| batch.num_rows())
                .collect::<Vec<_>>()
        );
        let mut values = scan_field_values(&batches);
        values.sort_by(f64::total_cmp);
        assert_eq!((0..64).map(|i| i as f64).collect::<Vec<_>>(), values);
    }
}

#[tokio::test]
async fn test_short_series_level_zero_merge_preserves_batches_and_latest_values() {
    let mut env = TestEnv::new().await;
    let engine = env
        .create_engine(MitoConfig {
            default_flat_format: true,
            ..Default::default()
        })
        .await;
    let region_id = RegionId::new(1, 1);
    let request = CreateRequestBuilder::new()
        .insert_option("memtable.type", "bulk")
        .insert_option("max_row_group_row_count", "65536")
        .build();
    let schema = test_util::rows_schema(&request);
    engine
        .handle_request(region_id, RegionRequest::Create(request))
        .await
        .unwrap();
    for (start, end, offset) in [(0, 12_000, 0), (6_000, 18_000, 100_000)] {
        let rows = (start..end)
            .map(|i| {
                row(vec![
                    ValueData::StringValue(format!("{i:05}")),
                    ValueData::F64Value((i + offset) as f64),
                    ValueData::TimestampMillisecondValue(0),
                ])
            })
            .collect();
        test_util::put_rows(
            &engine,
            region_id,
            Rows {
                schema: schema.clone(),
                rows,
            },
        )
        .await;
        test_util::flush_region(&engine, region_id, None).await;
    }
    let Scanner::Seq(scanner) = engine
        .scanner(region_id, ScanRequest::default())
        .await
        .unwrap()
    else {
        panic!("expected a sequential scan");
    };
    assert_eq!(2, scanner.input().files.len());
    for file in &scanner.input().files {
        assert_eq!(0, file.meta_ref().level);
        assert_eq!(12_000, file.meta_ref().num_series);
    }
    let batches = scanner
        .scan_partition(&Default::default(), &ExecutionPlanMetricsSet::default(), 0)
        .unwrap()
        .try_collect::<Vec<_>>()
        .await
        .unwrap();
    assert!(
        batches.len() < 64,
        "short series became {} batches",
        batches.len()
    );
    assert_eq!(
        (0..18_000)
            .map(|i| if i < 6_000 {
                i as f64
            } else {
                (i + 100_000) as f64
            })
            .collect::<Vec<_>>(),
        scan_field_values(&batches),
    );
}

#[tokio::test]
async fn test_reset_state_discards_dynamic_field_pruning() {
    for (append_mode, expected_scanner_name) in [(false, "SeqScan"), (true, "UnorderedScan")] {
        let mut env = TestEnv::with_prefix(if append_mode {
            "test_reset_state_discards_dynamic_field_pruning_unordered"
        } else {
            "test_reset_state_discards_dynamic_field_pruning_seq"
        })
        .await;
        let engine = env.create_engine(MitoConfig::default()).await;
        let region_id = RegionId::new(1, u32::from(append_mode) + 1);
        let request = CreateRequestBuilder::new()
            .insert_option("append_mode", &append_mode.to_string())
            // Keep a third row group unconsumed after the first execution so its
            // file-range builder remains cached by the old pruner.
            .insert_option("max_row_group_row_count", "2")
            .build();
        let column_schemas = test_util::rows_schema(&request);

        engine
            .handle_request(region_id, RegionRequest::Create(request))
            .await
            .unwrap();
        test_util::put_rows(
            &engine,
            region_id,
            Rows {
                schema: column_schemas,
                rows: test_util::build_rows(0, 6),
            },
        )
        .await;
        test_util::flush_region(&engine, region_id, None).await;

        let scanner = engine
            .scanner(
                region_id,
                ScanRequest {
                    // The static physical-field predicate must survive reset.
                    filters: vec![col("field_0").gt_eq(lit(1.0_f64))],
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        let mut scanner: Box<dyn RegionScanner> = match scanner {
            Scanner::Seq(scanner) => {
                assert_eq!(expected_scanner_name, "SeqScan");
                assert_eq!(3, scanner.input().files[0].meta_ref().num_row_groups);
                Box::new(scanner)
            }
            Scanner::Unordered(scanner) => {
                assert_eq!(expected_scanner_name, "UnorderedScan");
                assert_eq!(3, scanner.input().files[0].meta_ref().num_row_groups);
                Box::new(scanner)
            }
            Scanner::Series(_) => panic!("scanner should not be a series scan"),
        };
        assert_eq!(expected_scanner_name, scanner.name());

        let field = Arc::new(Column::new("field_0", 1));
        let dynamic_filter = Arc::new(DynamicFilterPhysicalExpr::new(
            vec![field.clone()],
            physical_lit(true),
        ));
        assert_eq!(
            vec![true],
            scanner.add_dyn_filter_to_predicate(vec![dynamic_filter.clone()])
        );
        dynamic_filter
            .update(Arc::new(BinaryExpr::new(
                field,
                Operator::Gt,
                physical_lit(2.0_f64),
            )))
            .unwrap();

        // Dynamic pruning skips the first row group, and the dynamic prefilter prunes the
        // row the producer rejects in the second. Only the row above the producer's
        // threshold is left; the live filter above the scan still owns the final result.
        // Drop before consuming the third row group.
        let mut stream = scanner
            .scan_partition(&Default::default(), &ExecutionPlanMetricsSet::default(), 0)
            .unwrap();
        let first_batch = stream.try_next().await.unwrap().unwrap();
        assert_eq!(
            vec![3.0],
            scan_field_values(std::slice::from_ref(&first_batch))
        );
        drop(stream);

        scanner.reset_state();
        // This producer belongs to the old execution. Its later update must not
        // affect the reset scanner or restore the old cached pruning decision.
        dynamic_filter.update(physical_lit(false)).unwrap();

        let mut values = Vec::new();
        for partition in 0..scanner.properties().num_partitions() {
            let stream = scanner
                .scan_partition(
                    &Default::default(),
                    &ExecutionPlanMetricsSet::default(),
                    partition,
                )
                .unwrap();
            values.extend(scan_field_values(
                &stream.try_collect::<Vec<_>>().await.unwrap(),
            ));
        }
        values.sort_by(f64::total_cmp);
        assert_eq!(vec![1.0, 2.0, 3.0, 4.0, 5.0], values);
    }
}

fn scan_field_values(batches: &[common_recordbatch::RecordBatch]) -> Vec<f64> {
    batches
        .iter()
        .flat_map(|batch| {
            let fields = batch
                .column_by_name("field_0")
                .unwrap()
                .as_primitive::<Float64Type>();
            (0..batch.num_rows()).map(move |row| fields.value(row))
        })
        .collect()
}

/// Raw Mito output contains candidates after projection, filtering, and MVCC read processing.
#[tokio::test]
async fn test_mito_handle_query_raw_series_candidate_projection_and_mvcc() {
    use std::collections::HashSet;

    use api::v1::{Row, Value};
    use common_recordbatch::filter;
    use datatypes::arrow::array::Array;
    use datatypes::series::SeriesOrdering;
    use datatypes::series::samples::SampleRef;
    use datatypes::value::Value as DatumValue;
    use mito_codec::row_converter::build_primary_key_codec;
    use store_api::region_engine::{BoundTag, QueryScanContext, RawLabelSource};
    use store_api::region_request::RegionDeleteRequest;
    use table::predicate::Predicate;

    let mut env =
        TestEnv::with_prefix("test_mito_handle_query_raw_series_candidate_projection_and_mvcc")
            .await;
    let engine = env.create_engine(MitoConfig::default()).await;
    let region_id = RegionId::new(1, 1);
    let request = CreateRequestBuilder::new().field_num(3).build();
    let schema = test_util::rows_schema(&request);
    engine
        .handle_request(region_id, RegionRequest::Create(request))
        .await
        .unwrap();
    let row = |tag: &str, f0: Option<f64>, f1: Option<f64>, gate: f64, ts: i64| Row {
        values: vec![
            Value {
                value_data: Some(ValueData::StringValue(tag.to_string())),
            },
            Value {
                value_data: f0.map(ValueData::F64Value),
            },
            Value {
                value_data: f1.map(ValueData::F64Value),
            },
            Value {
                value_data: Some(ValueData::F64Value(gate)),
            },
            Value {
                value_data: Some(ValueData::TimestampMillisecondValue(ts)),
            },
        ],
    };
    let put = |rows| {
        RegionRequest::Put(RegionPutRequest {
            rows: Rows {
                schema: schema.clone(),
                rows,
            },
            hint: None,
            skip_wal: false,
            partition_expr_version: None,
        })
    };
    engine
        .handle_request(
            region_id,
            put(vec![
                row("A", Some(1.0), Some(10.0), 1.0, 1000),
                row("A", Some(2.0), None, 1.0, 2000),
                row("B", Some(5.0), Some(-0.0), 1.0, 1000),
                row("B", Some(6.0), Some(60.0), 0.0, 2000),
                row("B", None, Some(70.0), 1.0, 3000),
            ]),
        )
        .await
        .unwrap();
    test_util::flush_region(&engine, region_id, None).await;
    // Newer write supersedes A@1000; A@2000 is deleted. B@2000 fails the static field_2 predicate.
    engine
        .handle_request(
            region_id,
            put(vec![row("A", Some(3.0), Some(30.0), 1.0, 1000)]),
        )
        .await
        .unwrap();
    engine
        .handle_request(
            region_id,
            RegionRequest::Delete(RegionDeleteRequest {
                rows: Rows {
                    schema: test_util::delete_rows_schema(
                        &CreateRequestBuilder::new().field_num(3).build(),
                    ),
                    rows: vec![Row {
                        values: vec![
                            Value {
                                value_data: Some(ValueData::StringValue("A".to_string())),
                            },
                            Value {
                                value_data: Some(ValueData::TimestampMillisecondValue(2000)),
                            },
                        ],
                    }],
                },
                hint: None,
                partition_expr_version: None,
            }),
        )
        .await
        .unwrap();

    let request = ScanRequest {
        projection: Some(vec![2, 1, 4]),
        filters: vec![col("field_2").gt(lit(0.0_f64))],
        distribution: Some(TimeSeriesDistribution::PerSeries),
        preserve_pk_dictionary_encoding: true,
        ..Default::default()
    };
    let mut scanner = engine
        .handle_query(region_id, request.clone())
        .await
        .unwrap();
    let metadata = scanner.metadata();
    let tags = metadata
        .column_metadatas
        .iter()
        .filter(|c| c.semantic_type == SemanticType::Tag)
        .map(|c| BoundTag {
            column_id: c.column_id,
            name: Arc::from(c.column_schema.name.as_str()),
        })
        .collect::<Vec<_>>();
    let source = RawLabelSource::PrimaryKey {
        metric_name: Arc::from("fixture_metric"),
        physical_metadata: metadata.clone(),
        logical_tags: tags.into(),
    };
    let ranges = scanner.properties().partitions.clone();
    scanner
        .prepare(PrepareRequest {
            ranges: Some(ranges.clone()),
            target_partitions: Some(ranges.len()),
            ..Default::default()
        })
        .unwrap();
    let metrics = ExecutionPlanMetricsSet::default();
    let mut raw = Vec::new();
    for partition in 0..ranges.len() {
        let mut previous_times = HashMap::<Vec<u8>, i64>::new();
        let mut stream = scanner
            .scan_series_partition(&QueryScanContext::default(), &metrics, partition, &source)
            .unwrap()
            .expect("supported millisecond PerSeries scan");
        assert_eq!(SeriesOrdering::KeyThenTime, stream.ordering());
        assert!(stream.schema().eval_grid.is_none());
        assert_eq!(
            vec!["field_1", "field_0"],
            stream
                .schema()
                .fields
                .iter()
                .map(|f| f.name.as_ref())
                .collect::<Vec<_>>()
        );
        let mut closed_keys = HashSet::<Vec<u8>>::new();
        while let Some(chunk) = stream.try_next().await.unwrap() {
            assert!(chunk.metric.is_none());
            assert!(
                !closed_keys.contains(chunk.identity.primary_key().unwrap().as_slice()),
                "no chunk may follow a key's is_last chunk"
            );
            let times = chunk.time.as_buffer();
            assert_eq!(2, chunk.fields.len());
            assert_eq!(times.len(), chunk.fields.get(0).unwrap().len());
            assert_eq!(times.len(), chunk.fields.get(1).unwrap().len());
            for (index, time) in times.iter().enumerate() {
                let SampleRef::Float(f1) = chunk.fields.get(0).unwrap().sample(index) else {
                    panic!("f1 float")
                };
                let f0 = match chunk.fields.get(1).unwrap().sample(index) {
                    SampleRef::Float(v) => Some(v),
                    SampleRef::Missing => None,
                    _ => panic!("f0 type"),
                };
                let key = chunk.identity.primary_key().unwrap().to_vec();
                if let Some(previous) = previous_times.insert(key.clone(), *time) {
                    assert!(
                        previous < *time,
                        "raw time must increase strictly across chunks"
                    );
                }
                if chunk.is_last {
                    closed_keys.insert(chunk.identity.primary_key().unwrap().to_vec());
                }
                raw.push((
                    chunk.identity.primary_key().unwrap().clone(),
                    *time,
                    f1,
                    f0,
                    chunk.is_last && index + 1 == times.len(),
                ));
            }
        }
    }
    raw.sort_by(|a, b| a.2.total_cmp(&b.2));
    assert_eq!(3, raw.len());
    assert!(
        raw.iter()
            .any(|(_, _, value, _, _)| value.to_bits() == (-0.0_f64).to_bits())
    );
    let codec = build_primary_key_codec(&metadata);
    let mut expected_keys = Vec::new();
    for tag in ["A", "B"] {
        let mut key = Vec::new();
        codec
            .encode_values(
                &[(metadata.primary_key[0], DatumValue::String(tag.into()))],
                &mut key,
            )
            .unwrap();
        expected_keys.push(key);
    }
    expected_keys.sort();
    let mut actual_keys = raw
        .iter()
        .map(|(key, _, _, _, _)| key.to_vec())
        .collect::<Vec<_>>();
    actual_keys.sort();
    actual_keys.dedup();
    assert_eq!(expected_keys, actual_keys);
    for key in &actual_keys {
        assert_eq!(
            1,
            raw.iter()
                .filter(|(k, _, _, _, last)| k.as_ref() == key && *last)
                .count()
        );
    }
    // Compare keyed visible tuples through a separately opened legacy scanner.
    // A partition cannot be consumed through both paths.
    let mut legacy_request = request.clone();
    legacy_request.projection = Some(vec![0, 3, 2, 1, 4]);
    legacy_request.preserve_pk_dictionary_encoding = false;
    let legacy = engine
        .handle_query(region_id, legacy_request)
        .await
        .unwrap();
    let mut batches = Vec::new();
    for partition in 0..legacy.properties().num_partitions() {
        batches.extend(
            legacy
                .scan_partition(&QueryScanContext::default(), &metrics, partition)
                .unwrap()
                .try_collect::<Vec<_>>()
                .await
                .unwrap(),
        );
    }
    let candidate_count: usize = batches.iter().map(|batch| batch.num_rows()).sum();
    assert_eq!(4, candidate_count);
    let predicate = Predicate::to_physical_expr(
        &col("field_2").gt(lit(0.0_f64)),
        legacy.schema().arrow_schema(),
    )
    .unwrap();
    let batches = batches
        .into_iter()
        .map(|batch| {
            let batch = batch.into_df_record_batch();
            let filtered = filter::batch_filter(&batch, &predicate).unwrap();
            filtered.project(&[0, 2, 3, 4]).unwrap()
        })
        .collect::<Vec<_>>();
    let visible = batches
        .iter()
        .flat_map(|batch| {
            (0..batch.num_rows()).map(move |r| {
                let f1 = batch
                    .column(1)
                    .as_any()
                    .downcast_ref::<Float64Array>()
                    .unwrap();
                let f0 = batch
                    .column(2)
                    .as_any()
                    .downcast_ref::<Float64Array>()
                    .unwrap();
                (
                    batch
                        .column(0)
                        .as_any()
                        .downcast_ref::<StringArray>()
                        .unwrap()
                        .value(r)
                        .to_string(),
                    batch
                        .column(3)
                        .as_any()
                        .downcast_ref::<TimestampMillisecondArray>()
                        .unwrap()
                        .value(r),
                    f1.value(r),
                    if f0.is_null(r) {
                        None
                    } else {
                        Some(f0.value(r))
                    },
                )
            })
        })
        .collect::<Vec<_>>();
    assert_eq!(
        vec![
            (1000, -0.0, Some(5.0)),
            (1000, 30.0, Some(3.0)),
            (3000, 70.0, None)
        ],
        raw.iter()
            .map(|(_, t, a, b, _)| (*t, *a, *b))
            .collect::<Vec<_>>()
    );
    let mut visible = visible;
    visible.sort_by(|a, b| a.0.cmp(&b.0).then(a.1.cmp(&b.1)));
    let mut raw_visible = raw
        .iter()
        .map(|(key, time, f1, f0, _)| {
            let tag = if key.as_ref() == expected_keys[0].as_slice() {
                "A"
            } else {
                "B"
            };
            (tag.to_string(), *time, *f1, *f0)
        })
        .collect::<Vec<_>>();
    raw_visible.sort_by(|a, b| a.0.cmp(&b.0).then(a.1.cmp(&b.1)));
    assert_eq!(raw_visible, visible);

    // Exercise the production table physical consumer over a fresh real Mito scanner.
    use common_query::series_frame::{series_frame_ordering, unpack_raw_series};
    use datafusion::execution::TaskContext;
    use datafusion::physical_plan::ExecutionPlan;
    let native_scanner = engine
        .handle_query(region_id, request.clone())
        .await
        .unwrap();
    let native_metadata = native_scanner.metadata();
    let native_tags = native_metadata
        .column_metadatas
        .iter()
        .filter(|c| c.semantic_type == SemanticType::Tag)
        .map(|c| BoundTag {
            column_id: c.column_id,
            name: Arc::from(c.column_schema.name.as_str()),
        })
        .collect::<Vec<_>>();
    let native_source = RawLabelSource::PrimaryKey {
        metric_name: Arc::from("fixture_metric"),
        physical_metadata: native_metadata,
        logical_tags: native_tags.into(),
    };
    let native_plan = Arc::new(RegionScanExec::new(native_scanner, request.clone(), None).unwrap());
    let native_plan = native_plan
        .try_to_series_scan(native_source)
        .unwrap()
        .expect("Mito raw-series capability");
    let native_schema = native_plan.series_schema().clone();
    let native_frames = native_plan
        .execute(0, Arc::new(TaskContext::default()))
        .unwrap();
    // Unpack under the frame's own declaration. A legacy producer declares `KeyThenTime`, and
    // only that declaration makes the decoder check that keys increase.
    let frame_ordering = series_frame_ordering(native_frames.schema().as_ref()).unwrap();
    assert_eq!(
        SeriesOrdering::KeyThenTime,
        frame_ordering,
        "the legacy producer must declare key-then-time frames"
    );
    let unpacked = unpack_raw_series(native_frames, Some(native_schema)).unwrap();
    let native_schema = unpacked.schema().clone();
    let mut native = unpacked.try_collect::<Vec<_>>().await.unwrap();
    assert_eq!(
        vec!["field_1", "field_0"],
        native_schema
            .fields
            .iter()
            .map(|field| field.name.as_ref())
            .collect::<Vec<_>>()
    );
    let mut native_visible = native
        .drain(..)
        .flat_map(|chunk| {
            let key = chunk.identity.primary_key().unwrap().to_vec();
            // The frame binding is the raw primary key, so decode it back to the fixture tag to
            // keep the raw rows comparable with the legacy path.
            let tag = if key == expected_keys[0] {
                "A"
            } else if key == expected_keys[1] {
                "B"
            } else {
                panic!("unexpected raw primary key {key:?}")
            };
            let times = chunk.time.as_buffer();
            let is_last = chunk.is_last;
            let mut rows = Vec::with_capacity(times.len());
            for (i, time) in times.iter().enumerate() {
                let SampleRef::Float(f1) = chunk.fields.get(0).unwrap().sample(i) else {
                    panic!("expected f1 float")
                };
                let f0 = match chunk.fields.get(1).unwrap().sample(i) {
                    SampleRef::Float(value) => Some(value),
                    SampleRef::Missing => None,
                    _ => panic!("expected f0 float or null"),
                };
                rows.push((
                    key.clone(),
                    tag.to_string(),
                    *time,
                    f1,
                    f0,
                    is_last && i + 1 == times.len(),
                ));
            }
            rows
        })
        .collect::<Vec<_>>();
    let mut expected_native = raw
        .iter()
        .map(|(key, time, f1, f0, _)| (key.to_vec(), *time, *f1, *f0))
        .collect::<Vec<_>>();
    type NativeRow = (Vec<u8>, String, i64, f64, Option<f64>, bool);
    let sort_native = |rows: &mut Vec<NativeRow>| {
        rows.sort_by(|a, b| a.0.cmp(&b.0).then(a.2.cmp(&b.2)));
    };
    sort_native(&mut native_visible);
    expected_native.sort_by(|a, b| a.0.cmp(&b.0).then(a.1.cmp(&b.1)));
    assert_eq!(
        expected_native,
        native_visible
            .iter()
            .map(|(key, _, time, f1, f0, _)| (key.clone(), *time, *f1, *f0))
            .collect::<Vec<_>>()
    );
    for key in &expected_keys {
        assert_eq!(
            1,
            native_visible
                .iter()
                .filter(|(row_key, _, _, _, _, is_last)| row_key == key && *is_last)
                .count()
        );
    }
    let mut decoded_visible = native_visible
        .iter()
        .map(|(_, tag, time, f1, f0, _)| (tag.clone(), *time, *f1, *f0))
        .collect::<Vec<_>>();
    decoded_visible.sort_by(|a, b| a.0.cmp(&b.0).then(a.1.cmp(&b.1)));
    assert_eq!(visible, decoded_visible);

    // Apply the typed predicate and final projection through the ordinary legacy filter path.
    assert_eq!(3, visible.len());
    assert_eq!(
        vec![
            ("A".to_string(), 1000, 30.0, Some(3.0)),
            ("B".to_string(), 1000, -0.0, Some(5.0)),
            ("B".to_string(), 3000, 70.0, None)
        ],
        visible
    );
}

/// A `TwoPhase` scan declares [`SeriesOrdering::KeyThenTime`] on the scanner, every partition
/// stream, and every frame it packs. This is stronger than `Contiguous`: keys must be increasing,
/// in addition to each series' chunks remaining together; the frame adapter validates that claim.
///
/// An ordering the frame cannot carry is rejected by the frame constructor before any poll; that
/// refusal is covered by `common_query::series_frame::tests::interleaved_ordering_is_rejected_before_any_poll`.
#[tokio::test]
async fn test_native_raw_stream_declares_key_then_time_frames() {
    use common_query::series_frame::{pack_raw_series, series_frame_ordering, unpack_raw_series};
    use datatypes::series::SeriesOrdering;
    use datatypes::series::samples::SeriesSchema;
    use store_api::region_engine::{BoundTag, QueryScanContext, RawLabelSource};
    use store_api::region_request::RegionPutRequest;

    let mut env = TestEnv::with_prefix("test_native_raw_key_then_time_frames").await;
    let engine = env
        .create_engine(MitoConfig {
            ..Default::default()
        })
        .await;
    let region_id = RegionId::new(1, 1);
    let metadata = Arc::new(sst_region_metadata_with_encoding(
        PrimaryKeyEncoding::Sparse,
    ));
    let mut create = CreateRequestBuilder::new().build();
    create.column_metadatas = metadata.column_metadatas.clone();
    create.primary_key = metadata.primary_key.clone();
    create
        .options
        .insert(PRIMARY_KEY_ENCODING.to_string(), "sparse".to_string());
    create
        .options
        .insert("memtable.type".to_string(), "bulk".to_string());
    create
        .options
        .insert("sst_format".to_string(), "flat".to_string());
    let full_schema = test_util::rows_schema(&create);
    let mut key_schema = full_schema[0].clone();
    key_schema.column_name = PRIMARY_KEY_COLUMN_NAME.to_string();
    key_schema.datatype = ColumnDataType::Binary.into();
    key_schema.semantic_type = SemanticType::Tag.into();
    let row_schema = vec![key_schema, full_schema[5].clone(), full_schema[4].clone()];
    engine
        .handle_request(region_id, RegionRequest::Create(create))
        .await
        .unwrap();
    let sparse_rows = Rows {
        schema: row_schema,
        rows: vec![
            row(vec![
                ValueData::BinaryValue(new_sparse_primary_key(&["a", "x"], &metadata, 10, 0)),
                ValueData::TimestampMillisecondValue(10),
                ValueData::U64Value(1),
            ]),
            row(vec![
                ValueData::BinaryValue(new_sparse_primary_key(&["b", "y"], &metadata, 20, 0)),
                ValueData::TimestampMillisecondValue(20),
                ValueData::U64Value(2),
            ]),
        ],
    };
    engine
        .handle_request(
            region_id,
            RegionRequest::Put(RegionPutRequest {
                rows: sparse_rows,
                hint: Some(WriteHint {
                    primary_key_encoding: api::v1::PrimaryKeyEncoding::Sparse.into(),
                }),
                skip_wal: false,
                partition_expr_version: None,
            }),
        )
        .await
        .unwrap();
    test_util::flush_region(&engine, region_id, None).await;
    let request = ScanRequest {
        distribution: Some(TimeSeriesDistribution::PerSeries),
        preserve_pk_dictionary_encoding: true,
        ..Default::default()
    };
    let selected = engine.scanner(region_id, request.clone()).await.unwrap();
    let Scanner::Series(series) = selected else {
        panic!("sparse PerSeries request must use SeriesScan");
    };
    assert_eq!("legacy", series.mode());
    let mut scanner = engine.handle_query(region_id, request).await.unwrap();
    assert_eq!(
        SeriesOrdering::KeyThenTime,
        scanner.raw_series_ordering().unwrap()
    );
    let metadata = scanner.metadata();
    let source = RawLabelSource::PrimaryKey {
        metric_name: Arc::from("fixture_metric"),
        physical_metadata: metadata.clone(),
        logical_tags: metadata
            .column_metadatas
            .iter()
            .filter(|column| {
                column.semantic_type == SemanticType::Tag
                    && !store_api::storage::consts::is_internal_column(&column.column_schema.name)
                    && !store_api::metric_engine_consts::is_metric_engine_internal_column(
                        &column.column_schema.name,
                    )
            })
            .map(|column| BoundTag {
                column_id: column.column_id,
                name: Arc::from(column.column_schema.name.as_str()),
            })
            .collect::<Vec<_>>()
            .into(),
    };
    let ranges = scanner.properties().partitions.clone();
    scanner
        .prepare(PrepareRequest {
            ranges: Some(ranges.clone()),
            target_partitions: Some(ranges.len()),
            ..Default::default()
        })
        .unwrap();
    let metrics = ExecutionPlanMetricsSet::default();
    let mut schema: Option<Arc<SeriesSchema>> = None;
    let mut chunks = Vec::new();
    for partition in 0..ranges.len() {
        let stream = scanner
            .scan_series_partition(&QueryScanContext::default(), &metrics, partition, &source)
            .unwrap()
            .unwrap();
        // The storage-side contract: every partition stream reports the scanner's declaration.
        assert_eq!(scanner.raw_series_ordering().unwrap(), stream.ordering());
        assert_eq!(SeriesOrdering::KeyThenTime, stream.ordering());
        schema.get_or_insert_with(|| Arc::clone(stream.schema()));
        chunks.extend(stream.try_collect::<Vec<_>>().await.unwrap());
    }
    assert_eq!(
        2,
        chunks.iter().map(|chunk| chunk.time.len()).sum::<usize>()
    );

    // The frames the adapter receives carry the key-then-time declaration, which the adapter
    // validates through `pack`/`unpack_raw_series`.
    let schema = schema.expect("the scan must emit at least one partition stream");
    let packed = pack_raw_series(Box::pin(ChainedRawSeriesStream::new(
        Arc::clone(&schema),
        source,
        SeriesOrdering::KeyThenTime,
        chunks,
    )))
    .unwrap();
    let ordering = series_frame_ordering(packed.schema().as_ref()).unwrap();
    assert_eq!(SeriesOrdering::KeyThenTime, ordering);
    let validated = unpack_raw_series(packed, Some(schema))
        .unwrap()
        .try_collect::<Vec<_>>()
        .await
        .unwrap();
    assert_eq!(
        2,
        validated
            .iter()
            .map(|chunk| chunk.time.len())
            .sum::<usize>()
    );
}

#[tokio::test]
async fn test_raw_partition_out_of_range_keeps_scanner_usable() {
    use datatypes::series::samples::SampleRef;
    use store_api::region_engine::QueryScanContext;

    let mut env = TestEnv::with_prefix("test_raw_partition_out_of_range").await;
    let engine = env
        .create_engine(MitoConfig {
            ..Default::default()
        })
        .await;
    let region_id = RegionId::new(1, 1);
    let (metadata, row_schema) = create_sparse_region(&engine, region_id).await;
    let expected = [
        (new_sparse_primary_key(&["a", "x"], &metadata, 10, 0), 10, 1),
        (new_sparse_primary_key(&["b", "x"], &metadata, 10, 0), 20, 2),
    ];
    put_sparse_rows(
        &engine,
        region_id,
        &row_schema,
        expected
            .iter()
            .map(|(key, time, value)| (key.clone(), *time, *value))
            .collect(),
    )
    .await;
    test_util::flush_region(&engine, region_id, None).await;

    let request = ScanRequest {
        distribution: Some(TimeSeriesDistribution::PerSeries),
        preserve_pk_dictionary_encoding: true,
        ..Default::default()
    };
    let Scanner::Series(selected) = engine.scanner(region_id, request.clone()).await.unwrap()
    else {
        panic!("sparse PerSeries request must use SeriesScan");
    };
    assert_eq!("legacy", selected.mode());
    let mut scanner = engine.handle_query(region_id, request).await.unwrap();
    let source = primary_key_label_source(&scanner.metadata());
    let ranges = scanner.properties().partitions.clone();
    scanner
        .prepare(PrepareRequest {
            ranges: Some(ranges.clone()),
            target_partitions: Some(ranges.len()),
            ..Default::default()
        })
        .unwrap();
    let partitions = scanner.properties().num_partitions();
    assert!(partitions > 0, "prepared scan needs an output partition");
    let metrics = ExecutionPlanMetricsSet::default();
    let ctx = QueryScanContext::default();

    // `scan_batch_in_partition` validates the index before it takes that partition's receiver, so
    // the first index past the last partition must fail without disturbing scanner state.
    let error = match scanner.scan_series_partition(&ctx, &metrics, partitions, &source) {
        Ok(_) => {
            panic!("partition {partitions} must be rejected by a {partitions}-partitions scan")
        }
        Err(error) => error,
    };
    let message = error.to_string();
    assert!(
        message.contains("out of range") && message.contains(&partitions.to_string()),
        "expected a partition range error, got: {message}"
    );

    // The in-range partition must still read the complete data set.
    let stream = scanner
        .scan_series_partition(&ctx, &metrics, 0, &source)
        .unwrap()
        .expect("the raw series scan stays available after a rejected partition");
    let mut actual = HashMap::new();
    for chunk in stream.try_collect::<Vec<_>>().await.unwrap() {
        let times = chunk.time.as_buffer();
        for (index, time) in times.iter().enumerate() {
            let SampleRef::Float(value) = chunk.fields.get(0).unwrap().sample(index) else {
                panic!("raw fields are converted to float samples");
            };
            actual.insert(
                (chunk.identity.primary_key().unwrap().to_vec(), *time),
                value,
            );
        }
    }
    assert_eq!(
        expected.len(),
        actual.len(),
        "the rejected call must not consume rows"
    );
    for (key, time, value) in expected {
        assert_eq!(Some(&(value as f64)), actual.get(&(key, time)));
    }

    // A partition can only be scanned once, so this proves the rejected index never took the
    // in-range partition's receiver: the error above is raised by the range check alone.
    let repeated = match scanner.scan_series_partition(&ctx, &metrics, 0, &source) {
        Ok(_) => panic!("partition 0 was already scanned"),
        Err(error) => error.to_string(),
    };
    assert!(
        repeated.contains("scan multiple times"),
        "expected a repeated-scan error, got: {repeated}"
    );
}

/// Creates the sparse-encoded flat region shared by the raw scan tests.
///
/// Returns the region metadata and the row schema accepted by the sparse write path.
async fn create_sparse_region(
    engine: &crate::engine::MitoEngine,
    region_id: RegionId,
) -> (
    Arc<store_api::metadata::RegionMetadata>,
    Vec<api::v1::ColumnSchema>,
) {
    let metadata = Arc::new(sst_region_metadata_with_encoding(
        PrimaryKeyEncoding::Sparse,
    ));
    let mut create = CreateRequestBuilder::new().build();
    create.column_metadatas = metadata.column_metadatas.clone();
    create.primary_key = metadata.primary_key.clone();
    create
        .options
        .insert(PRIMARY_KEY_ENCODING.to_string(), "sparse".to_string());
    create
        .options
        .insert("memtable.type".to_string(), "bulk".to_string());
    create
        .options
        .insert("sst_format".to_string(), "flat".to_string());
    let full_schema = test_util::rows_schema(&create);
    let mut key_schema = full_schema[0].clone();
    key_schema.column_name = PRIMARY_KEY_COLUMN_NAME.to_string();
    key_schema.datatype = ColumnDataType::Binary.into();
    key_schema.semantic_type = SemanticType::Tag.into();
    let row_schema = vec![key_schema, full_schema[5].clone(), full_schema[4].clone()];
    engine
        .handle_request(region_id, RegionRequest::Create(create))
        .await
        .unwrap();
    (metadata, row_schema)
}

/// Writes `(primary key, timestamp, field_0)` rows through the sparse write path.
async fn put_sparse_rows(
    engine: &crate::engine::MitoEngine,
    region_id: RegionId,
    schema: &[api::v1::ColumnSchema],
    rows: Vec<(Vec<u8>, i64, u64)>,
) {
    let rows = rows
        .into_iter()
        .map(|(key, time, value)| {
            row(vec![
                ValueData::BinaryValue(key),
                ValueData::TimestampMillisecondValue(time),
                ValueData::U64Value(value),
            ])
        })
        .collect();
    engine
        .handle_request(
            region_id,
            RegionRequest::Put(RegionPutRequest {
                rows: Rows {
                    schema: schema.to_vec(),
                    rows,
                },
                hint: Some(WriteHint {
                    primary_key_encoding: api::v1::PrimaryKeyEncoding::Sparse.into(),
                }),
                skip_wal: false,
                partition_expr_version: None,
            }),
        )
        .await
        .unwrap();
}

/// Binds every non-internal tag column of `metadata` as the raw label source.
fn primary_key_label_source(
    metadata: &store_api::metadata::RegionMetadataRef,
) -> store_api::region_engine::RawLabelSource {
    use store_api::region_engine::{BoundTag, RawLabelSource};

    RawLabelSource::PrimaryKey {
        metric_name: Arc::from("fixture_metric"),
        physical_metadata: Arc::clone(metadata),
        logical_tags: metadata
            .column_metadatas
            .iter()
            .filter(|column| {
                column.semantic_type == SemanticType::Tag
                    && !store_api::storage::consts::is_internal_column(&column.column_schema.name)
                    && !store_api::metric_engine_consts::is_metric_engine_internal_column(
                        &column.column_schema.name,
                    )
            })
            .map(|column| BoundTag {
                column_id: column.column_id,
                name: Arc::from(column.column_schema.name.as_str()),
            })
            .collect::<Vec<_>>()
            .into(),
    }
}

/// Concatenates the raw chunks of every reader assignment of one scan, in partition order.
struct ChainedRawSeriesStream {
    schema: Arc<datatypes::series::samples::SeriesSchema>,
    label_source: store_api::region_engine::RawLabelSource,
    /// The description this stream declares, derived from `label_source` once, like a producer.
    label_decode_spec: Option<datatypes::series::frame::LabelDecodeSpec>,
    ordering: datatypes::series::SeriesOrdering,
    chunks: std::vec::IntoIter<datatypes::series::raw::RawSeriesChunk>,
}

impl ChainedRawSeriesStream {
    fn new(
        schema: Arc<datatypes::series::samples::SeriesSchema>,
        label_source: store_api::region_engine::RawLabelSource,
        ordering: datatypes::series::SeriesOrdering,
        chunks: Vec<datatypes::series::raw::RawSeriesChunk>,
    ) -> Self {
        let label_decode_spec = common_query::series_frame::label_decode_spec(&label_source);
        Self {
            schema,
            label_source,
            label_decode_spec,
            ordering,
            chunks: chunks.into_iter(),
        }
    }
}

impl futures::Stream for ChainedRawSeriesStream {
    type Item = Result<datatypes::series::raw::RawSeriesChunk, common_error::ext::BoxedError>;

    fn poll_next(
        mut self: std::pin::Pin<&mut Self>,
        _cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Self::Item>> {
        std::task::Poll::Ready(self.chunks.next().map(Ok))
    }
}

impl store_api::region_engine::RawSeriesStream for ChainedRawSeriesStream {
    fn schema(&self) -> &Arc<datatypes::series::samples::SeriesSchema> {
        &self.schema
    }

    fn label_source(&self) -> &store_api::region_engine::RawLabelSource {
        &self.label_source
    }

    fn label_decode_spec(&self) -> Option<&datatypes::series::frame::LabelDecodeSpec> {
        self.label_decode_spec.as_ref()
    }

    fn ordering(&self) -> datatypes::series::SeriesOrdering {
        self.ordering
    }
}

/// Decodes each chunk's primary key through `description`, as a consumer holding only the stream
/// would, and asserts none of the chunks carries inline labels.
fn decode_declared_labels(
    description: &datatypes::series::frame::LabelDecodeSpec,
    chunks: &[datatypes::series::raw::RawSeriesChunk],
) -> Vec<datatypes::series::SeriesLabels> {
    use mito_codec::labels::PrimaryKeyLabelDecoder;

    let mut decoder = PrimaryKeyLabelDecoder::from_decode_spec(description).unwrap();
    chunks
        .iter()
        .map(|chunk| {
            assert!(
                chunk.metric.is_none(),
                "a key-encoded chunk leaves its labels undecoded"
            );
            decoder
                .decode(chunk.identity.primary_key().unwrap().as_slice())
                .unwrap()
        })
        .collect()
}

/// Every key-encoded raw series stream declares its own label decode description before the first
/// poll, and that declaration is the one derived from the binding the scan read under. Dense and
/// sparse producers are both covered, plus a stream that ends without producing a chunk, so the
/// producer and the consumer are exercised against the same declaration.
#[tokio::test]
async fn test_mito_raw_series_stream_declares_its_label_decode_description() {
    use store_api::region_engine::QueryScanContext;

    // Dense encoding: one flushed series under the default region layout.
    let mut env = TestEnv::with_prefix("test_mito_raw_series_self_describing_dense").await;
    let engine = env.create_engine(MitoConfig::default()).await;
    let region_id = RegionId::new(1, 1);
    let request = CreateRequestBuilder::new().build();
    let schema = test_util::rows_schema(&request);
    engine
        .handle_request(region_id, RegionRequest::Create(request))
        .await
        .unwrap();
    test_util::put_rows(
        &engine,
        region_id,
        Rows {
            schema,
            rows: test_util::build_rows_for_key("host-a", 0, 2, 0),
        },
    )
    .await;
    test_util::flush_region(&engine, region_id, None).await;

    let request = ScanRequest {
        distribution: Some(TimeSeriesDistribution::PerSeries),
        preserve_pk_dictionary_encoding: true,
        ..Default::default()
    };
    let mut scanner = engine.handle_query(region_id, request).await.unwrap();
    let source = primary_key_label_source(&scanner.metadata());
    let expected = common_query::series_frame::label_decode_spec(&source)
        .expect("a primary-key binding describes its key");
    let ranges = scanner.properties().partitions.clone();
    scanner
        .prepare(PrepareRequest {
            ranges: Some(ranges.clone()),
            target_partitions: Some(ranges.len()),
            ..Default::default()
        })
        .unwrap();
    let metrics = ExecutionPlanMetricsSet::default();
    let mut chunks = Vec::new();
    for partition in 0..ranges.len() {
        let stream = scanner
            .scan_series_partition(&QueryScanContext::default(), &metrics, partition, &source)
            .unwrap()
            .expect("a dense PerSeries scan produces raw series");
        // The producer states its layout up front, before anything is polled.
        assert_eq!(
            Some(&expected),
            stream.label_decode_spec(),
            "dense partition {partition} must declare its label decode description before polling"
        );
        chunks.extend(stream.try_collect::<Vec<_>>().await.unwrap());
    }
    assert_eq!(
        2,
        chunks.iter().map(|chunk| chunk.time.len()).sum::<usize>()
    );
    let dense_metrics = decode_declared_labels(&expected, &chunks);
    assert_eq!(dense_metrics.len(), chunks.len());
    for metric in &dense_metrics {
        assert_eq!(metric.name(), Some("fixture_metric"));
        assert_eq!(metric.get("tag_0"), Some("host-a"));
    }

    // A statically empty stream declares the same layout while producing no chunk at all.
    let empty_request = ScanRequest {
        filters: vec![col("field_0").gt(lit(1.0e9_f64))],
        distribution: Some(TimeSeriesDistribution::PerSeries),
        preserve_pk_dictionary_encoding: true,
        ..Default::default()
    };
    let mut empty_scanner = engine.handle_query(region_id, empty_request).await.unwrap();
    let empty_source = primary_key_label_source(&empty_scanner.metadata());
    let empty_expected = common_query::series_frame::label_decode_spec(&empty_source)
        .expect("a primary-key binding describes its key");
    let empty_ranges = empty_scanner.properties().partitions.clone();
    assert!(
        !empty_ranges.is_empty(),
        "a filtered PerSeries scan still assigns its pinned input to a partition"
    );
    empty_scanner
        .prepare(PrepareRequest {
            ranges: Some(empty_ranges.clone()),
            target_partitions: Some(empty_ranges.len()),
            ..Default::default()
        })
        .unwrap();
    let mut empty_chunks = Vec::new();
    for partition in 0..empty_ranges.len() {
        let stream = empty_scanner
            .scan_series_partition(
                &QueryScanContext::default(),
                &metrics,
                partition,
                &empty_source,
            )
            .unwrap()
            .expect("a statically empty PerSeries scan still produces a raw series stream");
        assert_eq!(
            Some(&empty_expected),
            stream.label_decode_spec(),
            "an empty partition {partition} must still declare its layout before polling"
        );
        empty_chunks.extend(stream.try_collect::<Vec<_>>().await.unwrap());
    }
    assert!(
        empty_chunks.is_empty(),
        "the filtered-out stream produced no chunk"
    );

    // Sparse encoding: the producer encodes table id and TSID into the key too.
    let mut env = TestEnv::with_prefix("test_mito_raw_series_self_describing_sparse").await;
    let engine = env
        .create_engine(MitoConfig {
            ..Default::default()
        })
        .await;
    let region_id = RegionId::new(1, 1);
    let (metadata, row_schema) = create_sparse_region(&engine, region_id).await;
    let key = new_sparse_primary_key(&["host-a", "zone-1"], &metadata, 10, 0);
    put_sparse_rows(
        &engine,
        region_id,
        &row_schema,
        vec![(key.clone(), 10, 1), (key, 20, 2)],
    )
    .await;
    let request = ScanRequest {
        distribution: Some(TimeSeriesDistribution::PerSeries),
        preserve_pk_dictionary_encoding: true,
        ..Default::default()
    };
    let mut scanner = engine.handle_query(region_id, request).await.unwrap();
    let source = primary_key_label_source(&scanner.metadata());
    let expected = common_query::series_frame::label_decode_spec(&source)
        .expect("a primary-key binding describes its key");
    let ranges = scanner.properties().partitions.clone();
    scanner
        .prepare(PrepareRequest {
            ranges: Some(ranges.clone()),
            target_partitions: Some(ranges.len()),
            ..Default::default()
        })
        .unwrap();
    let mut chunks = Vec::new();
    for partition in 0..ranges.len() {
        let stream = scanner
            .scan_series_partition(&QueryScanContext::default(), &metrics, partition, &source)
            .unwrap()
            .expect("a sparse PerSeries scan produces raw series");
        assert_eq!(
            Some(&expected),
            stream.label_decode_spec(),
            "sparse partition {partition} must declare its label decode description before polling"
        );
        chunks.extend(stream.try_collect::<Vec<_>>().await.unwrap());
    }
    assert_eq!(
        2,
        chunks.iter().map(|chunk| chunk.time.len()).sum::<usize>()
    );
    let metrics_seen = decode_declared_labels(&expected, &chunks);
    assert_eq!(metrics_seen.len(), chunks.len());
    for metric in &metrics_seen {
        assert_eq!(metric.name(), Some("fixture_metric"));
        assert_eq!(metric.get("tag_0"), Some("host-a"));
        assert_eq!(metric.get("tag_1"), Some("zone-1"));
    }
}

#[tokio::test]
async fn test_mito_raw_series_int64_predicate_uses_original_precision() {
    use datatypes::series::samples::SampleRef;
    use store_api::region_engine::{BoundTag, QueryScanContext, RawLabelSource};

    let mut env =
        TestEnv::with_prefix("test_mito_raw_series_int64_predicate_uses_original_precision").await;
    let engine = env.create_engine(MitoConfig::default()).await;
    let region_id = RegionId::new(1, 1);
    let request = CreateRequestBuilder::new()
        .field_num(2)
        .field_datatype(ConcreteDataType::int64_datatype())
        .build();
    let schema = test_util::rows_schema(&request);
    engine
        .handle_request(region_id, RegionRequest::Create(request))
        .await
        .unwrap();
    let boundary = 1_i64 << 53;
    test_util::put_rows(
        &engine,
        region_id,
        Rows {
            schema,
            rows: [boundary, boundary + 1]
                .into_iter()
                .enumerate()
                .map(|(i, gate)| {
                    row(vec![
                        ValueData::StringValue("series".into()),
                        ValueData::I64Value(gate),
                        ValueData::I64Value((i as i64 + 1) * 10),
                        ValueData::TimestampMillisecondValue(i as i64 + 1),
                    ])
                })
                .collect(),
        },
    )
    .await;
    let mut scanner = engine
        .handle_query(
            region_id,
            ScanRequest {
                projection: Some(vec![2, 3]),
                filters: vec![
                    col("tag_0").eq(lit("series")),
                    col("field_0").gt(lit(boundary)),
                ],
                distribution: Some(TimeSeriesDistribution::PerSeries),
                preserve_pk_dictionary_encoding: true,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let metadata = scanner.metadata();
    let tags = metadata
        .column_metadatas
        .iter()
        .filter(|c| c.semantic_type == SemanticType::Tag)
        .map(|c| BoundTag {
            column_id: c.column_id,
            name: Arc::from(c.column_schema.name.as_str()),
        })
        .collect::<Vec<_>>();
    let source = RawLabelSource::PrimaryKey {
        metric_name: Arc::from("fixture_metric"),
        physical_metadata: metadata,
        logical_tags: tags.into(),
    };
    let ranges = scanner.properties().partitions.clone();
    scanner
        .prepare(PrepareRequest {
            ranges: Some(ranges.clone()),
            target_partitions: Some(ranges.len()),
            ..Default::default()
        })
        .unwrap();
    let metrics = ExecutionPlanMetricsSet::default();
    let mut times = Vec::new();
    let mut output_values = Vec::new();
    for partition in 0..ranges.len() {
        let stream = scanner
            .scan_series_partition(&QueryScanContext::default(), &metrics, partition, &source)
            .unwrap()
            .expect("typed predicate is supported");
        assert_eq!(
            vec!["field_1"],
            stream
                .schema()
                .fields
                .iter()
                .map(|f| f.name.as_ref())
                .collect::<Vec<_>>()
        );
        let chunks = stream.try_collect::<Vec<_>>().await.unwrap();
        for chunk in chunks {
            let axis = chunk.time.as_buffer();
            times.extend(axis.iter().copied());
            for (index, &time) in axis.iter().enumerate() {
                output_values.push((
                    time,
                    match chunk.fields.get(0).unwrap().sample(index) {
                        SampleRef::Float(value) => value,
                        _ => panic!("expected float sample"),
                    },
                ));
            }
        }
    }
    assert_eq!(vec![2], times);
    assert_eq!(vec![(2, 20.0)], output_values);

    // Validate the typed integer gate through RegionScanExec's actual physical consumer.
    use common_query::series_frame::{series_frame_ordering, unpack_raw_series};
    use datafusion::execution::TaskContext;
    use datafusion::physical_plan::ExecutionPlan;
    use datatypes::series::SeriesOrdering;
    let native_request = ScanRequest {
        projection: Some(vec![2, 3]),
        filters: vec![
            col("tag_0").eq(lit("series")),
            col("field_0").gt(lit(boundary)),
        ],
        distribution: Some(TimeSeriesDistribution::PerSeries),
        preserve_pk_dictionary_encoding: true,
        ..Default::default()
    };
    let native_scanner = engine
        .handle_query(region_id, native_request.clone())
        .await
        .unwrap();
    let native_metadata = native_scanner.metadata();
    let native_source = RawLabelSource::PrimaryKey {
        metric_name: Arc::from("fixture_metric"),
        physical_metadata: native_metadata.clone(),
        logical_tags: Arc::from([BoundTag {
            column_id: native_metadata.primary_key[0],
            name: Arc::from("tag_0"),
        }]),
    };
    let native_plan = Arc::new(RegionScanExec::new(native_scanner, native_request, None).unwrap())
        .try_to_series_scan(native_source)
        .unwrap()
        .expect("typed int64 gate is supported");
    let native_schema = native_plan.series_schema().clone();
    let frames = native_plan
        .execute(0, Arc::new(TaskContext::default()))
        .unwrap();
    // Unpack under the frame's own declaration so the decoder checks the legacy key order.
    let ordering = series_frame_ordering(frames.schema().as_ref()).unwrap();
    assert_eq!(
        SeriesOrdering::KeyThenTime,
        ordering,
        "the legacy producer must declare key-then-time frames"
    );
    let chunks = unpack_raw_series(frames, Some(native_schema))
        .unwrap()
        .try_collect::<Vec<_>>()
        .await
        .unwrap();
    let native_rows = chunks
        .iter()
        .flat_map(|chunk| {
            let times = chunk.time.as_buffer();
            (0..times.len())
                .map(|i| {
                    let SampleRef::Float(value) = chunk.fields.get(0).unwrap().sample(i) else {
                        panic!("expected float output field")
                    };
                    (times[i], value)
                })
                .collect::<Vec<_>>()
        })
        .collect::<Vec<_>>();
    assert_eq!(vec![(2, 20.0)], native_rows);

    let empty_request = ScanRequest {
        projection: Some(vec![2, 3]),
        filters: vec![
            col("tag_0").eq(lit("series")),
            col("field_0").gt(lit(boundary + 1)),
        ],
        distribution: Some(TimeSeriesDistribution::PerSeries),
        preserve_pk_dictionary_encoding: true,
        ..Default::default()
    };
    let empty_scanner = engine
        .handle_query(region_id, empty_request.clone())
        .await
        .unwrap();
    let empty_metadata = empty_scanner.metadata();
    let empty_source = RawLabelSource::PrimaryKey {
        metric_name: Arc::from("fixture_metric"),
        physical_metadata: empty_metadata.clone(),
        logical_tags: Arc::from([BoundTag {
            column_id: empty_metadata.primary_key[0],
            name: Arc::from("tag_0"),
        }]),
    };
    let empty_plan = Arc::new(RegionScanExec::new(empty_scanner, empty_request, None).unwrap())
        .try_to_series_scan(empty_source)
        .unwrap()
        .expect("statically empty scan still has native capability");
    let empty_schema = empty_plan.series_schema().clone();
    let empty_frames = empty_plan
        .execute(0, Arc::new(TaskContext::default()))
        .unwrap();
    let empty_ordering = series_frame_ordering(empty_frames.schema().as_ref()).unwrap();
    assert_eq!(
        SeriesOrdering::KeyThenTime,
        empty_ordering,
        "a statically empty legacy scan still declares key-then-time frames"
    );
    let empty_chunks = unpack_raw_series(empty_frames, Some(empty_schema))
        .unwrap()
        .try_collect::<Vec<_>>()
        .await
        .unwrap();
    assert!(empty_chunks.is_empty());
}

/// Invalid predicate bindings decline before consumption; explicit labels decline and legacy still reads.
#[tokio::test]
async fn test_mito_raw_series_invalid_binding_before_legacy_read() {
    use datatypes::series::samples::SampleRef;
    use store_api::region_engine::{BoundTag, QueryScanContext, RawLabelSource};
    let mut env =
        TestEnv::with_prefix("test_mito_raw_series_invalid_binding_before_legacy_read").await;
    let engine = env.create_engine(MitoConfig::default()).await;
    let region_id = RegionId::new(1, 1);
    let request = CreateRequestBuilder::new().build();
    let schema = test_util::rows_schema(&request);
    engine
        .handle_request(region_id, RegionRequest::Create(request))
        .await
        .unwrap();
    test_util::put_rows(
        &engine,
        region_id,
        Rows {
            schema,
            rows: test_util::build_rows(0, 2),
        },
    )
    .await;
    use datafusion_expr::{ColumnarValue, Expr, Volatility, create_udf};

    let udf = |name, volatility| {
        create_udf(
            name,
            vec![],
            DataType::Boolean,
            volatility,
            Arc::new(|_| Ok(ColumnarValue::Scalar(ScalarValue::Boolean(Some(true))))),
        )
        .call(vec![])
    };
    let scalar_variable = Expr::ScalarVariable(
        Arc::new(Field::new("@@version", DataType::Boolean, false)),
        vec!["@@version".to_string()],
    );
    let cases = vec![
        (
            "missing column",
            col("missing_column").gt(lit(1_i64)),
            false,
        ),
        (
            "stable function",
            udf("stable_guard", Volatility::Stable),
            false,
        ),
        (
            "volatile function",
            udf("volatile_guard", Volatility::Volatile),
            false,
        ),
        ("scalar variable", scalar_variable, false),
        ("non-boolean predicate", col("field_0"), false),
        (
            "immutable function",
            udf("immutable_guard", Volatility::Immutable),
            true,
        ),
    ];
    let metrics = ExecutionPlanMetricsSet::default();
    let ctx = QueryScanContext::default();
    for (name, filter, supported) in cases {
        let scanner = engine
            .handle_query(
                region_id,
                ScanRequest {
                    filters: vec![filter],
                    distribution: Some(TimeSeriesDistribution::PerSeries),
                    preserve_pk_dictionary_encoding: false,
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        let metadata = scanner.metadata();
        let valid_source = RawLabelSource::PrimaryKey {
            metric_name: Arc::from("fixture_metric"),
            physical_metadata: metadata.clone(),
            logical_tags: Arc::from([BoundTag {
                column_id: metadata.primary_key[0],
                name: Arc::from("tag_0"),
            }]),
        };
        assert_eq!(
            supported,
            scanner.raw_series_schema(&valid_source).unwrap().is_some(),
            "schema preflight case: {name}"
        );
        let raw = scanner
            .scan_series_partition(&ctx, &metrics, 0, &valid_source)
            .unwrap();
        assert_eq!(supported, raw.is_some(), "case: {name}");
        if let Some(raw) = raw {
            let chunks = raw.try_collect::<Vec<_>>().await.unwrap();
            let tuples = chunks
                .iter()
                .map(|chunk| {
                    let times = chunk.time.as_buffer();
                    let SampleRef::Float(value) = chunk.fields.get(0).unwrap().sample(0) else {
                        panic!("expected raw float sample");
                    };
                    (times[0], value)
                })
                .collect::<Vec<_>>();
            assert_eq!(vec![(0, 0.0), (1000, 1.0)], tuples, "case: {name}");
        } else {
            let batches = scanner.scan_partition(&ctx, &metrics, 0).unwrap();
            let batches = RecordBatches::try_collect(batches).await.unwrap();
            let rows = batches
                .iter()
                .flat_map(|batch| {
                    (0..batch.num_rows()).map(move |row| {
                        let tag = batch
                            .column_by_name("tag_0")
                            .unwrap()
                            .as_any()
                            .downcast_ref::<StringArray>()
                            .unwrap()
                            .value(row)
                            .to_string();
                        let field = batch
                            .column_by_name("field_0")
                            .unwrap()
                            .as_any()
                            .downcast_ref::<Float64Array>()
                            .unwrap()
                            .value(row);
                        let time = batch
                            .column_by_name("ts")
                            .unwrap()
                            .as_any()
                            .downcast_ref::<TimestampMillisecondArray>()
                            .unwrap()
                            .value(row);
                        (tag, field, time)
                    })
                })
                .collect::<Vec<_>>();
            assert_eq!(
                vec![("0".to_string(), 0.0, 0), ("1".to_string(), 1.0, 1000)],
                rows,
                "case: {name}"
            );
        }
    }
    let scanner = engine
        .handle_query(
            region_id,
            ScanRequest {
                distribution: Some(TimeSeriesDistribution::PerSeries),
                preserve_pk_dictionary_encoding: false,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let metadata = scanner.metadata();
    let valid_shape_bad_tag = RawLabelSource::PrimaryKey {
        metric_name: Arc::from("fixture_metric"),
        physical_metadata: metadata.clone(),
        logical_tags: Arc::from([BoundTag {
            column_id: metadata.primary_key[0],
            name: Arc::from("wrong_name"),
        }]),
    };
    assert!(
        scanner
            .scan_series_partition(&ctx, &metrics, 0, &RawLabelSource::Explicit)
            .unwrap()
            .is_none()
    );
    assert!(
        scanner
            .raw_series_schema(&RawLabelSource::Explicit)
            .unwrap()
            .is_none()
    );
    assert!(scanner.raw_series_schema(&valid_shape_bad_tag).is_err());
    assert!(
        scanner
            .scan_series_partition(&ctx, &metrics, 0, &valid_shape_bad_tag)
            .is_err()
    );
    let batches = scanner.scan_partition(&ctx, &metrics, 0).unwrap();
    let batches = RecordBatches::try_collect(batches).await.unwrap();
    let rows = batches
        .iter()
        .flat_map(|batch| {
            (0..batch.num_rows()).map(move |row| {
                let tag = batch
                    .column_by_name("tag_0")
                    .unwrap()
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .unwrap()
                    .value(row);
                let field = batch
                    .column_by_name("field_0")
                    .unwrap()
                    .as_any()
                    .downcast_ref::<Float64Array>()
                    .unwrap()
                    .value(row);
                let time = batch
                    .column_by_name("ts")
                    .unwrap()
                    .as_any()
                    .downcast_ref::<TimestampMillisecondArray>()
                    .unwrap()
                    .value(row);
                (tag.to_string(), field, time)
            })
        })
        .collect::<Vec<_>>();
    assert_eq!(
        vec![("0".to_string(), 0.0, 0), ("1".to_string(), 1.0, 1000)],
        rows
    );

    // Runtime pruning wrappers are deliberately ineligible for native planning, and
    // wrappers installed after planning must be caught at execute time.
    use datafusion::execution::TaskContext;
    use datafusion::physical_plan::ExecutionPlan;
    let dynamic_request = ScanRequest {
        distribution: Some(TimeSeriesDistribution::PerSeries),
        preserve_pk_dictionary_encoding: true,
        ..Default::default()
    };
    let dynamic_source_for = |scanner: &dyn RegionScanner| {
        let metadata = scanner.metadata();
        RawLabelSource::PrimaryKey {
            metric_name: Arc::from("fixture_metric"),
            physical_metadata: metadata.clone(),
            logical_tags: Arc::from([BoundTag {
                column_id: metadata.primary_key[0],
                name: Arc::from("tag_0"),
            }]),
        }
    };
    let make_dynamic = || {
        Arc::new(DynamicFilterPhysicalExpr::new(
            vec![Arc::new(Column::new("field_0", 1))],
            physical_lit(true),
        ))
    };
    let before = engine
        .handle_query(region_id, dynamic_request.clone())
        .await
        .unwrap();
    let before_source = dynamic_source_for(before.as_ref());
    let before_scan = Arc::new(RegionScanExec::new(before, dynamic_request.clone(), None).unwrap());
    assert_eq!(
        vec![true],
        before_scan.add_dyn_filters_to_predicate(vec![make_dynamic()])
    );
    assert!(
        before_scan
            .clone()
            .try_to_series_scan(before_source)
            .unwrap()
            .is_none()
    );

    let after = engine
        .handle_query(region_id, dynamic_request.clone())
        .await
        .unwrap();
    let after_source = dynamic_source_for(after.as_ref());
    let after_scan = Arc::new(RegionScanExec::new(after, dynamic_request, None).unwrap());
    let after_plan = after_scan
        .clone()
        .try_to_series_scan(after_source)
        .unwrap()
        .expect("native plan before dynamic wrapper installation");
    assert_eq!(
        vec![true],
        after_scan.add_dyn_filters_to_predicate(vec![make_dynamic()])
    );
    assert!(
        after_plan
            .execute(0, Arc::new(TaskContext::default()))
            .is_err()
    );
}

#[tokio::test]
async fn test_seq_scan_reads_files_with_disjoint_keys_in_parallel() {
    let mut env = TestEnv::with_prefix("test_seq_scan_disjoint_keys").await;
    let engine = env.create_engine(MitoConfig::default()).await;
    let region_id = RegionId::new(1, 1);
    let request = CreateRequestBuilder::new().build();
    let column_schemas = test_util::rows_schema(&request);
    engine
        .handle_request(region_id, RegionRequest::Create(request))
        .await
        .unwrap();

    let put_flush = async |key: &str, start, end, value_start| {
        let rows = Rows {
            schema: column_schemas.clone(),
            rows: test_util::build_rows_for_key(key, start, end, value_start),
        };
        test_util::put_rows(&engine, region_id, rows).await;
        test_util::flush_region(&engine, region_id, None).await;
    };
    // Three files over the same time range. The last one overwrites a row of the first.
    put_flush("a", 0, 3, 0).await;
    put_flush("b", 0, 3, 10).await;
    put_flush("a", 1, 2, 100).await;
    // A memtable outside the files' time range gets its own range.
    let rows = Rows {
        schema: column_schemas.clone(),
        rows: test_util::build_rows_for_key("c", 10, 11, 20),
    };
    test_util::put_rows(&engine, region_id, rows).await;

    let scanner = engine
        .scanner(region_id, ScanRequest::default())
        .await
        .unwrap();
    let Scanner::Seq(scanner) = scanner else {
        panic!("Scanner should be seq scan");
    };
    // Files of key "a" share a range; the file of key "b" gets its own.
    assert_eq!(
        3,
        scanner.properties().partitions[0].len(),
        "unexpected ranges: {:?}",
        scanner.properties().partitions
    );
    let batches = RecordBatches::try_collect(scanner.build_stream().unwrap())
        .await
        .unwrap();
    let expected = "\
+-------+---------+---------------------+
| tag_0 | field_0 | ts                  |
+-------+---------+---------------------+
| a     | 0.0     | 1970-01-01T00:00:00 |
| a     | 100.0   | 1970-01-01T00:00:01 |
| a     | 2.0     | 1970-01-01T00:00:02 |
| b     | 10.0    | 1970-01-01T00:00:00 |
| b     | 11.0    | 1970-01-01T00:00:01 |
| b     | 12.0    | 1970-01-01T00:00:02 |
| c     | 20.0    | 1970-01-01T00:00:10 |
+-------+---------+---------------------+";
    assert_eq!(expected, sort_batches_and_print(&batches, &["tag_0", "ts"]));

    // Per-series scans still group the files by time only.
    let request = ScanRequest {
        distribution: Some(TimeSeriesDistribution::PerSeries),
        ..Default::default()
    };
    let scanner = engine.scanner(region_id, request).await.unwrap();
    let Scanner::Series(scanner) = scanner else {
        panic!("Scanner should be series scan");
    };
    let ranges: Vec<_> = scanner.properties().partitions.iter().flatten().collect();
    assert_eq!(2, ranges.len(), "unexpected ranges: {ranges:?}");
}

#[tokio::test]
async fn test_time_windowed_seq_scan_keeps_files_with_disjoint_keys_together() {
    let mut env = TestEnv::with_prefix("test_time_windowed_disjoint_keys").await;
    let engine = env.create_engine(MitoConfig::default()).await;
    let region_id = RegionId::new(1, 1);
    let request = CreateRequestBuilder::new().build();
    let column_schemas = test_util::rows_schema(&request);
    engine
        .handle_request(region_id, RegionRequest::Create(request))
        .await
        .unwrap();
    // All rows share one timestamp. The second file holds more rows than the first.
    for keys in [&["a"][..], &["b", "c"][..]] {
        let rows = Rows {
            schema: column_schemas.clone(),
            rows: keys
                .iter()
                .flat_map(|key| test_util::build_rows_for_key(key, 0, 1, 0))
                .collect(),
        };
        test_util::put_rows(&engine, region_id, rows).await;
        test_util::flush_region(&engine, region_id, None).await;
    }

    let request = ScanRequest {
        distribution: Some(TimeSeriesDistribution::TimeWindowed),
        ..Default::default()
    };
    let Scanner::Seq(mut scanner) = engine.scanner(region_id, request).await.unwrap() else {
        panic!("Scanner should be seq scan");
    };
    // Assign the ranges to one partition with the largest first, as partition assignment
    // orders them by rows.
    let mut ranges: Vec<_> = scanner
        .properties()
        .partitions
        .iter()
        .flatten()
        .copied()
        .collect();
    ranges.sort_by_key(|range| std::cmp::Reverse(range.num_rows));
    scanner
        .prepare(
            PrepareRequest::default()
                .with_ranges(vec![ranges])
                .with_target_partitions(1),
        )
        .unwrap();
    let batches = scanner
        .scan_partition(
            &store_api::region_engine::QueryScanContext::default(),
            &ExecutionPlanMetricsSet::default(),
            0,
        )
        .unwrap()
        .try_collect::<Vec<_>>()
        .await
        .unwrap();
    let mut keys = Vec::new();
    for batch in batches {
        let tags = batch.column_by_name("tag_0").unwrap();
        for row in 0..batch.num_rows() {
            keys.push(
                datatypes::arrow_array::string_array_value_at_index(tags, row)
                    .unwrap()
                    .to_string(),
            );
        }
    }
    // Rows come out in `(ts, primary key)` order without sorting them.
    assert_eq!(vec!["a", "b", "c"], keys);
}

#[tokio::test]
async fn test_stage1_mid_stream_metrics_refresh_mito_dyn_filters_before_eof() {
    use common_recordbatch::RecordBatchStream;
    use common_recordbatch::adapter::{RecordBatchStreamAdapter, collect_plan_estimated_rows};
    use datafusion::execution::TaskContext;
    use datafusion::physical_plan::ExecutionPlan;
    use datafusion::physical_plan::filter::FilterExec;
    use datafusion::physical_plan::filter_pushdown::{
        ChildFilterPushdownResult, ChildPushdownResult, FilterPushdownPhase, PushedDown,
    };
    use datafusion::physical_plan::projection::ProjectionExec;
    use futures::StreamExt;

    let mut env = TestEnv::with_prefix("test_stage1_mid_stream_dyn_filters").await;
    let engine = env.create_engine(MitoConfig::default()).await;
    let region_id = RegionId::new(1, 1);
    let request = CreateRequestBuilder::new().build();
    let column_schemas = test_util::rows_schema(&request);
    engine
        .handle_request(region_id, RegionRequest::Create(request))
        .await
        .unwrap();

    // Flush 3 SSTs in distinct 2-hour TWCS windows so sequential scan yields separate
    // PartitionRange batches before EOF.
    for (idx, key) in ["k1", "k2", "k3"].into_iter().enumerate() {
        let start = idx * 7200;
        let rows = Rows {
            schema: column_schemas.clone(),
            rows: test_util::build_rows_for_key(key, start, start + 2, idx * 10),
        };
        test_util::put_rows(&engine, region_id, rows).await;
        test_util::flush_region(&engine, region_id, None).await;
    }

    // Exercise both DataFusion `handle_child_pushdown_result` and direct
    // `RegionScanExec::add_dyn_filters_to_predicate`.
    for use_pushdown_hook in [true, false] {
        let scanner = engine
            .handle_query(region_id, ScanRequest::default())
            .await
            .unwrap();
        let region_scan =
            Arc::new(RegionScanExec::new(scanner, ScanRequest::default(), None).unwrap());
        let field_col: Arc<dyn datafusion::physical_plan::PhysicalExpr> =
            Arc::new(Column::new("field_0", 1));
        let dyn_filter = Arc::new(DynamicFilterPhysicalExpr::new(
            vec![Arc::clone(&field_col)],
            physical_lit(true),
        ));

        let scan_plan: Arc<dyn ExecutionPlan> = if use_pushdown_hook {
            let propagation = region_scan
                .handle_child_pushdown_result(
                    FilterPushdownPhase::Post,
                    ChildPushdownResult {
                        parent_filters: vec![ChildFilterPushdownResult {
                            filter: dyn_filter.clone(),
                            child_results: vec![PushedDown::No],
                        }],
                        self_filters: vec![],
                    },
                    &datafusion::config::ConfigOptions::default(),
                )
                .unwrap();
            assert!(matches!(propagation.filters.as_slice(), [PushedDown::Yes]));
            propagation.updated_node.unwrap()
        } else {
            assert_eq!(
                region_scan.add_dyn_filters_to_predicate(vec![dyn_filter.clone()]),
                vec![true]
            );
            region_scan
        };

        // Nest the Mito `RegionScanExec` under static parent operators (`ProjectionExec` ->
        // static `FilterExec` with batch_size = 2) so batches stream incrementally without
        // `FilterExec` coalescing all 3 SST ranges into one 8192-row batch.
        let static_filter: Arc<dyn ExecutionPlan> = Arc::new(
            FilterExec::try_new(
                Arc::new(BinaryExpr::new(
                    Arc::clone(&field_col),
                    Operator::GtEq,
                    physical_lit(0.0_f64),
                )),
                scan_plan,
            )
            .unwrap()
            .with_batch_size(2)
            .unwrap(),
        );
        let plan: Arc<dyn ExecutionPlan> = Arc::new(
            ProjectionExec::try_new(
                vec![(Arc::clone(&field_col), "field_0".to_string())],
                static_filter,
            )
            .unwrap(),
        );

        let estimated = Arc::from(collect_plan_estimated_rows(plan.as_ref()));
        let df_stream = plan.execute(0, Arc::new(TaskContext::default())).unwrap();
        let mut adapter = RecordBatchStreamAdapter::try_new(df_stream).unwrap();
        adapter.set_metrics2(Arc::clone(&plan));
        adapter.set_estimated_rows(Some(estimated));

        // 1. Poll the first batch and take a mid-stream Stage 1 snapshot while the dynamic
        //    filter is still in its initial `empty` generation.
        let first_batch = adapter.next().await.expect("first batch").unwrap();
        assert!(first_batch.num_rows() > 0);
        let first_snapshot = adapter.metrics().unwrap();
        let first_scan_metric = first_snapshot
            .plan_metrics
            .iter()
            .find(|m| m.plan_name == "RegionScanExec")
            .expect("RegionScanExec metrics");
        assert!(
            first_scan_metric
                .plan
                .contains(r#""dyn_filters": ["DynamicFilter [ empty ]"]"#),
            "expected initial empty dyn_filter in Mito compact scan plan, got: {}",
            first_scan_metric.plan
        );
        let first_rows = first_scan_metric
            .metrics
            .iter()
            .find_map(|(name, val)| (name == "output_rows").then_some(*val))
            .unwrap_or(0);
        assert!(first_rows >= first_batch.num_rows());

        // 2. Tighten the dynamic filter after the first snapshot.
        dyn_filter
            .update(Arc::new(BinaryExpr::new(
                Arc::clone(&field_col),
                Operator::GtEq,
                physical_lit(10.0_f64),
            )))
            .unwrap();

        // 3. Poll the next batch and take the next Stage 1 snapshot BEFORE EOF (simulating a
        //    parent LIMIT stopping polling before the scan reaches EOF).
        let second_batch = adapter.next().await.expect("second batch").unwrap();
        assert!(second_batch.num_rows() > 0);
        let second_snapshot = adapter.metrics().unwrap();
        let second_scan_metric = second_snapshot
            .plan_metrics
            .iter()
            .find(|m| m.plan_name == "RegionScanExec")
            .expect("RegionScanExec metrics");
        assert!(
            second_scan_metric
                .plan
                .contains(r#""dyn_filters": ["DynamicFilter [ field_0@1 >= 10 ]"]"#),
            "expected tightened Mito dyn_filter before EOF (use_pushdown_hook={use_pushdown_hook}), got: {}",
            second_scan_metric.plan
        );
        let second_rows = second_scan_metric
            .metrics
            .iter()
            .find_map(|(name, val)| (name == "output_rows").then_some(*val))
            .unwrap_or(0);
        assert!(
            second_rows > first_rows,
            "expected refreshed live output_rows ({second_rows} > {first_rows})"
        );

        // Confirm the stream had not yet reached EOF when `second_snapshot` was taken,
        // then drop early like a parent LIMIT.
        assert!(
            adapter.next().await.is_some(),
            "stream must still have remaining data so second_snapshot was genuinely pre-EOF"
        );
        drop(adapter);
    }
}
