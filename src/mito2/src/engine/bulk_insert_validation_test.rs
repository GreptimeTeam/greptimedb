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

//! Bulk inserts checked against the region schema.

use std::sync::Arc;

use api::v1::value::ValueData;
use api::v1::{ArrowIpc, ColumnDataType, Rows, SemanticType, WriteHint};
use common_error::ext::ErrorExt;
use common_error::status_code::StatusCode;
use common_recordbatch::{DfRecordBatch, RecordBatches};
use common_test_util::flight::encode_to_flight_data;
use datatypes::arrow::array::{
    ArrayRef, BinaryArray, Float64Array, Int64Array, LargeStringArray, ListArray, StringArray,
    StringViewArray, TimestampMillisecondArray, TimestampSecondArray,
};
use datatypes::arrow::datatypes::{Field, Int64Type, Schema};
use datatypes::prelude::ConcreteDataType;
use datatypes::schema::ColumnSchema;
use mito_codec::row_converter::SparsePrimaryKeyCodec;
use store_api::metadata::ColumnMetadata;
use store_api::region_engine::{RegionEngine, RegionManifestInfo, RegionRole};
use store_api::region_request::{
    AddColumn, AddColumnLocation, AlterKind, ModifyColumnType, PathType, RegionAlterRequest,
    RegionBulkInsertsRequest, RegionCreateRequest, RegionOpenRequest, RegionPutRequest,
    RegionRequest,
};
use store_api::storage::consts::PRIMARY_KEY_COLUMN_NAME;
use store_api::storage::{RegionId, ScanRequest};

use crate::config::MitoConfig;
use crate::engine::MitoEngine;
use crate::request::WorkerRequest;
use crate::test_util::{CreateRequestBuilder, TestEnv, build_rows, reopen_region, rows_schema};

const SST_FORMATS: [&str; 2] = ["flat", "primary_key"];

fn column(name: &str, array: ArrayRef) -> (Field, ArrayRef) {
    (Field::new(name, array.data_type().clone(), true), array)
}

fn tag() -> (Field, ArrayRef) {
    column("tag_0", Arc::new(StringArray::from(vec!["a", "b"])))
}

fn field() -> (Field, ArrayRef) {
    column("field_0", Arc::new(Float64Array::from(vec![1.0, 2.0])))
}

fn ts() -> (Field, ArrayRef) {
    column(
        "ts",
        Arc::new(TimestampMillisecondArray::from(vec![0, 1000])),
    )
}

fn bulk_request(region_id: RegionId, columns: Vec<(Field, ArrayRef)>) -> RegionRequest {
    RegionRequest::BulkInserts(bulk_insert(region_id, columns))
}

fn bulk_insert(region_id: RegionId, columns: Vec<(Field, ArrayRef)>) -> RegionBulkInsertsRequest {
    let (fields, arrays): (Vec<_>, Vec<_>) = columns.into_iter().unzip();
    let payload = DfRecordBatch::try_new(Arc::new(Schema::new(fields)), arrays).unwrap();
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

async fn scan_num_rows(engine: &MitoEngine, region_id: RegionId) -> usize {
    let stream = engine
        .scan_to_stream(region_id, ScanRequest::default())
        .await
        .unwrap();
    let batches = RecordBatches::try_collect(stream).await.unwrap();
    batches.iter().map(|batch| batch.num_rows()).sum()
}

/// The schema of a row `Put` that carries a pre-encoded sparse key instead of the tag columns.
fn sparse_put_schema() -> Vec<api::v1::ColumnSchema> {
    [
        (
            PRIMARY_KEY_COLUMN_NAME,
            ColumnDataType::Binary,
            SemanticType::Tag,
        ),
        (
            "ts",
            ColumnDataType::TimestampMillisecond,
            SemanticType::Timestamp,
        ),
        ("field_0", ColumnDataType::Float64, SemanticType::Field),
    ]
    .into_iter()
    .map(|(name, datatype, semantic_type)| api::v1::ColumnSchema {
        column_name: name.to_string(),
        datatype: datatype as i32,
        semantic_type: semantic_type as i32,
        ..Default::default()
    })
    .collect()
}

/// Encodes one sparse key: the reserved `(table_id, tsid)` prefix and `labels` in the given order.
fn sparse_key(
    codec: &SparsePrimaryKeyCodec,
    table_id: u32,
    tsid: u64,
    labels: &[(u32, &str)],
) -> Vec<u8> {
    let mut key = Vec::new();
    codec.encode_internal(table_id, tsid, &mut key).unwrap();
    codec
        .encode_raw_tag_value(
            labels.iter().map(|(id, value)| (*id, value.as_bytes())),
            &mut key,
        )
        .unwrap();
    key
}

/// Writes the two encoded keys `keys`, as one bulk insert or as row `Put`s with a sparse hint.
fn sparse_keys_request(region_id: RegionId, bulk: bool, keys: [&[u8]; 2]) -> RegionRequest {
    if bulk {
        bulk_request(
            region_id,
            vec![
                column(
                    PRIMARY_KEY_COLUMN_NAME,
                    Arc::new(BinaryArray::from_vec(keys.to_vec())),
                ),
                field(),
                ts(),
            ],
        )
    } else {
        let mut rows = build_rows(0, 2);
        for (row, key) in rows.iter_mut().zip(keys) {
            row.values[0].value_data = Some(ValueData::BinaryValue(key.to_vec()));
            row.values.swap(1, 2);
        }
        RegionRequest::Put(RegionPutRequest {
            rows: Rows {
                schema: sparse_put_schema(),
                rows,
            },
            hint: Some(WriteHint {
                primary_key_encoding: api::v1::PrimaryKeyEncoding::Sparse as i32,
            }),
            skip_wal: false,
            partition_expr_version: None,
        })
    }
}

/// A batch of encoded sparse keys is rejected as a whole, both as a bulk insert and as row `Put`s
/// with a sparse hint, when a key no decoder accepts or no reader can find is present.
#[tokio::test]
async fn test_encoded_sparse_keys_reject_whole_batch_and_replay() {
    for bulk in [false, true] {
        let mut env = TestEnv::new().await;
        let engine = env.create_engine(MitoConfig::default()).await;
        let region_id = RegionId::new(1, 1);
        // Two labels, so their order inside a key is observable.
        let mut create = CreateRequestBuilder::new()
            .tag_num(2)
            .insert_option("primary_key_encoding", "sparse")
            .build();
        let reserved = crate::test_util::sst_util::sst_region_metadata_with_encoding(
            store_api::codec::PrimaryKeyEncoding::Sparse,
        );
        create
            .column_metadatas
            .extend(reserved.column_metadatas.into_iter().take(2));
        create
            .primary_key
            .splice(0..0, reserved.primary_key.into_iter().take(2));
        let table_dir = create.table_dir.clone();
        let options = create.options.clone();
        engine
            .handle_request(region_id, RegionRequest::Create(create))
            .await
            .unwrap();

        let codec = SparsePrimaryKeyCodec::schemaless();
        // `tag_0` (column 0) comes before `tag_1` (column 1) in canonical label-name order.
        let key = sparse_key(&codec, 42, 7, &[(0, "1234567🦀"), (1, "tag_1")]);
        let mut malformed = key.clone();
        malformed.push(0); // A truncated label ID after a valid Unicode label.
        // The same series with swapped labels: no producer writes this permutation.
        let swapped = sparse_key(&codec, 42, 7, &[(1, "tag_1"), (0, "1234567🦀")]);

        for rejected in [&malformed, &swapped] {
            let error = engine
                .handle_request(
                    region_id,
                    sparse_keys_request(region_id, bulk, [&key, rejected]),
                )
                .await
                .unwrap_err();
            assert_eq!(
                StatusCode::InvalidArguments,
                error.status_code(),
                "{bulk}: {error:?}"
            );
            assert_eq!(0, scan_num_rows(&engine, region_id).await, "{bulk}");
            // Byte validation follows WAL append; replay must also discard the bad batch.
            reopen_region(&engine, region_id, table_dir.clone(), true, options.clone()).await;
            assert_eq!(0, scan_num_rows(&engine, region_id).await, "{bulk}");
        }
        engine
            .handle_request(
                region_id,
                sparse_keys_request(region_id, bulk, [&key, &key]),
            )
            .await
            .unwrap();
        assert_eq!(2, scan_num_rows(&engine, region_id).await, "{bulk}");

        reopen_region(&engine, region_id, table_dir, true, options).await;
        assert_eq!(2, scan_num_rows(&engine, region_id).await, "{bulk}");
        engine.stop().await.unwrap();
    }
}

/// Adds the tag `name` with `column_id`, as an alter on the leader does.
fn add_tag(column_id: u32, name: &str) -> RegionAlterRequest {
    RegionAlterRequest {
        kind: AlterKind::AddColumns {
            columns: vec![AddColumn {
                column_metadata: ColumnMetadata {
                    column_schema: ColumnSchema::new(
                        name,
                        ConcreteDataType::string_datatype(),
                        true,
                    ),
                    semantic_type: SemanticType::Tag,
                    column_id,
                },
                location: Some(AddColumnLocation::First),
            }],
        },
    }
}

/// A follower that syncs a manifest adding a tag ranks the schema that manifest installs, so a
/// pre-encoded key carrying the new label is accepted without reopening the region.
#[tokio::test]
async fn test_synced_manifest_ranks_the_labels_it_installs() {
    for bulk in [false, true] {
        let mut env = TestEnv::new().await;
        let engine = env.create_engine(MitoConfig::default()).await;
        let region_id = RegionId::new(1, 1);
        // Two tags; `field_0` takes column 2 and `ts` takes 3, so the new tag takes 4.
        let create = with_reserved_sparse_prefix(
            CreateRequestBuilder::new()
                .tag_num(2)
                .insert_option("primary_key_encoding", "sparse")
                .insert_option("sst_format", "flat")
                .build(),
        );
        let table_dir = create.table_dir.clone();
        engine
            .handle_request(region_id, RegionRequest::Create(create))
            .await
            .unwrap();

        // The follower opens the region while it still has the old tags, and stays empty.
        let follower_engine = env.create_follower_engine(MitoConfig::default()).await;
        follower_engine
            .handle_request(
                region_id,
                RegionRequest::Open(RegionOpenRequest {
                    engine: String::new(),
                    table_dir,
                    path_type: PathType::Bare,
                    options: Default::default(),
                    // Ensure the region is not replayed from the WAL.
                    skip_wal_replay: true,
                    checkpoint: None,
                    requirements: Default::default(),
                }),
            )
            .await
            .unwrap();

        engine
            .handle_request(region_id, RegionRequest::Alter(add_tag(4, "tag_2")))
            .await
            .unwrap();
        let manifest_version = engine
            .get_region(region_id)
            .unwrap()
            .manifest_ctx
            .manifest_version()
            .await;
        follower_engine
            .sync_region(
                region_id,
                RegionManifestInfo::mito(manifest_version, 0, 0).into(),
            )
            .await
            .unwrap();
        follower_engine
            .set_region_role(region_id, RegionRole::Leader)
            .unwrap();

        let codec = SparsePrimaryKeyCodec::schemaless();
        // `tag_2` sorts after `tag_0` and `tag_1`, so the labels stay in label-name order.
        let key = sparse_key(&codec, 42, 7, &[(0, "a"), (1, "b"), (4, "c")]);
        follower_engine
            .handle_request(
                region_id,
                sparse_keys_request(region_id, bulk, [&key, &key]),
            )
            .await
            .unwrap();
        assert_eq!(
            2,
            scan_num_rows(&follower_engine, region_id).await,
            "{bulk}"
        );
    }
}

/// Adds the reserved `(__table_id, __tsid)` prefix that every sparse region starts its primary
/// key with.
fn with_reserved_sparse_prefix(mut request: RegionCreateRequest) -> RegionCreateRequest {
    let reserved = crate::test_util::sst_util::sst_region_metadata_with_encoding(
        store_api::codec::PrimaryKeyEncoding::Sparse,
    );
    request
        .column_metadatas
        .extend(reserved.column_metadatas.into_iter().take(2));
    request
        .primary_key
        .splice(0..0, reserved.primary_key.into_iter().take(2));
    request
}

/// Row and bulk inserts encode labels in primary-key order, which is not label-name order once the
/// primary key descends by name: `tag_2`, `tag_1`, `tag_0` as the exemplar table's inherited tags.
#[tokio::test]
async fn test_encoded_sparse_keys_accept_primary_key_order() {
    for bulk in [false, true] {
        let mut env = TestEnv::new().await;
        let engine = env.create_engine(MitoConfig::default()).await;
        let region_id = RegionId::new(1, 1);
        // Flat regions, like the schema an OTLP exemplar table inherits, are not rediscovered by
        // re-encoding labels, so they accept the primary-key order inserts write.
        let create = with_reserved_sparse_prefix(
            CreateRequestBuilder::new()
                .tag_num(3)
                .primary_key(vec![2, 1, 0])
                .insert_option("primary_key_encoding", "sparse")
                .insert_option("sst_format", "flat")
                .build(),
        );
        engine
            .handle_request(region_id, RegionRequest::Create(create))
            .await
            .unwrap();

        let codec = SparsePrimaryKeyCodec::schemaless();
        let primary_key_ordered = sparse_key(&codec, 42, 7, &[(2, "c"), (1, "b"), (0, "a")]);
        // `tag_1` sorts between the two labels it is written between, so no producer writes it.
        let neither_order = sparse_key(&codec, 42, 7, &[(1, "b"), (2, "c"), (0, "a")]);

        engine
            .handle_request(
                region_id,
                sparse_keys_request(
                    region_id,
                    bulk,
                    [&primary_key_ordered, &primary_key_ordered],
                ),
            )
            .await
            .unwrap();
        assert_eq!(2, scan_num_rows(&engine, region_id).await, "{bulk}");

        let error = engine
            .handle_request(
                region_id,
                sparse_keys_request(region_id, bulk, [&primary_key_ordered, &neither_order]),
            )
            .await
            .unwrap_err();
        assert_eq!(
            StatusCode::InvalidArguments,
            error.status_code(),
            "{bulk}: {error:?}"
        );
        engine.stop().await.unwrap();
    }
}

/// Asserts that a batch carrying `name_ordered` next to a `rejected` key is refused and leaves
/// the region at `rows_before` rows.
async fn assert_rejected_beside_name_order(
    engine: &MitoEngine,
    region_id: RegionId,
    bulk: bool,
    name_ordered: &[u8],
    rejected: &[&[u8]],
    rows_before: usize,
    when: &str,
) {
    for rejected in rejected {
        let error = engine
            .handle_request(
                region_id,
                sparse_keys_request(region_id, bulk, [name_ordered, rejected]),
            )
            .await
            .unwrap_err();
        assert_eq!(
            StatusCode::InvalidArguments,
            error.status_code(),
            "{when} {bulk}: {error:?}"
        );
        assert!(
            format!("{error:?}").contains("not in label-name order"),
            "{when} {bulk}: {error:?}"
        );
        assert_eq!(
            rows_before,
            scan_num_rows(engine, region_id).await,
            "{when} {bulk}"
        );
    }
}

/// Narthex samples are rediscovered by re-encoding their labels in name order, so even the
/// primary-key order that row and bulk inserts encode must be rejected there.
#[tokio::test]
async fn test_narthex_samples_reject_primary_key_order() {
    for bulk in [false, true] {
        let mut env = TestEnv::new().await;
        let engine = env.create_engine(MitoConfig::default()).await;
        let region_id = RegionId::new(1, 1);
        // The primary key descends by name, so the two orders disagree.
        let create = with_reserved_sparse_prefix(
            CreateRequestBuilder::new()
                .tag_num(3)
                .primary_key(vec![2, 1, 0])
                .insert_option("primary_key_encoding", "sparse")
                .insert_option("sst_format", "narthex")
                .build(),
        );
        let table_dir = create.table_dir.clone();
        let options = create.options.clone();
        engine
            .handle_request(region_id, RegionRequest::Create(create))
            .await
            .unwrap();

        let codec = SparsePrimaryKeyCodec::schemaless();
        let name_ordered = sparse_key(&codec, 42, 7, &[(0, "a"), (1, "b"), (2, "c")]);
        // What row and bulk inserts encode for this region.
        let primary_key_ordered = sparse_key(&codec, 42, 7, &[(2, "c"), (1, "b"), (0, "a")]);
        // `tag_1` sorts between the two labels it is written between: no producer writes it.
        let neither_order = sparse_key(&codec, 42, 7, &[(1, "b"), (2, "c"), (0, "a")]);
        let rejected = [primary_key_ordered.as_slice(), neither_order.as_slice()];

        assert_rejected_beside_name_order(
            &engine,
            region_id,
            bulk,
            &name_ordered,
            &rejected,
            0,
            "create",
        )
        .await;

        engine
            .handle_request(
                region_id,
                sparse_keys_request(region_id, bulk, [&name_ordered, &name_ordered]),
            )
            .await
            .unwrap();
        assert_eq!(2, scan_num_rows(&engine, region_id).await, "{bulk}");

        // Reopening rebuilds the memtable gate from the manifest, so the rejection must survive it.
        reopen_region(&engine, region_id, table_dir, true, options).await;
        assert_rejected_beside_name_order(
            &engine,
            region_id,
            bulk,
            &name_ordered,
            &rejected,
            2,
            "reopen",
        )
        .await;

        // A name-ordered key of another series is still accepted, and its rows are visible.
        let later = sparse_key(&codec, 42, 8, &[(0, "a"), (1, "b"), (2, "c")]);
        engine
            .handle_request(
                region_id,
                sparse_keys_request(region_id, bulk, [&later, &later]),
            )
            .await
            .unwrap();
        assert_eq!(4, scan_num_rows(&engine, region_id).await, "{bulk}");
        engine.stop().await.unwrap();
    }
}

/// Batches that do not match the region schema are rejected before they are
/// appended to the WAL, and the region keeps accepting writes.
#[tokio::test]
async fn test_bulk_insert_rejects_batches_not_matching_schema() {
    common_telemetry::init_default_ut_logging();
    let list = ListArray::from_iter_primitive::<Int64Type, _, _>(vec![
        Some(vec![Some(1)]),
        Some(vec![Some(2)]),
    ]);
    let rejected = vec![
        vec![
            tag(),
            field(),
            column("ts", Arc::new(Int64Array::from(vec![0, 1000]))),
        ],
        vec![
            tag(),
            field(),
            column(
                "ts",
                Arc::new(TimestampMillisecondArray::from(vec![Some(0), None])),
            ),
        ],
        vec![
            tag(),
            field(),
            column(
                "ts",
                Arc::new(TimestampMillisecondArray::from(vec![None, None])),
            ),
        ],
        vec![
            tag(),
            field(),
            column("ts", Arc::new(TimestampSecondArray::from(vec![0, 1]))),
        ],
        vec![tag(), field()],
        vec![field(), ts()],
        vec![
            column("tag_0", Arc::new(Int64Array::from(vec![1, 2]))),
            field(),
            ts(),
        ],
        vec![
            column(
                "__primary_key",
                Arc::new(Float64Array::from(vec![1.0, 2.0])),
            ),
            field(),
            ts(),
        ],
        vec![
            column(
                "__primary_key",
                Arc::new(BinaryArray::from(vec![None::<&[u8]>; 2])),
            ),
            field(),
            ts(),
        ],
        vec![
            tag(),
            column("field_0", Arc::new(StringArray::from(vec!["1", "2"]))),
            ts(),
        ],
        vec![tag(), column("field_0", Arc::new(list)), ts()],
        vec![
            tag(),
            column(
                "field_0",
                Arc::new(Float64Array::from(vec![Some(1.0), None])),
            ),
            ts(),
        ],
        vec![tag(), field(), field(), ts()],
        vec![
            tag(),
            field(),
            ts(),
            column("unknown", Arc::new(Int64Array::from(vec![1, 2]))),
        ],
    ];
    for (i, sst_format) in SST_FORMATS.into_iter().enumerate() {
        let mut env = TestEnv::new().await;
        let engine = env.create_engine(MitoConfig::default()).await;
        let region_id = RegionId::new(1, i as u32 + 1);
        let request = CreateRequestBuilder::new()
            .all_not_null(true)
            .insert_option("sst_format", sst_format)
            .build();
        let column_schemas = rows_schema(&request);
        let table_dir = request.table_dir.clone();
        let options = request.options.clone();
        engine
            .handle_request(region_id, RegionRequest::Create(request))
            .await
            .unwrap();

        for columns in &rejected {
            let err = engine
                .handle_request(region_id, bulk_request(region_id, columns.clone()))
                .await
                .unwrap_err();
            assert_eq!(
                StatusCode::InvalidArguments,
                err.status_code(),
                "{sst_format}: {err:?}"
            );
        }

        let put = RegionRequest::Put(RegionPutRequest {
            rows: Rows {
                schema: column_schemas,
                rows: build_rows(0, 3),
            },
            hint: None,
            skip_wal: false,
            partition_expr_version: None,
        });
        engine.handle_request(region_id, put).await.unwrap();
        // Reopening replays the WAL, which holds none of the rejected batches.
        reopen_region(&engine, region_id, table_dir, true, options).await;
        assert_eq!(3, scan_num_rows(&engine, region_id).await, "{sst_format}");
    }
}

/// Tags may use any string encoding, which the memtables convert.
#[tokio::test]
async fn test_bulk_insert_accepts_tag_encodings() {
    common_telemetry::init_default_ut_logging();
    let tags: [ArrayRef; 3] = [
        Arc::new(StringArray::from(vec!["a", "b"])),
        Arc::new(LargeStringArray::from(vec!["a", "b"])),
        Arc::new(StringViewArray::from(vec!["a", "b"])),
    ];
    for (i, sst_format) in SST_FORMATS.into_iter().enumerate() {
        let mut env = TestEnv::new().await;
        let engine = env.create_engine(MitoConfig::default()).await;
        for (j, tag) in tags.iter().enumerate() {
            let region_id = RegionId::new(i as u32 + 1, j as u32 + 1);
            let request = CreateRequestBuilder::new()
                .insert_option("sst_format", sst_format)
                .build();
            let table_dir = request.table_dir.clone();
            let options = request.options.clone();
            engine
                .handle_request(region_id, RegionRequest::Create(request))
                .await
                .unwrap();

            let columns = vec![column("tag_0", tag.clone()), field(), ts()];
            let response = engine
                .handle_request(region_id, bulk_request(region_id, columns))
                .await
                .unwrap();
            assert_eq!(2, response.affected_rows, "{sst_format}: {tag:?}");
            reopen_region(&engine, region_id, table_dir, true, options).await;
            assert_eq!(
                2,
                scan_num_rows(&engine, region_id).await,
                "{sst_format}: {tag:?}"
            );
        }
    }
}

/// The worker checks a batch again if the region schema changed after the
/// request was checked.
#[tokio::test]
async fn test_bulk_insert_rechecks_batch_after_schema_change() {
    common_telemetry::init_default_ut_logging();
    for (i, sst_format) in SST_FORMATS.into_iter().enumerate() {
        let mut env = TestEnv::new().await;
        let engine = env.create_engine(MitoConfig::default()).await;
        let region_id = RegionId::new(1, i as u32 + 1);
        let request = CreateRequestBuilder::new()
            .insert_option("sst_format", sst_format)
            .build();
        let table_dir = request.table_dir.clone();
        let options = request.options.clone();
        engine
            .handle_request(region_id, RegionRequest::Create(request))
            .await
            .unwrap();
        let metadata = engine.get_region(region_id).unwrap().metadata();

        // The batch matches the schema before `field_0` becomes a string.
        let alter = RegionAlterRequest {
            kind: AlterKind::ModifyColumnTypes {
                columns: vec![ModifyColumnType {
                    column_name: "field_0".to_string(),
                    target_type: ConcreteDataType::string_datatype(),
                }],
            },
        };
        engine
            .handle_request(region_id, RegionRequest::Alter(alter))
            .await
            .unwrap();
        let (request, receiver) = WorkerRequest::try_from_region_request(
            region_id,
            bulk_request(region_id, vec![tag(), field(), ts()]),
            Some(metadata),
        )
        .unwrap();
        engine
            .inner
            .workers
            .submit_to_worker(region_id, request)
            .await
            .unwrap();
        let err = receiver.await.unwrap().unwrap_err();
        assert_eq!(
            StatusCode::InvalidArguments,
            err.status_code(),
            "{sst_format}: {err:?}"
        );

        reopen_region(&engine, region_id, table_dir, true, options).await;
        assert_eq!(0, scan_num_rows(&engine, region_id).await, "{sst_format}");
    }
}

/// A batch that claims to match the current schema but misses a column still
/// gets the column filled.
#[tokio::test]
async fn test_bulk_insert_fills_columns_missing_from_aligned_batch() {
    common_telemetry::init_default_ut_logging();
    for (i, sst_format) in SST_FORMATS.into_iter().enumerate() {
        let mut env = TestEnv::new().await;
        let engine = env.create_engine(MitoConfig::default()).await;
        let region_id = RegionId::new(1, i as u32 + 1);
        let request = CreateRequestBuilder::new()
            .tag_num(2)
            .insert_option("sst_format", sst_format)
            .build();
        let table_dir = request.table_dir.clone();
        let options = request.options.clone();
        engine
            .handle_request(region_id, RegionRequest::Create(request))
            .await
            .unwrap();

        let mut request = bulk_insert(region_id, vec![tag(), ts()]);
        request.aligned_schema_version = Some(
            engine
                .get_region(region_id)
                .unwrap()
                .metadata()
                .schema_version,
        );
        let response = engine
            .handle_request(region_id, RegionRequest::BulkInserts(request))
            .await
            .unwrap();
        assert_eq!(2, response.affected_rows, "{sst_format}");
        reopen_region(&engine, region_id, table_dir, true, options).await;
        assert_eq!(2, scan_num_rows(&engine, region_id).await, "{sst_format}");
        let stream = engine
            .scan_to_stream(region_id, ScanRequest::default())
            .await
            .unwrap();
        let batches = RecordBatches::try_collect(stream).await.unwrap();
        for batch in batches.iter() {
            let tag = batch.column_by_name("tag_1").unwrap();
            assert_eq!(tag.null_count(), batch.num_rows());
        }
    }
}

#[tokio::test]
async fn test_bulk_insert_json2_physical_layout() {
    use datatypes::arrow::array::{NullArray, StructArray};
    use datatypes::arrow::datatypes::DataType;
    use datatypes::extension::json::{Json2ExtensionType, JsonMetadata};
    use datatypes::json::JsonSettings;
    use datatypes::types::json_type::JsonNativeType;

    for encoding in ["dense", "sparse"] {
        for layout in ["v2", "legacy", "missing"] {
            let mut env = TestEnv::new().await;
            let engine = env.create_engine(MitoConfig::default()).await;
            let region_id = RegionId::new(1, 1);
            let settings = JsonSettings::default();
            let mut request = CreateRequestBuilder::new()
                .field_datatype(ConcreteDataType::json2(JsonNativeType::Null))
                .insert_option("sst_format", "flat")
                .insert_option("primary_key_encoding", encoding)
                .build();
            if encoding == "sparse" {
                let reserved = crate::test_util::sst_util::sst_region_metadata_with_encoding(
                    store_api::codec::PrimaryKeyEncoding::Sparse,
                );
                request
                    .column_metadatas
                    .extend(reserved.column_metadatas.into_iter().take(2));
                request
                    .primary_key
                    .splice(0..0, reserved.primary_key.into_iter().take(2));
            }
            let key_columns = if encoding == "sparse" {
                let codec = mito_codec::row_converter::SparsePrimaryKeyCodec::schemaless();
                let keys: Vec<_> = (1..=2)
                    .map(|tsid| {
                        let mut key = Vec::new();
                        codec.encode_internal(42, tsid, &mut key).unwrap();
                        key
                    })
                    .collect();
                vec![
                    column(
                        "__primary_key",
                        Arc::new(BinaryArray::from_iter_values(&keys)),
                    ),
                    ts(),
                ]
            } else {
                vec![tag(), ts()]
            };
            let json_column = &mut request.column_metadatas[1].column_schema;
            json_column.with_extension_type(&Json2ExtensionType::new(Arc::new(JsonMetadata::new(
                settings.clone(),
            ))));
            let mut columns = key_columns.clone();
            if layout != "missing" {
                let (array, metadata) = if layout == "legacy" {
                    let array = Arc::new(StructArray::from(vec![(
                        Arc::new(Field::new("trace_id", DataType::Utf8, true)),
                        Arc::new(StringArray::from(vec!["abc", "def"])) as ArrayRef,
                    )])) as ArrayRef;
                    (array, JsonMetadata::new_v1(settings.clone()))
                } else {
                    let mut builder = json_column.create_mutable_vector(2);
                    for id in ["abc", "def"] {
                        let value = settings
                            .encode(serde_json::json!({"trace_id": id}))
                            .unwrap();
                        builder.try_push_value_ref(&value.as_value_ref()).unwrap();
                    }
                    (
                        builder.to_vector().to_arrow_array(),
                        JsonMetadata::new(settings.clone()),
                    )
                };
                let field = Field::new("field_0", array.data_type().clone(), true)
                    .with_extension_type(Json2ExtensionType::new(Arc::new(metadata)));
                columns.push((field, array));
            }
            let table_dir = request.table_dir.clone();
            let options = request.options.clone();
            engine
                .handle_request(region_id, RegionRequest::Create(request))
                .await
                .unwrap();
            if layout == "v2" {
                let malformed = Arc::new(StructArray::from(vec![(
                    Arc::new(Field::new(
                        datatypes::json::JSON2_REMAINDER_FIELD_NAME,
                        DataType::Int64,
                        true,
                    )),
                    Arc::new(Int64Array::from(vec![1, 2])) as ArrayRef,
                )])) as ArrayRef;
                for malformed in [
                    malformed,
                    Arc::new(StringArray::from(vec!["abc", "def"])) as ArrayRef,
                ] {
                    let malformed_field =
                        Field::new("field_0", malformed.data_type().clone(), true)
                            .with_extension_type(Json2ExtensionType::new(Arc::new(
                                JsonMetadata::new(settings.clone()),
                            )));
                    let error = engine
                        .handle_request(
                            region_id,
                            bulk_request(
                                region_id,
                                [key_columns.clone(), vec![(malformed_field, malformed)]].concat(),
                            ),
                        )
                        .await
                        .unwrap_err();
                    assert_eq!(error.status_code(), StatusCode::InvalidArguments);
                }
                let mut invalid_layout =
                    serde_json::to_value(JsonMetadata::new(settings.clone())).unwrap();
                invalid_layout["layout_version"] = serde_json::json!(3);
                let mut null_field = Field::new("field_0", DataType::Null, true)
                    .with_extension_type(Json2ExtensionType::new(Arc::new(JsonMetadata::new(
                        settings.clone(),
                    ))));
                null_field.metadata_mut().insert(
                    arrow_schema::extension::EXTENSION_TYPE_METADATA_KEY.to_string(),
                    invalid_layout.to_string(),
                );
                let error = engine
                    .handle_request(
                        region_id,
                        bulk_request(
                            region_id,
                            [
                                key_columns.clone(),
                                vec![(null_field, Arc::new(NullArray::new(2)) as ArrayRef)],
                            ]
                            .concat(),
                        ),
                    )
                    .await
                    .unwrap_err();
                assert_eq!(error.status_code(), StatusCode::InvalidArguments);
            }
            let response = engine
                .handle_request(region_id, bulk_request(region_id, columns))
                .await
                .unwrap();
            assert_eq!(response.affected_rows, 2);
            for phase in 0..3 {
                if phase == 1 {
                    reopen_region(&engine, region_id, table_dir.clone(), true, options.clone())
                        .await;
                } else if phase == 2 {
                    crate::test_util::flush_region(&engine, region_id, None).await;
                }
                let stream = engine
                    .scan_to_stream(region_id, ScanRequest::default())
                    .await
                    .unwrap();
                let batches = RecordBatches::try_collect(stream).await.unwrap();
                assert_eq!(batches.iter().map(|b| b.num_rows()).sum::<usize>(), 2);
                let printed = batches.pretty_print().unwrap();
                if layout != "missing" {
                    assert!(
                        printed.contains("abc") && printed.contains("def"),
                        "{encoding}/{layout}/{phase}: {printed}"
                    );
                } else {
                    for batch in batches.iter() {
                        assert_eq!(
                            batch.column_by_name("field_0").unwrap().null_count(),
                            batch.num_rows()
                        );
                    }
                }
            }
        }
    }
}
