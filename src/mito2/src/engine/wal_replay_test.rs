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

//! Tests for writes and WAL replay of column types that older releases accepted.

use std::collections::HashMap;
use std::time::Duration;

use api::region::RegionResponse;
use api::v1::helper::row;
use api::v1::value::ValueData;
use api::v1::{ColumnDataType, Rows, SemanticType, WriteHint};
use common_error::ext::{BoxedError, ErrorExt, WhateverResult};
use common_error::status_code::StatusCode;
use common_recordbatch::RecordBatches;
use datatypes::arrow::array::AsArray;
use datatypes::arrow::datatypes::DataType;
use datatypes::prelude::ConcreteDataType;
use datatypes::schema::ColumnSchema;
use store_api::region_engine::{RegionEngine, RegionRole};
use store_api::region_request::{
    AlterKind, PathType, RegionAlterRequest, RegionCompactRequest, RegionOpenRequest,
    RegionPutRequest, RegionRequest, SetRegionOption,
};
use store_api::storage::consts::PRIMARY_KEY_COLUMN_NAME;
use store_api::storage::{RegionId, ScanRequest};

use crate::config::MitoConfig;
use crate::engine::MitoEngine;
use crate::test_util::sst_util::new_sparse_primary_key;
use crate::test_util::{
    CreateRequestBuilder, TestEnv, flush_region, reopen_region, rows_schema,
    sparse_metric_create_request,
};

/// A sparse put whose decimal column carries an out-of-range precision, or whose native JSON
/// column holds a decimal (NULL value included), is refused before its WAL entry, so the region
/// worker keeps serving and a WAL replay only sees the valid put.
#[tokio::test]
async fn test_sparse_put_rejects_invalid_decimal_types() -> WhateverResult<()> {
    use api::v1::column_data_type_extension::TypeExt;
    use api::v1::{ColumnDataTypeExtension, JsonNativeTypeExtension, Row, Value};

    let mut env = TestEnv::new().await;
    let engine = env.create_engine(MitoConfig::default()).await;
    let region_id = RegionId::new(1024, 0);
    let mut request = sparse_metric_create_request("flat");
    let field = request
        .column_metadatas
        .iter_mut()
        .find(|c| c.semantic_type == SemanticType::Field)
        .unwrap();
    field.column_schema = ColumnSchema::new(
        field.column_schema.name.clone(),
        ConcreteDataType::decimal128_datatype(10, 2),
        true,
    );
    let field = field.column_schema.name.clone();
    let table_dir = request.table_dir.clone();
    engine
        .handle_request(region_id, RegionRequest::Create(request))
        .await?;
    let metadata = engine.get_region(region_id).unwrap().metadata();
    let key = new_sparse_primary_key(&["api"], &metadata, 42, 7);
    let put = |field_column: api::v1::ColumnSchema, field_value: Option<ValueData>, ts: i64| {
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
            field_column,
        ];
        let values = [
            Some(ValueData::BinaryValue(key.clone())),
            Some(ValueData::TimestampMillisecondValue(ts)),
            field_value,
        ]
        .into_iter()
        .map(|value_data| Value { value_data })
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
    let valid_decimal = decimal_column(&field, REGION_DECIMAL_PRECISION);
    let json_of_decimal = api::v1::ColumnSchema {
        datatype: ColumnDataType::Json as i32,
        datatype_extension: Some(ColumnDataTypeExtension {
            type_ext: Some(TypeExt::JsonNativeType(Box::new(JsonNativeTypeExtension {
                datatype: valid_decimal.datatype,
                datatype_extension: valid_decimal.datatype_extension.clone().map(Box::new),
            }))),
        }),
        ..valid_decimal.clone()
    };
    for (invalid_column, value, reason) in [
        (
            decimal_column(&field, INVALID_DECIMAL_PRECISION),
            decimal_value(),
            "Invalid decimal precision",
        ),
        (
            json_of_decimal,
            None,
            "Type Decimal(10, 2) at $ can't be held by a native JSON type",
        ),
    ] {
        let Err(error) = engine
            .handle_request(region_id, put(invalid_column, value, 1000))
            .await
        else {
            panic!("a put with an invalid decimal type must be refused");
        };
        assert_eq!(StatusCode::InvalidArguments, error.status_code(), "{error}");
        assert!(error.to_string().contains(reason), "{error}");
    }
    engine
        .handle_request(region_id, put(valid_decimal, decimal_value(), 2000))
        .await?;

    reopen_region(&engine, region_id, table_dir, true, HashMap::new()).await;
    let rows = RecordBatches::try_collect(
        engine
            .scan_to_stream(region_id, ScanRequest::default())
            .await?,
    )
    .await?;
    assert_eq!(1, rows.iter().map(|b| b.num_rows()).sum::<usize>());
    Ok(())
}

/// A decimal precision above the largest one Decimal128 supports (38).
const INVALID_DECIMAL_PRECISION: i32 = 65;

/// Releases before gRPC types were checked read a decimal precision with `as u8`, so a column of
/// `Decimal(266, 2)` was taken for the region's `Decimal(10, 2)` and the put reached the WAL.
const PRE_CHECK_TRUNCATED_PRECISION: i32 = 266;
/// The precision of the region's decimal field in the replay tests.
const REGION_DECIMAL_PRECISION: i32 = 10;
/// The unscaled decimal written by the replay tests, 123.45 as `Decimal(10, 2)`.
const UNSCALED_DECIMAL: i64 = 12345;

/// A WAL entry that an older release accepted with a decimal type extension it truncated
/// replays after the upgrade, on the dense and the sparse path, and keeps its value.
#[tokio::test]
async fn test_replay_wal_entry_with_truncated_decimal_type() -> WhateverResult<()> {
    for is_sparse in [false, true] {
        let (_env, engine, field, opened) = open_region_after_wal_entry(is_sparse, |field| {
            vec![(
                decimal_column(field, PRE_CHECK_TRUNCATED_PRECISION),
                decimal_value(),
            )]
        })
        .await?;
        opened?;
        assert_eq!(
            vec![Some(i128::from(UNSCALED_DECIMAL))],
            scan_decimals(&engine, &field).await?,
            "sparse: {is_sparse}"
        );
    }
    Ok(())
}

/// A replayed value that can't be decoded even with the region column's type fails the region
/// open with an error instead of panicking the region worker.
#[tokio::test]
async fn test_replay_wal_entry_with_undecodable_value() -> WhateverResult<()> {
    let (_env, _engine, field, opened) = open_region_after_wal_entry(false, |field| {
        vec![(
            decimal_column(field, PRE_CHECK_TRUNCATED_PRECISION),
            Some(ValueData::ListValue(api::v1::ListValue { items: vec![] })),
        )]
    })
    .await?;
    // The open error wraps the replay error, which `Debug` prints with its sources.
    let error = format!("{:?}", opened.unwrap_err());
    assert!(
        error.contains(&format!("invalid value in WAL column {field}")),
        "{error}"
    );
    Ok(())
}

/// Sparse puts weren't checked against the region schema, so a field column could claim a native
/// JSON type holding a decimal, which JSON can't represent. Its replay keeps the null value.
#[tokio::test]
async fn test_replay_sparse_wal_entry_with_json_of_decimal_type() -> WhateverResult<()> {
    use api::v1::column_data_type_extension::TypeExt;
    use api::v1::{ColumnDataTypeExtension, JsonNativeTypeExtension};

    let (_env, engine, field, opened) = open_region_after_wal_entry(true, |field| {
        let decimal = decimal_column(field, REGION_DECIMAL_PRECISION);
        let json_of_decimal = api::v1::ColumnSchema {
            datatype: ColumnDataType::Json as i32,
            datatype_extension: Some(ColumnDataTypeExtension {
                type_ext: Some(TypeExt::JsonNativeType(Box::new(JsonNativeTypeExtension {
                    datatype: decimal.datatype,
                    datatype_extension: decimal.datatype_extension.clone().map(Box::new),
                }))),
            }),
            ..decimal
        };
        vec![(json_of_decimal, None)]
    })
    .await?;
    opened?;
    assert_eq!(vec![None], scan_decimals(&engine, &field).await?);
    Ok(())
}

/// Sparse rows are read by column name, or by position when the region has a single field. A
/// replayed column the region doesn't have is ignored, and a single field is read whatever its
/// name, as before the upgrade.
#[tokio::test]
async fn test_replay_sparse_wal_entry_with_unknown_column_name() -> WhateverResult<()> {
    let (_env, engine, field, opened) = open_region_after_wal_entry(true, |field| {
        vec![
            (
                decimal_column(field, REGION_DECIMAL_PRECISION),
                decimal_value(),
            ),
            (
                decimal_column("extra_field", PRE_CHECK_TRUNCATED_PRECISION),
                decimal_value(),
            ),
        ]
    })
    .await?;
    opened?;
    assert_eq!(
        vec![Some(i128::from(UNSCALED_DECIMAL))],
        scan_decimals(&engine, &field).await?
    );

    let (_env, engine, field, opened) = open_region_after_wal_entry(true, |_| {
        vec![(
            decimal_column("renamed_field", PRE_CHECK_TRUNCATED_PRECISION),
            decimal_value(),
        )]
    })
    .await?;
    opened?;
    assert_eq!(
        vec![Some(i128::from(UNSCALED_DECIMAL))],
        scan_decimals(&engine, &field).await?
    );
    Ok(())
}

/// A `Decimal(precision, 2)` field column.
fn decimal_column(name: &str, precision: i32) -> api::v1::ColumnSchema {
    use api::v1::column_data_type_extension::TypeExt;
    use api::v1::{ColumnDataTypeExtension, DecimalTypeExtension};

    api::v1::ColumnSchema {
        column_name: name.to_string(),
        datatype: ColumnDataType::Decimal128 as i32,
        semantic_type: SemanticType::Field as i32,
        datatype_extension: Some(ColumnDataTypeExtension {
            type_ext: Some(TypeExt::DecimalType(DecimalTypeExtension {
                precision,
                scale: 2,
            })),
        }),
        ..Default::default()
    }
}

fn decimal_value() -> Option<ValueData> {
    Some(ValueData::Decimal128Value(api::v1::Decimal128 {
        hi: 0,
        lo: UNSCALED_DECIMAL,
    }))
}

/// Scans the region of the replay tests and returns the unscaled values of its decimal `field`.
async fn scan_decimals(
    engine: &crate::engine::MitoEngine,
    field: &str,
) -> WhateverResult<Vec<Option<i128>>> {
    use datatypes::arrow::datatypes::Decimal128Type;

    let batches = RecordBatches::try_collect(
        engine
            .scan_to_stream(RegionId::new(1024, 0), ScanRequest::default())
            .await?,
    )
    .await?;
    Ok(batches
        .iter()
        .flat_map(|batch| {
            let column = batch.column_by_name(field).unwrap();
            assert_eq!(
                &DataType::Decimal128(REGION_DECIMAL_PRECISION as u8, 2),
                column.data_type()
            );
            column
                .as_primitive::<Decimal128Type>()
                .iter()
                .collect::<Vec<_>>()
        })
        .collect())
}

/// Creates a region whose field is `Decimal(10, 2)` and writes one WAL entry directly, as an older
/// release could have written it: a row with the primary key, the time index and the columns that
/// `columns` returns for the field name. Then reopens the region with WAL replay. Returns the field
/// name and the result of the open.
async fn open_region_after_wal_entry(
    is_sparse: bool,
    columns: impl FnOnce(&str) -> Vec<(api::v1::ColumnSchema, Option<ValueData>)>,
) -> WhateverResult<(
    TestEnv,
    crate::engine::MitoEngine,
    String,
    Result<(), common_error::ext::BoxedError>,
)> {
    use api::v1::{Mutation, OpType, Row, Value, WalEntry};
    use store_api::logstore::provider::Provider;
    use store_api::region_request::{PathType, RegionCloseRequest};

    use crate::test_util::LogStoreImpl;
    use crate::wal::Wal;

    const REPLAY_TIMEOUT: Duration = Duration::from_secs(30);

    let mut env = TestEnv::new().await;
    let engine = env.create_engine(MitoConfig::default()).await;
    let region_id = RegionId::new(1024, 0);
    let mut request = if is_sparse {
        sparse_metric_create_request("flat")
    } else {
        CreateRequestBuilder::new().tag_num(1).field_num(1).build()
    };
    let field = request
        .column_metadatas
        .iter_mut()
        .find(|c| c.semantic_type == SemanticType::Field)
        .unwrap();
    field.column_schema = ColumnSchema::new(
        field.column_schema.name.clone(),
        ConcreteDataType::decimal128_datatype(REGION_DECIMAL_PRECISION as u8, 2),
        true,
    );
    let field = field.column_schema.name.clone();
    let table_dir = request.table_dir.clone();
    let options = request.options.clone();
    engine
        .handle_request(region_id, RegionRequest::Create(request))
        .await?;

    let (key_column, key_value, write_hint) = if is_sparse {
        let metadata = engine.get_region(region_id).unwrap().metadata();
        (
            api::v1::ColumnSchema {
                column_name: PRIMARY_KEY_COLUMN_NAME.into(),
                datatype: ColumnDataType::Binary as i32,
                semantic_type: SemanticType::Tag as i32,
                ..Default::default()
            },
            ValueData::BinaryValue(new_sparse_primary_key(&["api"], &metadata, 42, 7)),
            Some(WriteHint {
                primary_key_encoding: api::v1::PrimaryKeyEncoding::Sparse.into(),
            }),
        )
    } else {
        (
            api::v1::ColumnSchema {
                column_name: "tag_0".into(),
                datatype: ColumnDataType::String as i32,
                semantic_type: SemanticType::Tag as i32,
                ..Default::default()
            },
            ValueData::StringValue("a".into()),
            None,
        )
    };
    let (mut schema, mut values) = (
        vec![
            key_column,
            api::v1::ColumnSchema {
                column_name: "ts".into(),
                datatype: ColumnDataType::TimestampMillisecond as i32,
                semantic_type: SemanticType::Timestamp as i32,
                ..Default::default()
            },
        ],
        vec![
            Value {
                value_data: Some(key_value),
            },
            Value {
                value_data: Some(ValueData::TimestampMillisecondValue(1000)),
            },
        ],
    );
    for (column, value_data) in columns(&field) {
        schema.push(column);
        values.push(Value { value_data });
    }
    let entry = WalEntry {
        mutations: vec![Mutation {
            op_type: OpType::Put as i32,
            sequence: 1,
            rows: Some(Rows {
                schema,
                rows: vec![Row { values }],
            }),
            write_hint,
        }],
        bulk_entries: vec![],
    };
    let LogStoreImpl::RaftEngine(log_store) = env.get_log_store().unwrap() else {
        unreachable!()
    };
    let wal = Wal::new(log_store);
    let mut writer = wal.writer();
    writer.add_entry(
        region_id,
        1,
        &entry,
        &Provider::raft_engine_provider(region_id.as_u64()),
    )?;
    writer.write_to_wal().await?;

    engine
        .handle_request(
            region_id,
            RegionRequest::Close(RegionCloseRequest::default()),
        )
        .await?;
    let open = engine.handle_request(
        region_id,
        RegionRequest::Open(RegionOpenRequest {
            engine: String::new(),
            table_dir,
            options,
            skip_wal_replay: false,
            path_type: PathType::Bare,
            checkpoint: None,
            requirements: Default::default(),
        }),
    );
    let opened = tokio::time::timeout(REPLAY_TIMEOUT, open)
        .await
        .expect("WAL replay must finish")
        .map(|_| ());
    Ok((env, engine, field, opened))
}

/// Creates a region with a nanosecond time index and the default time window of one day. Returns
/// its table dir and the schema of its rows.
async fn create_nanosecond_region(
    engine: &MitoEngine,
    region_id: RegionId,
) -> (String, Vec<api::v1::ColumnSchema>) {
    let request = CreateRequestBuilder::new()
        .with_ts_type(ConcreteDataType::timestamp_nanosecond_datatype())
        .insert_option("compaction.type", "twcs")
        .build();
    let created = (request.table_dir.clone(), rows_schema(&request));
    engine
        .handle_request(region_id, RegionRequest::Create(request))
        .await
        .unwrap();
    created
}

fn put(schema: &[api::v1::ColumnSchema], rows: &[(&str, i64)]) -> RegionRequest {
    let rows = rows.iter().map(|(tag, ts)| {
        row(vec![
            ValueData::StringValue(tag.to_string()),
            ValueData::F64Value(1.0),
            ValueData::TimestampNanosecondValue(*ts),
        ])
    });
    RegionRequest::Put(RegionPutRequest {
        rows: Rows {
            schema: schema.to_vec(),
            rows: rows.collect(),
        },
        hint: None,
        skip_wal: false,
        partition_expr_version: None,
    })
}

async fn open_region(
    engine: &MitoEngine,
    region_id: RegionId,
    table_dir: String,
    options: HashMap<String, String>,
) -> Result<RegionResponse, BoxedError> {
    engine
        .handle_request(
            region_id,
            RegionRequest::Open(RegionOpenRequest {
                engine: String::new(),
                table_dir,
                path_type: PathType::Bare,
                options,
                skip_wal_replay: false,
                checkpoint: None,
                requirements: Default::default(),
            }),
        )
        .await
}

async fn stored_tags(engine: &MitoEngine, region_id: RegionId) -> Vec<String> {
    let stream = engine
        .scan_to_stream(region_id, ScanRequest::default())
        .await
        .unwrap();
    let batches = RecordBatches::try_collect(stream).await.unwrap();
    let mut tags = batches
        .iter()
        .flat_map(|batch| {
            let tags = batch.column_by_name("tag_0").unwrap();
            let tags = datatypes::arrow::compute::cast(tags, &DataType::Utf8).unwrap();
            tags.as_string::<i32>()
                .iter()
                .map(|tag| tag.unwrap().to_string())
                .collect::<Vec<_>>()
        })
        .collect::<Vec<_>>();
    tags.sort();
    tags
}

/// A replay must not lose an acknowledged row: the partition of this one fits in the time index
/// with the window it was written with, but not with the wider window the region reopens with.
#[tokio::test]
async fn test_replay_keeps_acknowledged_row_after_time_window_grows() {
    let mut env = TestEnv::new().await;
    let engine = env.create_engine(MitoConfig::default()).await;
    let region_id = RegionId::new(1, 1);
    let (table_dir, schema) = create_nanosecond_region(&engine, region_id).await;
    let acknowledged = engine
        .handle_request(region_id, put(&schema, &[("acked", 9223200000000000000)]))
        .await
        .unwrap();
    assert_eq!(1, acknowledged.affected_rows);
    assert_eq!(vec!["acked"], stored_tags(&engine, region_id).await);

    let time_window = ("compaction.twcs.time_window".to_string(), "7d".to_string());
    engine
        .handle_request(
            region_id,
            RegionRequest::Alter(RegionAlterRequest {
                kind: AlterKind::SetRegionOptions {
                    options: vec![SetRegionOption::Twsc(
                        time_window.0.clone(),
                        time_window.1.clone(),
                    )],
                },
            }),
        )
        .await
        .unwrap();
    let options = HashMap::from([
        ("compaction.type".to_string(), "twcs".to_string()),
        time_window,
    ]);
    let engine = env.reopen_engine(engine, MitoConfig::default()).await;
    open_region(&engine, region_id, table_dir, options)
        .await
        .unwrap();
    assert_eq!(vec!["acked"], stored_tags(&engine, region_id).await);
}

/// A time index filled from a default of the largest timestamp is refused before the WAL append
/// too.
#[tokio::test]
async fn test_largest_default_time_index_is_refused_before_wal() {
    use datatypes::schema::ColumnDefaultConstraint;

    let mut env = TestEnv::new().await;
    let engine = env.create_engine(MitoConfig::default()).await;
    let region_id = RegionId::new(1, 1);
    let mut request = CreateRequestBuilder::new()
        .with_ts_type(ConcreteDataType::timestamp_nanosecond_datatype())
        .build();
    let mut schema = rows_schema(&request);
    let time_index = request
        .column_metadatas
        .iter_mut()
        .find(|column| column.semantic_type == SemanticType::Timestamp)
        .unwrap();
    time_index.column_schema = time_index
        .column_schema
        .clone()
        .with_default_constraint(Some(ColumnDefaultConstraint::Value(
            datatypes::value::Value::Timestamp(common_time::Timestamp::new_nanosecond(i64::MAX)),
        )))
        .unwrap();
    engine
        .handle_request(region_id, RegionRequest::Create(request))
        .await
        .unwrap();

    schema.retain(|column| column.semantic_type != SemanticType::Timestamp as i32);
    let entry_id_before_refused = engine
        .find_region(region_id)
        .unwrap()
        .version_control
        .current()
        .last_entry_id;
    let error = engine
        .handle_request(
            region_id,
            RegionRequest::Put(RegionPutRequest {
                rows: Rows {
                    schema,
                    rows: vec![row(vec![
                        ValueData::StringValue("a".to_string()),
                        ValueData::F64Value(1.0),
                    ])],
                },
                hint: None,
                skip_wal: false,
                partition_expr_version: None,
            }),
        )
        .await
        .unwrap_err();
    assert_eq!(StatusCode::InvalidArguments, error.status_code());
    assert!(format!("{error:?}").contains("out of range"), "{error:?}");
    assert_eq!(
        entry_id_before_refused,
        engine
            .find_region(region_id)
            .unwrap()
            .version_control
            .current()
            .last_entry_id
    );
}

/// Rows are readable up to both ends of the time index, whose partitions are cut there. The
/// largest timestamp is refused before the WAL append, so a replay never meets it.
#[rstest::rstest]
#[tokio::test]
async fn test_rows_at_time_index_limits_survive_restart(#[values(false, true)] flat_format: bool) {
    let config = || MitoConfig {
        default_flat_format: flat_format,
        ..Default::default()
    };
    let mut env = TestEnv::new().await;
    let engine = env.create_engine(config()).await;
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
    let (table_dir, schema) = create_nanosecond_region(&engine, region_id).await;
    let rows = [
        ("min", i64::MIN),
        ("min+1", i64::MIN + 1),
        ("zero", 0),
        ("max-1", i64::MAX - 1),
    ];
    let written = engine
        .handle_request(region_id, put(&schema, &rows))
        .await
        .unwrap();
    assert_eq!(rows.len(), written.affected_rows);
    let last_entry_id = |engine: &MitoEngine| {
        let region = engine.find_region(region_id).unwrap();
        region.version_control.current().last_entry_id
    };
    let entry_id_before_refused = last_entry_id(&engine);
    for refused in [&[("max", i64::MAX)][..], &[("one", 1), ("max", i64::MAX)]] {
        let error = engine
            .handle_request(region_id, put(&schema, refused))
            .await
            .unwrap_err();
        assert_eq!(StatusCode::InvalidArguments, error.status_code());
        assert_eq!(
            entry_id_before_refused,
            last_entry_id(&engine),
            "a refused write reached the WAL: {error:?}"
        );
    }
    let expected = ["max-1", "min", "min+1", "zero"];
    assert_eq!(expected, stored_tags(&engine, region_id).await[..]);

    let engine = env.reopen_engine(engine, config()).await;
    let options = HashMap::from([("compaction.type".to_string(), "twcs".to_string())]);
    open_region(&engine, region_id, table_dir, options)
        .await
        .unwrap();
    assert_eq!(expected, stored_tags(&engine, region_id).await[..]);

    engine
        .set_region_role(region_id, RegionRole::Leader)
        .unwrap();
    flush_region(&engine, region_id, None).await;
    assert_eq!(expected, stored_tags(&engine, region_id).await[..]);
    // Overlaps the flushed rows, so the compaction merges them.
    engine
        .handle_request(region_id, put(&schema, &rows))
        .await
        .unwrap();
    flush_region(&engine, region_id, None).await;
    engine
        .handle_request(
            region_id,
            RegionRequest::Compact(RegionCompactRequest::default()),
        )
        .await
        .unwrap();
    assert_eq!(expected, stored_tags(&engine, region_id).await[..]);
}

/// A legacy `Datetime` time index of the largest value is refused before the WAL append, like
/// the timestamp types.
#[tokio::test]
async fn test_largest_datetime_time_index_is_refused_before_wal() {
    let mut env = TestEnv::new().await;
    let engine = env.create_engine(MitoConfig::default()).await;
    let region_id = RegionId::new(1, 1);
    let request = CreateRequestBuilder::new()
        .with_ts_type(ConcreteDataType::timestamp_microsecond_datatype())
        .build();
    let mut schema = rows_schema(&request);
    engine
        .handle_request(region_id, RegionRequest::Create(request))
        .await
        .unwrap();
    let time_index = schema
        .iter_mut()
        .find(|column| column.semantic_type == SemanticType::Timestamp as i32)
        .unwrap();
    time_index.datatype = ColumnDataType::Datetime as i32;
    let put = |ts: i64| {
        RegionRequest::Put(RegionPutRequest {
            rows: Rows {
                schema: schema.clone(),
                rows: vec![row(vec![
                    ValueData::StringValue(ts.to_string()),
                    ValueData::F64Value(1.0),
                    ValueData::DatetimeValue(ts),
                ])],
            },
            hint: None,
            skip_wal: false,
            partition_expr_version: None,
        })
    };
    engine.handle_request(region_id, put(1)).await.unwrap();
    let last_entry_id = || {
        engine
            .find_region(region_id)
            .unwrap()
            .version_control
            .current()
            .last_entry_id
    };
    let entry_id_before_refused = last_entry_id();
    let error = engine
        .handle_request(region_id, put(i64::MAX))
        .await
        .unwrap_err();
    assert_eq!(StatusCode::InvalidArguments, error.status_code());
    assert_eq!(entry_id_before_refused, last_entry_id(), "{error:?}");
    assert_eq!(vec!["1"], stored_tags(&engine, region_id).await);
}

/// An older release appended writes with the largest timestamp to the WAL before the memtable
/// refused them. Such an entry fails the open; with `skip_unapplicable_wal_entries` the replay
/// skips it and publishes its sequence.
#[tokio::test]
async fn test_replay_skips_wal_entry_with_largest_time_index() {
    use api::v1::{Mutation, OpType, WalEntry};
    use store_api::logstore::provider::Provider;

    use crate::test_util::{LogStoreImpl, reopen_skipping_unapplicable};
    use crate::wal::Wal;

    let mut env = TestEnv::new().await;
    let engine = env.create_engine(MitoConfig::default()).await;
    let region_id = RegionId::new(1, 1);
    let (table_dir, schema) = create_nanosecond_region(&engine, region_id).await;
    let options = HashMap::from([("compaction.type".to_string(), "twcs".to_string())]);
    engine
        .handle_request(region_id, put(&schema, &[("acked", 1)]))
        .await
        .unwrap();

    let version = engine
        .find_region(region_id)
        .unwrap()
        .version_control
        .current();
    let sequence = version.committed_sequence + 1;
    let RegionRequest::Put(refused) = put(&schema, &[("one", 2), ("max", i64::MAX)]) else {
        unreachable!()
    };
    let entry = WalEntry {
        mutations: vec![Mutation {
            op_type: OpType::Put as i32,
            sequence,
            rows: Some(refused.rows),
            write_hint: None,
        }],
        bulk_entries: vec![],
    };
    let LogStoreImpl::RaftEngine(log_store) = env.get_log_store().unwrap() else {
        unreachable!()
    };
    let wal = Wal::new(log_store);
    let mut writer = wal.writer();
    writer
        .add_entry(
            region_id,
            version.last_entry_id + 1,
            &entry,
            &Provider::raft_engine_provider(region_id.as_u64()),
        )
        .unwrap();
    writer.write_to_wal().await.unwrap();

    let engine = reopen_skipping_unapplicable(
        &mut env,
        engine,
        region_id,
        table_dir.clone(),
        options.clone(),
    )
    .await;
    let replayed = engine
        .find_region(region_id)
        .unwrap()
        .version_control
        .current();
    assert_eq!(
        (sequence + 1, version.last_entry_id + 1),
        (replayed.committed_sequence, replayed.last_entry_id)
    );
    assert_eq!(vec!["acked"], stored_tags(&engine, region_id).await);

    engine
        .handle_request(region_id, put(&schema, &[("after", 3)]))
        .await
        .unwrap();
    reopen_region(&engine, region_id, table_dir, true, options).await;
    assert_eq!(
        vec!["acked", "after"],
        stored_tags(&engine, region_id).await
    );
}
