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

//! Prometheus row-level helpers for converting proto `Rows` into Arrow
//! `RecordBatch`es and aligning / normalizing their schemas against
//! existing table schemas in the catalog.

use std::sync::Arc;

use api::helper::ColumnDataTypeWrapper;
use api::v1::value::ValueData;
use api::v1::{ColumnDataType, ColumnSchema, Rows, SemanticType};
use arrow::array::{
    ArrayRef, ArrowPrimitiveType, Float64Builder, PrimitiveBuilder, StringBuilder, new_null_array,
};
use arrow::datatypes::{
    DataType as ArrowDataType, TimestampMicrosecondType, TimestampMillisecondType,
    TimestampNanosecondType, TimestampSecondType,
};
use arrow::record_batch::RecordBatch;
use arrow_schema::TimeUnit;
use common_query::prelude::{greptime_timestamp, greptime_value};
use common_time::Timestamp;
use common_time::timestamp::TimeUnit as CommonTimeUnit;
use datatypes::data_type::DataType;
use datatypes::prelude::ConcreteDataType;
use datatypes::schema::Schema;
use snafu::{ResultExt, ensure};

use crate::batcher::logical_table::RecordBatchWithTsIdx;
use crate::error;
use crate::error::Result;

/// The first timestamp and value columns are reserved even when canonical
/// names override them. Reuse these indices only with the schema that supplied them.
#[derive(Clone, Copy)]
pub(crate) struct MetricColumns {
    timestamp: usize,
    value: usize,
}

/// Directly converts proto `Rows` into a `RecordBatch` aligned to the given
/// `target_schema`, handling Prometheus column renaming (timestamp/value),
/// reordering, type casting, and null-filling in a single pass.
pub(crate) fn rows_to_aligned_record_batch(
    rows: &Rows,
    target_schema: &Schema,
    columns: Option<MetricColumns>,
) -> Result<RecordBatchWithTsIdx> {
    let row_count = rows.rows.len();
    let column_count = rows.schema.len();

    for (idx, row) in rows.rows.iter().enumerate() {
        ensure!(
            row.values.len() == column_count,
            error::InternalSnafu {
                err_msg: format!(
                    "Column count mismatch in row {}, expected {}, got {}",
                    idx,
                    column_count,
                    row.values.len()
                )
            }
        );
    }

    let MetricColumns {
        timestamp: first_ts,
        value: first_value,
    } = match columns {
        Some(columns) => columns,
        None => metric_column_indices(target_schema)?,
    };
    let timestamp_index = target_schema
        .column_index_by_name(greptime_timestamp())
        .unwrap_or(first_ts);
    let value_index = target_schema
        .column_index_by_name(greptime_value())
        .unwrap_or(first_value);
    let arrow_schema = target_schema.arrow_schema();

    // Index by the catalog's column positions. No tag-name set or second
    // source-name hash table is needed, even for very wide sparse metrics.
    let mut sources = vec![None; arrow_schema.fields().len()];
    for (src_idx, col) in rows.schema.iter().enumerate() {
        let src_type = column_type(col)?;
        let index = match src_type {
            ArrowDataType::Float64 => value_index,
            ArrowDataType::Timestamp(_, _) => timestamp_index,
            ArrowDataType::Utf8 => {
                let Some(index) = target_schema.column_index_by_name(&col.column_name) else {
                    return error::LogicalTableChangedSnafu {
                        reason: format!("target schema is missing tag '{}'", col.column_name),
                    }
                    .fail();
                };
                ensure!(
                    ![first_ts, first_value, timestamp_index, value_index].contains(&index),
                    error::InvalidPromRemoteRequestSnafu {
                        msg: format!(
                            "label '{}' conflicts with a timestamp or value column",
                            col.column_name
                        ),
                    }
                );
                index
            }
            other => {
                return error::InvalidPromRemoteRequestSnafu {
                    msg: format!(
                        "Unexpected remote write batch field type {}, field name: {}",
                        other, col.column_name
                    ),
                }
                .fail();
            }
        };
        sources[index] = Some((src_idx, src_type));
    }

    let mut columns = Vec::with_capacity(sources.len());
    for (field, source) in arrow_schema.fields().iter().zip(sources) {
        if let Some((src_idx, src_type)) = source {
            let target_type = match (&src_type, field.data_type()) {
                (ArrowDataType::Timestamp(_, _), ArrowDataType::Timestamp(_, _)) => {
                    field.data_type().clone()
                }
                _ => src_type,
            };
            columns.push(build_arrow_array(
                rows,
                src_idx,
                &rows.schema[src_idx].column_name,
                target_type,
                row_count,
            )?);
        } else {
            columns.push(new_null_array(field.data_type(), row_count));
        }
    }
    let batch = RecordBatch::try_new(arrow_schema.clone(), columns).context(error::ArrowSnafu)?;
    RecordBatchWithTsIdx::try_new(batch, timestamp_index)
}

/// Identify tag columns in the proto `rows_schema` that are absent from the
/// target region schema, without building an intermediate `RecordBatch`.
pub(crate) fn identify_missing_columns_from_proto(
    rows_schema: &[ColumnSchema],
    target_schema: &Schema,
) -> Result<Vec<String>> {
    Ok(plan_metric_columns(rows_schema, target_schema)?.1)
}

/// Locates timestamp and value columns and lists missing string columns before DDL.
pub(crate) fn plan_metric_columns(
    rows_schema: &[ColumnSchema],
    target_schema: &Schema,
) -> Result<(MetricColumns, Vec<String>)> {
    let columns = metric_column_indices(target_schema)?;
    let mut missing = Vec::new();
    for col in rows_schema {
        if matches!(column_type(col)?, ArrowDataType::Utf8)
            && !target_schema.contains_column(&col.column_name)
        {
            missing.push(col.column_name.clone());
        }
    }
    Ok((columns, missing))
}

fn column_type(column: &ColumnSchema) -> Result<ArrowDataType> {
    if column.datatype_extension.is_none() && column.datatype == ColumnDataType::String as i32 {
        return Ok(ArrowDataType::Utf8);
    }
    let wrapper =
        ColumnDataTypeWrapper::try_new(column.datatype, column.datatype_extension.clone())?;
    Ok(ConcreteDataType::try_from(wrapper)?.as_arrow_type())
}

/// Builds a timestamp array of `T`'s unit from a proto column, appending
/// each value directly into the builder. Values already in the target unit
/// are appended without conversion (the unchanged-unit fast path); others
/// are converted via `Timestamp::convert_to`, flooring on narrowing.
fn build_timestamp_array<T: ArrowPrimitiveType<Native = i64>>(
    rows: &Rows,
    col_idx: usize,
    column_name: &str,
    row_count: usize,
    target_unit: CommonTimeUnit,
) -> Result<ArrayRef> {
    let mut builder = PrimitiveBuilder::<T>::with_capacity(row_count);
    for row in &rows.rows {
        let Some(value) = row.values[col_idx].value_data.as_ref() else {
            builder.append_null();
            continue;
        };
        let (source_unit, raw) = match value {
            ValueData::TimestampSecondValue(v) => (CommonTimeUnit::Second, *v),
            ValueData::TimestampMillisecondValue(v) => (CommonTimeUnit::Millisecond, *v),
            ValueData::DatetimeValue(v) | ValueData::TimestampMicrosecondValue(v) => {
                (CommonTimeUnit::Microsecond, *v)
            }
            ValueData::TimestampNanosecondValue(v) => (CommonTimeUnit::Nanosecond, *v),
            v => {
                return error::InvalidPromRemoteRequestSnafu {
                    msg: format!("Unexpected value: {:?}", v),
                }
                .fail();
            }
        };
        if source_unit == target_unit {
            builder.append_value(raw);
        } else {
            let timestamp = Timestamp::new(raw, source_unit);
            let Some(converted) = timestamp.convert_to(target_unit) else {
                return error::InvalidPromRemoteRequestSnafu {
                    msg: format!(
                        "Timestamp value in column '{column_name}' overflows when converting to unit {target_unit:?}"
                    ),
                }
                .fail();
            };
            builder.append_value(converted.value());
        }
    }
    Ok(Arc::new(builder.finish()) as ArrayRef)
}

/// Converts an arrow time unit to the common time unit.
fn arrow_time_unit(unit: TimeUnit) -> CommonTimeUnit {
    match unit {
        TimeUnit::Second => CommonTimeUnit::Second,
        TimeUnit::Millisecond => CommonTimeUnit::Millisecond,
        TimeUnit::Microsecond => CommonTimeUnit::Microsecond,
        TimeUnit::Nanosecond => CommonTimeUnit::Nanosecond,
    }
}

/// Build a `Vec<ColumnSchema>` suitable for creating a new Prometheus logical table
/// directly from the proto `rows.schema`, avoiding the round-trip through Arrow schema.
pub fn build_prom_create_table_schema_from_proto(
    rows_schema: &[ColumnSchema],
) -> Result<Vec<ColumnSchema>> {
    rows_schema
        .iter()
        .map(|col| {
            let datatype = api::v1::ColumnDataType::try_from(col.datatype).map_err(|_| {
                error::InvalidPromRemoteRequestSnafu {
                    msg: format!(
                        "Failed to build create table schema, column '{}' has unknown datatype {}",
                        col.column_name, col.datatype
                    ),
                }
                .build()
            })?;
            let semantic_type = if api::helper::timestamp_unit(datatype).is_some() {
                SemanticType::Timestamp
            } else if datatype == api::v1::ColumnDataType::Float64 {
                SemanticType::Field
            } else {
                // tag columns must be String type
                ensure!(datatype == api::v1::ColumnDataType::String, error::InvalidPromRemoteRequestSnafu{
                                        msg: format!(
                        "Failed to build create table schema, tag column '{}' must be String but got datatype {}",
                        col.column_name, col.datatype
                    )
                });
                SemanticType::Tag
            };

            Ok(ColumnSchema {
                column_name: col.column_name.clone(),
                datatype: col.datatype,
                semantic_type: semantic_type as i32,
                datatype_extension: col.datatype_extension.clone(),
                options: None,
            })
        })
        .collect()
}

/// The first matching fields are reserved even when canonical names later
/// override them. This keeps custom metric columns out of the tag namespace.
fn metric_column_indices(schema: &Schema) -> Result<MetricColumns> {
    let mut timestamp = None;
    let mut value = None;
    for (index, field) in schema.arrow_schema().fields().iter().enumerate() {
        if field.name() == greptime_timestamp() {
            timestamp.get_or_insert(index);
        } else if field.name() == greptime_value() {
            value.get_or_insert(index);
        } else if timestamp.is_none() && matches!(field.data_type(), ArrowDataType::Timestamp(_, _))
        {
            timestamp = Some(index);
        } else if value.is_none() && matches!(field.data_type(), ArrowDataType::Float64) {
            value = Some(index);
        }
        if let (Some(ts), Some(field)) = (timestamp, value) {
            return Ok(MetricColumns {
                timestamp: ts,
                value: field,
            });
        }
    }
    error::UnexpectedResultSnafu {
        reason: if timestamp.is_none() {
            "Failed to locate timestamp column in target schema"
        } else {
            "Failed to locate field column in target schema"
        },
    }
    .fail()
}

/// Build a single Arrow array for the given column index from proto `Rows`.
fn build_arrow_array(
    rows: &Rows,
    col_idx: usize,
    column_name: &String,
    column_data_type: arrow::datatypes::DataType,
    row_count: usize,
) -> Result<ArrayRef> {
    macro_rules! build_array {
        ($builder:expr, $( $pattern:pat => $value:expr ),+ $(,)?) => {{
            let mut builder = $builder;
            for row in &rows.rows {
                match row.values[col_idx].value_data.as_ref() {
                    $(Some($pattern) => builder.append_value($value),)+
                    Some(v) => {
                        return error::InvalidPromRemoteRequestSnafu {
                            msg: format!("Unexpected value: {:?}", v),
                        }
                        .fail();
                    }
                    None => builder.append_null(),
                }
            }
            Arc::new(builder.finish()) as ArrayRef
        }};
    }

    let array: ArrayRef = match column_data_type {
        arrow::datatypes::DataType::Float64 => {
            build_array!(Float64Builder::with_capacity(row_count), ValueData::F64Value(v) => *v)
        }
        arrow::datatypes::DataType::Utf8 => build_array!(
            StringBuilder::with_capacity(row_count, 0),
            ValueData::StringValue(v) => v
        ),
        arrow::datatypes::DataType::Timestamp(u, _) => {
            // Accept any timestamp encoding and append directly into the
            // target-unit builder — no intermediate column allocation.
            // Values already in the target unit (the common unchanged
            // millisecond case) are appended as-is; others are converted
            // first, flooring on narrowing (same semantics as
            // `Timestamp::convert_to` on the ordinary insert path).
            let target_unit = arrow_time_unit(u);
            match u {
                TimeUnit::Second => build_timestamp_array::<TimestampSecondType>(
                    rows,
                    col_idx,
                    column_name,
                    row_count,
                    target_unit,
                )?,
                TimeUnit::Millisecond => build_timestamp_array::<TimestampMillisecondType>(
                    rows,
                    col_idx,
                    column_name,
                    row_count,
                    target_unit,
                )?,
                TimeUnit::Microsecond => build_timestamp_array::<TimestampMicrosecondType>(
                    rows,
                    col_idx,
                    column_name,
                    row_count,
                    target_unit,
                )?,
                TimeUnit::Nanosecond => build_timestamp_array::<TimestampNanosecondType>(
                    rows,
                    col_idx,
                    column_name,
                    row_count,
                    target_unit,
                )?,
            }
        }
        ty => {
            return error::InvalidPromRemoteRequestSnafu {
                msg: format!(
                    "Unexpected column type {:?}, column name: {}",
                    ty, column_name
                ),
            }
            .fail();
        }
    };

    Ok(array)
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use api::v1::value::ValueData;
    use api::v1::{ColumnDataType, ColumnSchema, Row, Rows, SemanticType, Value};
    use arrow::array::{
        Array, Float64Array, StringArray, TimestampMicrosecondArray, TimestampMillisecondArray,
    };
    use arrow::datatypes::{DataType, Field, Schema as ArrowSchema, TimeUnit};
    use datatypes::schema::Schema;

    use super::{
        build_prom_create_table_schema_from_proto, identify_missing_columns_from_proto,
        plan_metric_columns, rows_to_aligned_record_batch,
    };

    #[test]
    fn test_rows_to_aligned_record_batch_converts_time_units() {
        // Microsecond-encoded rows aligned to a millisecond schema: narrowing
        // floors towards negative infinity (-1001us -> -2ms), matching
        // `Timestamp::convert_to` on the ordinary insert path.
        let rows = Rows {
            schema: vec![
                ColumnSchema {
                    column_name: "greptime_timestamp".to_string(),
                    datatype: ColumnDataType::TimestampMicrosecond as i32,
                    semantic_type: SemanticType::Timestamp as i32,
                    ..Default::default()
                },
                ColumnSchema {
                    column_name: "greptime_value".to_string(),
                    datatype: ColumnDataType::Float64 as i32,
                    semantic_type: SemanticType::Field as i32,
                    ..Default::default()
                },
            ],
            rows: vec![
                Row {
                    values: vec![
                        Value {
                            value_data: Some(ValueData::TimestampMicrosecondValue(1000)),
                        },
                        Value {
                            value_data: Some(ValueData::F64Value(1.0)),
                        },
                    ],
                },
                Row {
                    values: vec![
                        Value {
                            value_data: Some(ValueData::TimestampMicrosecondValue(-1001)),
                        },
                        Value {
                            value_data: Some(ValueData::F64Value(2.0)),
                        },
                    ],
                },
            ],
        };
        let target = Arc::new(ArrowSchema::new(vec![
            Field::new(
                "greptime_timestamp",
                DataType::Timestamp(TimeUnit::Millisecond, None),
                false,
            ),
            Field::new("greptime_value", DataType::Float64, true),
        ]));

        let (batch, _) =
            rows_to_aligned_record_batch(&rows, &Schema::try_from(target.clone()).unwrap(), None)
                .unwrap()
                .into_parts();
        let ts = batch
            .column(0)
            .as_any()
            .downcast_ref::<TimestampMillisecondArray>()
            .unwrap();
        assert_eq!(ts.value(0), 1);
        assert_eq!(ts.value(1), -2);

        // Millisecond-encoded rows aligned to a microsecond schema: widening
        // is lossless.
        let mut rows = Rows {
            schema: vec![rows.schema[0].clone(), rows.schema[1].clone()],
            rows: vec![Row {
                values: vec![
                    Value {
                        value_data: Some(ValueData::TimestampMillisecondValue(123)),
                    },
                    Value {
                        value_data: Some(ValueData::F64Value(4.0)),
                    },
                ],
            }],
        };
        rows.schema[0].datatype = ColumnDataType::TimestampMillisecond as i32;
        let target = Arc::new(ArrowSchema::new(vec![
            Field::new(
                "greptime_timestamp",
                DataType::Timestamp(TimeUnit::Microsecond, None),
                false,
            ),
            Field::new("greptime_value", DataType::Float64, true),
        ]));

        let (batch, _) =
            rows_to_aligned_record_batch(&rows, &Schema::try_from(target.clone()).unwrap(), None)
                .unwrap()
                .into_parts();
        let ts = batch
            .column(0)
            .as_any()
            .downcast_ref::<TimestampMicrosecondArray>()
            .unwrap();
        assert_eq!(ts.value(0), 123_000);
    }

    fn metric_rows() -> Rows {
        Rows {
            schema: vec![
                ColumnSchema {
                    column_name: "greptime_timestamp".to_string(),
                    datatype: ColumnDataType::TimestampMillisecond as i32,
                    semantic_type: SemanticType::Timestamp as i32,
                    ..Default::default()
                },
                ColumnSchema {
                    column_name: "host".to_string(),
                    datatype: ColumnDataType::String as i32,
                    semantic_type: SemanticType::Tag as i32,
                    ..Default::default()
                },
                ColumnSchema {
                    column_name: "greptime_value".to_string(),
                    datatype: ColumnDataType::Float64 as i32,
                    semantic_type: SemanticType::Field as i32,
                    ..Default::default()
                },
            ],
            rows: vec![
                Row {
                    values: vec![
                        Value {
                            value_data: Some(ValueData::TimestampMillisecondValue(1000)),
                        },
                        Value {
                            value_data: Some(ValueData::StringValue("h1".to_string())),
                        },
                        Value {
                            value_data: Some(ValueData::F64Value(42.0)),
                        },
                    ],
                },
                Row {
                    values: vec![
                        Value {
                            value_data: Some(ValueData::TimestampMillisecondValue(2000)),
                        },
                        Value {
                            value_data: Some(ValueData::StringValue("h2".to_string())),
                        },
                        Value {
                            value_data: Some(ValueData::F64Value(99.0)),
                        },
                    ],
                },
            ],
        }
    }

    #[test]
    fn test_rows_to_aligned_record_batch_renames_and_reorders() {
        let rows = metric_rows();
        // Target schema has renamed columns and different ordering.
        let target = Arc::new(ArrowSchema::new(vec![
            Field::new(
                "my_ts",
                DataType::Timestamp(TimeUnit::Millisecond, None),
                false,
            ),
            Field::new("host", DataType::Utf8, true),
            Field::new("my_value", DataType::Float64, true),
        ]));

        let aligned_batch =
            rows_to_aligned_record_batch(&rows, &Schema::try_from(target.clone()).unwrap(), None)
                .unwrap();
        let (batch, timestamp_index) = aligned_batch.into_parts();
        assert_eq!(0, timestamp_index);
        assert_eq!(batch.schema().as_ref(), target.as_ref());
        assert!(Arc::ptr_eq(&batch.schema(), &target));
        assert_eq!(2, batch.num_rows());
        assert_eq!(3, batch.num_columns());

        let ts = batch
            .column(0)
            .as_any()
            .downcast_ref::<TimestampMillisecondArray>()
            .unwrap();
        assert_eq!(ts.value(0), 1000);
        assert_eq!(ts.value(1), 2000);

        let hosts = batch
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!(hosts.value(0), "h1");
        assert_eq!(hosts.value(1), "h2");

        let values = batch
            .column(2)
            .as_any()
            .downcast_ref::<Float64Array>()
            .unwrap();
        assert_eq!(values.value(0), 42.0);
        assert_eq!(values.value(1), 99.0);
    }

    #[test]
    fn test_canonical_metric_columns_take_precedence_over_earlier_typed_fields() {
        use common_error::ext::{ErrorExt, RetryHint};

        let mut rows = metric_rows();
        let timestamp = DataType::Timestamp(TimeUnit::Millisecond, None);
        let target = Schema::try_from(ArrowSchema::new(vec![
            Field::new("ts", timestamp.clone(), true),
            Field::new("val", DataType::Float64, true),
            Field::new("host", DataType::Utf8, true),
            Field::new("greptime_timestamp", timestamp, false),
            Field::new("greptime_value", DataType::Float64, true),
        ]))
        .unwrap();
        let (planned, missing) = plan_metric_columns(&rows.schema, &target).unwrap();
        assert!(missing.is_empty());
        for columns in [Some(planned), None] {
            let (batch, index) = rows_to_aligned_record_batch(&rows, &target, columns)
                .unwrap()
                .into_parts();
            assert_eq!(3, index);
            assert_eq!(2, batch.column(0).null_count());
            assert_eq!(2, batch.column(1).null_count());
            assert_eq!(
                batch.column(3).as_ref(),
                &TimestampMillisecondArray::from(vec![1000, 2000]) as &dyn Array
            );
            assert_eq!(
                batch.column(4).as_ref(),
                &Float64Array::from(vec![42.0, 99.0]) as &dyn Array
            );
        }

        for name in ["ts", "val"] {
            rows.schema[1].column_name = name.into();
            for columns in [Some(planned), None] {
                let err = rows_to_aligned_record_batch(&rows, &target, columns).unwrap_err();
                assert_eq!(err.retry_hint(), RetryHint::NonRetryable);
                assert!(matches!(
                    err,
                    crate::error::Error::InvalidPromRemoteRequest { .. }
                ));
            }
        }
    }

    #[test]
    fn test_tag_conflicts_with_custom_timestamp_or_value() {
        use common_error::ext::{ErrorExt, RetryHint};

        let target = Arc::new(ArrowSchema::new(vec![
            Field::new(
                "ts",
                DataType::Timestamp(TimeUnit::Millisecond, None),
                false,
            ),
            Field::new("val", DataType::Float64, true),
        ]));
        let target = Schema::try_from(target).unwrap();
        for name in ["ts", "val"] {
            let rows = Rows {
                schema: vec![ColumnSchema {
                    column_name: name.into(),
                    datatype: ColumnDataType::String as i32,
                    semantic_type: SemanticType::Tag as i32,
                    ..Default::default()
                }],
                rows: vec![Row {
                    values: vec![Value {
                        value_data: Some(ValueData::StringValue("host".into())),
                    }],
                }],
            };
            assert!(
                identify_missing_columns_from_proto(&rows.schema, &target)
                    .unwrap()
                    .is_empty()
            );
            let err = rows_to_aligned_record_batch(&rows, &target, None).unwrap_err();
            assert_eq!(err.retry_hint(), RetryHint::NonRetryable);
            assert!(matches!(
                err,
                crate::error::Error::InvalidPromRemoteRequest { .. }
            ));
        }
    }

    #[test]
    fn test_rows_to_aligned_record_batch_fills_nulls() {
        let rows = Rows {
            schema: vec![
                ColumnSchema {
                    column_name: "greptime_timestamp".to_string(),
                    datatype: ColumnDataType::TimestampMillisecond as i32,
                    semantic_type: SemanticType::Timestamp as i32,
                    ..Default::default()
                },
                ColumnSchema {
                    column_name: "host".to_string(),
                    datatype: ColumnDataType::String as i32,
                    semantic_type: SemanticType::Tag as i32,
                    ..Default::default()
                },
                ColumnSchema {
                    column_name: "instance".to_string(),
                    datatype: ColumnDataType::String as i32,
                    semantic_type: SemanticType::Tag as i32,
                    ..Default::default()
                },
                ColumnSchema {
                    column_name: "greptime_value".to_string(),
                    datatype: ColumnDataType::Float64 as i32,
                    semantic_type: SemanticType::Field as i32,
                    ..Default::default()
                },
            ],
            rows: vec![Row {
                values: vec![
                    Value {
                        value_data: Some(ValueData::TimestampMillisecondValue(1000)),
                    },
                    Value {
                        value_data: Some(ValueData::StringValue("h1".to_string())),
                    },
                    Value {
                        value_data: Some(ValueData::StringValue("i1".to_string())),
                    },
                    Value {
                        value_data: Some(ValueData::F64Value(1.0)),
                    },
                ],
            }],
        };

        // A stale target must not silently discard the source tag "instance".
        let target = Arc::new(ArrowSchema::new(vec![
            Field::new(
                "my_ts",
                DataType::Timestamp(TimeUnit::Millisecond, None),
                false,
            ),
            Field::new("host", DataType::Utf8, true),
            Field::new("region", DataType::Utf8, true),
            Field::new("my_value", DataType::Float64, true),
        ]));

        assert!(matches!(
            rows_to_aligned_record_batch(&rows, &Schema::try_from(target.clone()).unwrap(), None),
            Err(crate::error::Error::LogicalTableChanged { .. })
        ));

        let mut fields = target.fields.to_vec();
        fields.push(Field::new("instance", DataType::Utf8, true).into());
        let target = Arc::new(ArrowSchema::new(fields));
        let aligned_batch =
            rows_to_aligned_record_batch(&rows, &Schema::try_from(target.clone()).unwrap(), None)
                .unwrap();
        let (batch, timestamp_index) = aligned_batch.into_parts();
        assert_eq!(0, timestamp_index);
        assert_eq!(batch.schema().as_ref(), target.as_ref());
        assert!(Arc::ptr_eq(&batch.schema(), &target));
        assert_eq!(1, batch.num_rows());
        assert_eq!(5, batch.num_columns());

        // "region" column should be null-filled.
        let region = batch
            .column(2)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert!(region.is_null(0));
    }

    #[test]
    fn test_identify_missing_columns_from_proto() {
        let rows_schema = vec![
            ColumnSchema {
                column_name: "greptime_timestamp".to_string(),
                datatype: ColumnDataType::TimestampMillisecond as i32,
                semantic_type: SemanticType::Timestamp as i32,
                ..Default::default()
            },
            ColumnSchema {
                column_name: "host".to_string(),
                datatype: ColumnDataType::String as i32,
                semantic_type: SemanticType::Tag as i32,
                ..Default::default()
            },
            ColumnSchema {
                column_name: "instance".to_string(),
                datatype: ColumnDataType::String as i32,
                semantic_type: SemanticType::Tag as i32,
                ..Default::default()
            },
            ColumnSchema {
                column_name: "greptime_value".to_string(),
                datatype: ColumnDataType::Float64 as i32,
                semantic_type: SemanticType::Field as i32,
                ..Default::default()
            },
        ];

        let target = Arc::new(ArrowSchema::new(vec![
            Field::new(
                "my_ts",
                DataType::Timestamp(TimeUnit::Millisecond, None),
                false,
            ),
            Field::new("host", DataType::Utf8, true),
            Field::new("my_value", DataType::Float64, true),
        ]));

        let missing =
            identify_missing_columns_from_proto(&rows_schema, &Schema::try_from(target).unwrap())
                .unwrap();
        assert_eq!(missing, vec!["instance".to_string()]);
    }

    #[test]
    fn test_build_prom_create_table_schema_from_proto() {
        // Input semantic types are deliberately wrong: the builder must derive
        // them from the datatype instead of copying them.
        let rows_schema = vec![
            ColumnSchema {
                column_name: "greptime_timestamp".to_string(),
                datatype: ColumnDataType::TimestampMillisecond as i32,
                semantic_type: SemanticType::Tag as i32,
                ..Default::default()
            },
            ColumnSchema {
                column_name: "job".to_string(),
                datatype: ColumnDataType::String as i32,
                semantic_type: SemanticType::Field as i32,
                ..Default::default()
            },
            ColumnSchema {
                column_name: "greptime_value".to_string(),
                datatype: ColumnDataType::Float64 as i32,
                semantic_type: SemanticType::Timestamp as i32,
                ..Default::default()
            },
        ];

        let schema = build_prom_create_table_schema_from_proto(&rows_schema).unwrap();
        assert_eq!(3, schema.len());

        assert_eq!("greptime_timestamp", schema[0].column_name);
        assert_eq!(SemanticType::Timestamp as i32, schema[0].semantic_type);
        assert_eq!(
            ColumnDataType::TimestampMillisecond as i32,
            schema[0].datatype
        );

        assert_eq!("job", schema[1].column_name);
        assert_eq!(SemanticType::Tag as i32, schema[1].semantic_type);
        assert_eq!(ColumnDataType::String as i32, schema[1].datatype);

        assert_eq!("greptime_value", schema[2].column_name);
        assert_eq!(SemanticType::Field as i32, schema[2].semantic_type);
        assert_eq!(ColumnDataType::Float64 as i32, schema[2].datatype);
    }
}
