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

//! Fits the values of a `_bulk` document to the column types its table already has, the
//! way Elasticsearch coerces a value to the type of an existing field: `1` into a `double`
//! field, `"42"` into a `long` field. A value that does not fit fails its document alone.

use std::collections::HashMap;

use api::helper::ColumnDataTypeWrapper;
use api::v1::ColumnDataType;
use api::v1::value::ValueData;
use pipeline::ContextReq;
use serde_json::{Value, json};
use table::TableRef;

use crate::elasticsearch::ID_COLUMN;

/// The column types decided by earlier documents of the request, by table, for the tables
/// and columns that do not exist yet.
pub(super) type SeenTypes = HashMap<String, HashMap<String, ColumnDataType>>;

/// Converts the values of the document's rows to the types of the existing columns, or of
/// the same columns in earlier documents of the request. Returns the Elasticsearch error of
/// a value that cannot be converted; the document is then left unchanged.
pub(super) fn coerce_document(
    req: &mut ContextReq,
    tables: &HashMap<String, Option<TableRef>>,
    seen: &mut SeenTypes,
) -> Result<(), Value> {
    let mut inserts: Vec<_> = req.all_req_mut().collect();
    let mut schema_changes = Vec::new();
    let mut value_changes = Vec::new();
    let mut new_types = Vec::new();
    for (i, insert) in inserts.iter().enumerate() {
        let Some(rows) = &insert.rows else {
            continue;
        };
        let table = tables.get(&insert.table_name).and_then(Option::as_ref);
        for (c, column) in rows.schema.iter().enumerate() {
            let existing = table
                .and_then(|t| {
                    t.schema()
                        .column_schema_by_name(&column.column_name)
                        .cloned()
                })
                .map(|column| ColumnDataTypeWrapper::try_from(column.data_type).ok());
            let target = match existing {
                // A column type without a wire type is left to the insert to check.
                Some(None) => continue,
                Some(Some(wrapper)) => wrapper.datatype(),
                None => match seen
                    .get(&insert.table_name)
                    .and_then(|types| types.get(&column.column_name))
                {
                    Some(target) => *target,
                    None => {
                        new_types.push((
                            insert.table_name.clone(),
                            column.column_name.clone(),
                            column.datatype(),
                        ));
                        continue;
                    }
                },
            };
            if column.column_name == ID_COLUMN {
                // `_id` values are strings: "001" and "1" are different documents.
                if target != ColumnDataType::String {
                    return Err(json!({
                        "type": "document_parsing_exception",
                        "reason": format!(
                            "the [{ID_COLUMN}] column has type [{}], but document ids are strings",
                            target.as_str_name()
                        ),
                    }));
                }
                continue;
            }
            if !converts_to(target) {
                continue;
            }
            for (r, row) in rows.rows.iter().enumerate() {
                let Some(value) = row.values.get(c).and_then(|v| v.value_data.as_ref()) else {
                    continue;
                };
                match coerce_value(value, target) {
                    Some(None) => {}
                    Some(Some(converted)) => value_changes.push((i, r, c, converted)),
                    None => {
                        return Err(json!({
                            "type": "document_parsing_exception",
                            "reason": format!(
                                "failed to parse field [{}] of type [{}]. Preview of field's value: '{}'",
                                column.column_name,
                                target.as_str_name(),
                                preview(value)
                            ),
                        }));
                    }
                }
            }
            if column.datatype() != target {
                schema_changes.push((i, c, target));
            }
        }
    }

    for (i, c, target) in schema_changes {
        // SAFETY: only inserts with rows are planned.
        let column = &mut inserts[i].rows.as_mut().unwrap().schema[c];
        column.datatype = target as i32;
        column.datatype_extension = None;
    }
    for (i, r, c, converted) in value_changes {
        // SAFETY: only inserts with rows are planned.
        inserts[i].rows.as_mut().unwrap().rows[r].values[c].value_data = Some(converted);
    }
    for (table, column, datatype) in new_types {
        seen.entry(table)
            .or_default()
            .entry(column)
            .or_insert(datatype);
    }
    Ok(())
}

/// Whether [`coerce_value`] converts values to `target`; values for other types are left to
/// the insert to check.
fn converts_to(target: ColumnDataType) -> bool {
    use ColumnDataType as T;
    matches!(
        target,
        T::Int8
            | T::Int16
            | T::Int32
            | T::Int64
            | T::Uint8
            | T::Uint16
            | T::Uint32
            | T::Uint64
            | T::Float32
            | T::Float64
            | T::Boolean
            | T::String
            | T::TimestampSecond
            | T::TimestampMillisecond
            | T::TimestampMicrosecond
            | T::TimestampNanosecond
    )
}

/// `Some(None)` when the value already has the target type, `Some(Some(_))` with the
/// converted value, `None` when it cannot be converted.
fn coerce_value(value: &ValueData, target: ColumnDataType) -> Option<Option<ValueData>> {
    use ColumnDataType as T;
    use ValueData as V;

    let integer: Option<i128> = match value {
        V::I8Value(v) | V::I16Value(v) | V::I32Value(v) => Some(*v as i128),
        V::I64Value(v) => Some(*v as i128),
        V::U8Value(v) | V::U16Value(v) | V::U32Value(v) => Some(*v as i128),
        V::U64Value(v) => Some(*v as i128),
        V::StringValue(s) => s.trim().parse().ok(),
        _ => None,
    };
    let float: Option<f64> = match value {
        V::F32Value(v) => Some(*v as f64),
        V::F64Value(v) => Some(*v),
        V::StringValue(s) => s.trim().parse().ok(),
        _ => integer.map(|v| v as f64),
    };
    let timestamp_nanos: Option<i128> = match value {
        V::TimestampSecondValue(v) => Some(*v as i128 * 1_000_000_000),
        V::TimestampMillisecondValue(v) => Some(*v as i128 * 1_000_000),
        V::TimestampMicrosecondValue(v) => Some(*v as i128 * 1_000),
        V::TimestampNanosecondValue(v) => Some(*v as i128),
        _ => None,
    };
    let timestamp = |nanos_per_unit: i128| {
        timestamp_nanos.and_then(|nanos| i64::try_from(nanos.div_euclid(nanos_per_unit)).ok())
    };

    let converted = match (target, value) {
        (T::Int8, V::I8Value(_))
        | (T::Int16, V::I16Value(_))
        | (T::Int32, V::I32Value(_))
        | (T::Int64, V::I64Value(_))
        | (T::Uint8, V::U8Value(_))
        | (T::Uint16, V::U16Value(_))
        | (T::Uint32, V::U32Value(_))
        | (T::Uint64, V::U64Value(_))
        | (T::Float32, V::F32Value(_))
        | (T::Float64, V::F64Value(_))
        | (T::Boolean, V::BoolValue(_))
        | (T::String, V::StringValue(_))
        | (T::TimestampSecond, V::TimestampSecondValue(_))
        | (T::TimestampMillisecond, V::TimestampMillisecondValue(_))
        | (T::TimestampMicrosecond, V::TimestampMicrosecondValue(_))
        | (T::TimestampNanosecond, V::TimestampNanosecondValue(_)) => return Some(None),
        (T::Int8, _) => integer
            .and_then(|v| i8::try_from(v).ok())
            .map(|v| V::I8Value(v as i32)),
        (T::Int16, _) => integer
            .and_then(|v| i16::try_from(v).ok())
            .map(|v| V::I16Value(v as i32)),
        (T::Int32, _) => integer.and_then(|v| i32::try_from(v).ok()).map(V::I32Value),
        (T::Int64, _) => integer.and_then(|v| i64::try_from(v).ok()).map(V::I64Value),
        (T::Uint8, _) => integer
            .and_then(|v| u8::try_from(v).ok())
            .map(|v| V::U8Value(v as u32)),
        (T::Uint16, _) => integer
            .and_then(|v| u16::try_from(v).ok())
            .map(|v| V::U16Value(v as u32)),
        (T::Uint32, _) => integer.and_then(|v| u32::try_from(v).ok()).map(V::U32Value),
        (T::Uint64, _) => integer.and_then(|v| u64::try_from(v).ok()).map(V::U64Value),
        // Elasticsearch rejects numbers that overflow the field, such as 1e40 for a `float`.
        (T::Float32, _) => float
            .map(|v| v as f32)
            .filter(|v| v.is_finite())
            .map(V::F32Value),
        (T::Float64, _) => float.filter(|v| v.is_finite()).map(V::F64Value),
        (T::String, V::BoolValue(v)) => Some(V::StringValue(v.to_string())),
        (T::String, V::F32Value(v)) => Some(V::StringValue(v.to_string())),
        (T::String, V::F64Value(v)) => Some(V::StringValue(v.to_string())),
        (T::String, _) => integer.map(|v| V::StringValue(v.to_string())),
        (T::TimestampSecond, _) => timestamp(1_000_000_000).map(V::TimestampSecondValue),
        (T::TimestampMillisecond, _) => timestamp(1_000_000).map(V::TimestampMillisecondValue),
        (T::TimestampMicrosecond, _) => timestamp(1_000).map(V::TimestampMicrosecondValue),
        (T::TimestampNanosecond, _) => timestamp(1).map(V::TimestampNanosecondValue),
        (T::Boolean, _) => None,
        // Not reached: callers check `converts_to` first.
        _ => return Some(None),
    };
    converted.map(Some)
}

fn preview(value: &ValueData) -> String {
    match value {
        ValueData::StringValue(s) => s.clone(),
        ValueData::BoolValue(v) => v.to_string(),
        ValueData::I64Value(v) => v.to_string(),
        ValueData::U64Value(v) => v.to_string(),
        ValueData::F64Value(v) => v.to_string(),
        value => format!("{value:?}"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_coerce_value() {
        use ColumnDataType as T;
        use ValueData as V;

        for (value, target, expected) in [
            (V::I64Value(3), T::Float64, Some(Some(V::F64Value(3.0)))),
            (V::I64Value(3), T::Int32, Some(Some(V::I32Value(3)))),
            (V::I64Value(i64::MAX), T::Int32, None),
            (V::I64Value(-1), T::Uint64, None),
            (
                V::StringValue("42".into()),
                T::Int64,
                Some(Some(V::I64Value(42))),
            ),
            (V::StringValue("abc".into()), T::Int64, None),
            (V::F64Value(1.5), T::Int64, None),
            (
                V::I64Value(7),
                T::String,
                Some(Some(V::StringValue("7".into()))),
            ),
            (V::StringValue("x".into()), T::Boolean, None),
            (
                V::TimestampMillisecondValue(1_500),
                T::TimestampNanosecond,
                Some(Some(V::TimestampNanosecondValue(1_500_000_000))),
            ),
            (
                V::TimestampNanosecondValue(-1),
                T::TimestampMillisecond,
                Some(Some(V::TimestampMillisecondValue(-1))),
            ),
            (V::F64Value(1.0), T::Float64, Some(None)),
            (V::F64Value(1e40), T::Float32, None),
            (V::StringValue("1e999".into()), T::Float64, None),
        ] {
            assert_eq!(
                coerce_value(&value, target),
                expected,
                "{value:?} {target:?}"
            );
        }
    }
}
