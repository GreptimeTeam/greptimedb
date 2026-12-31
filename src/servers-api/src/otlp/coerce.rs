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

use api::v1::ColumnDataType;
use api::v1::value::ValueData;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TraceCoerceError {
    Unsupported,
}

// String -> numeric/boolean parses and may fail. The empty string and "-"
// coerce to null instead: instrumentations fill numeric attributes from absent
// headers this way (PSR-7 `getHeaderLine` returns ""), and rejecting the value
// would reject the whole span.

/// Signed -> unsigned pairs that let existing unsigned built-in columns accept
/// the signed types new tables use, without an `ALTER TABLE`. Shared by the
/// trace and log paths.
pub fn is_supported_signed_to_unsigned_coercion(
    request_type: ColumnDataType,
    target_type: ColumnDataType,
) -> bool {
    matches!(
        (request_type, target_type),
        (ColumnDataType::Int64, ColumnDataType::Uint64)
            | (ColumnDataType::Int32, ColumnDataType::Uint32)
    )
}

pub fn is_supported_trace_coercion(
    request_type: ColumnDataType,
    target_type: ColumnDataType,
) -> bool {
    matches!(
        (request_type, target_type),
        (ColumnDataType::Int64, ColumnDataType::Float64)
            | (ColumnDataType::Int64, ColumnDataType::String)
            | (ColumnDataType::Float64, ColumnDataType::String)
            | (ColumnDataType::Boolean, ColumnDataType::String)
            | (ColumnDataType::String, ColumnDataType::Int64)
            | (ColumnDataType::String, ColumnDataType::Float64)
            | (ColumnDataType::String, ColumnDataType::Boolean)
    ) || is_supported_signed_to_unsigned_coercion(request_type, target_type)
}

pub fn coerce_value_data(
    value: &Option<ValueData>,
    target: ColumnDataType,
    request_type: ColumnDataType,
) -> Result<Option<ValueData>, TraceCoerceError> {
    let Some(v) = value else {
        return Ok(None);
    };

    if let ValueData::StringValue(s) = v
        && matches!(s.as_str(), "" | "-")
        && is_supported_trace_coercion(request_type, target)
    {
        return Ok(None);
    }

    let Some(value) = coerce_non_null_value(target, request_type, v) else {
        return Err(TraceCoerceError::Unsupported);
    };
    Ok(Some(value))
}

pub fn coerce_non_null_value(
    target: ColumnDataType,
    request_type: ColumnDataType,
    value: &ValueData,
) -> Option<ValueData> {
    match (request_type, target, value) {
        (ColumnDataType::Int64, ColumnDataType::Float64, ValueData::I64Value(n)) => {
            Some(ValueData::F64Value(*n as f64))
        }
        (ColumnDataType::Int64, ColumnDataType::String, ValueData::I64Value(n)) => {
            Some(ValueData::StringValue(n.to_string()))
        }
        (ColumnDataType::Float64, ColumnDataType::String, ValueData::F64Value(n)) => {
            Some(ValueData::StringValue(n.to_string()))
        }
        (ColumnDataType::Boolean, ColumnDataType::String, ValueData::BoolValue(b)) => {
            Some(ValueData::StringValue(b.to_string()))
        }
        (ColumnDataType::String, ColumnDataType::Int64, ValueData::StringValue(s)) => {
            s.parse::<i64>().ok().map(ValueData::I64Value)
        }
        (ColumnDataType::String, ColumnDataType::Float64, ValueData::StringValue(s)) => {
            s.parse::<f64>().ok().map(ValueData::F64Value)
        }
        (ColumnDataType::String, ColumnDataType::Boolean, ValueData::StringValue(s)) => {
            s.parse::<bool>().ok().map(ValueData::BoolValue)
        }
        // Checked signed -> unsigned cast for built-in fields moving to signed
        // types (durations, counts are always non-negative). Negative values
        // are rejected instead of wrapping so the coercion stays lossless.
        (ColumnDataType::Int64, ColumnDataType::Uint64, ValueData::I64Value(n)) => {
            u64::try_from(*n).ok().map(ValueData::U64Value)
        }
        // Bit-preserving cast for the `trace_flags` bit field: high bits may
        // legitimately be set, and the bit pattern must survive the round-trip
        // into an existing UInt32 column unchanged.
        (ColumnDataType::Int32, ColumnDataType::Uint32, ValueData::I32Value(n)) => {
            Some(ValueData::U32Value(*n as u32))
        }
        _ => None,
    }
}

pub fn trace_value_datatype(value: &ValueData) -> Option<ColumnDataType> {
    match value {
        ValueData::StringValue(_) => Some(ColumnDataType::String),
        ValueData::BoolValue(_) => Some(ColumnDataType::Boolean),
        ValueData::I64Value(_) => Some(ColumnDataType::Int64),
        ValueData::F64Value(_) => Some(ColumnDataType::Float64),
        ValueData::BinaryValue(_) => Some(ColumnDataType::Binary),
        _ => None,
    }
}

/// Resolves the final datatype for a new trace column when there is no existing
/// table schema to override the request-local observations.
pub fn resolve_new_trace_column_type(
    observed_types: impl IntoIterator<Item = ColumnDataType>,
) -> Result<Option<ColumnDataType>, TraceCoerceError> {
    let mut observed = Vec::new();
    for datatype in observed_types {
        if !observed.contains(&datatype) {
            observed.push(datatype);
        }
    }

    if observed.is_empty() {
        return Ok(None);
    }
    if observed.len() == 1 {
        return Ok(observed.first().copied());
    }

    [
        ColumnDataType::Boolean,
        ColumnDataType::Int64,
        ColumnDataType::Float64,
        ColumnDataType::String,
    ]
    .into_iter()
    .find(|target| {
        observed.contains(target)
            && observed
                .iter()
                .all(|source| source == target || is_supported_trace_coercion(*source, *target))
    })
    .map(Some)
    .ok_or(TraceCoerceError::Unsupported)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_coerce_value_data() {
        use {ColumnDataType as C, TraceCoerceError as E, ValueData as V};

        let str_value = |s: &str| Some(V::StringValue(s.to_string()));
        // (request type, target type, value, coerced value, is_supported_trace_coercion)
        let cases = [
            (
                C::Int64,
                C::Float64,
                Some(V::I64Value(42)),
                Ok(Some(V::F64Value(42.0))),
                true,
            ),
            (
                C::String,
                C::Int64,
                str_value("123"),
                Ok(Some(V::I64Value(123))),
                true,
            ),
            (
                C::Int64,
                C::String,
                Some(V::I64Value(123)),
                Ok(str_value("123")),
                true,
            ),
            (
                C::String,
                C::Float64,
                str_value("1.5"),
                Ok(Some(V::F64Value(1.5))),
                true,
            ),
            (
                C::Float64,
                C::String,
                Some(V::F64Value(1.5)),
                Ok(str_value("1.5")),
                true,
            ),
            (
                C::String,
                C::Boolean,
                str_value("true"),
                Ok(Some(V::BoolValue(true))),
                true,
            ),
            (
                C::String,
                C::Boolean,
                str_value("false"),
                Ok(Some(V::BoolValue(false))),
                true,
            ),
            (
                C::Boolean,
                C::String,
                Some(V::BoolValue(true)),
                Ok(str_value("true")),
                true,
            ),
            (
                C::String,
                C::Int64,
                str_value("not_a_number"),
                Err(E::Unsupported),
                true,
            ),
            (
                C::Float64,
                C::Int64,
                Some(V::F64Value(1.5)),
                Err(E::Unsupported),
                false,
            ),
            (
                C::Binary,
                C::Json,
                Some(V::BinaryValue(vec![1])),
                Err(E::Unsupported),
                false,
            ),
            // Non-negative durations coerce losslessly into an existing UInt64
            // column, so built-in fields moving to signed keep accepting writes.
            (
                C::Int64,
                C::Uint64,
                Some(V::I64Value(123)),
                Ok(Some(V::U64Value(123))),
                true,
            ),
            // Negative values must not wrap into the unsigned column.
            (
                C::Int64,
                C::Uint64,
                Some(V::I64Value(-1)),
                Err(E::Unsupported),
                true,
            ),
            (
                C::Int32,
                C::Uint32,
                Some(V::I32Value(7)),
                Ok(Some(V::U32Value(7))),
                true,
            ),
            // Only the signed -> unsigned direction the no-ALTER transition needs;
            // the reverse would be lossy above the signed range.
            (
                C::Uint64,
                C::Int64,
                Some(V::U64Value(9)),
                Err(E::Unsupported),
                false,
            ),
            (C::Int64, C::Float64, None, Ok(None), true),
        ];
        for (request_type, target, value, expected, supported) in cases {
            assert_eq!(
                coerce_value_data(&value, target, request_type),
                expected,
                "{request_type:?} -> {target:?}: {value:?}"
            );
            assert_eq!(
                is_supported_trace_coercion(request_type, target),
                supported,
                "{request_type:?} -> {target:?}"
            );
        }
    }

    #[test]
    fn test_coerce_absent_value_strings_to_null() {
        for s in ["", "-"] {
            for target in [
                ColumnDataType::Int64,
                ColumnDataType::Float64,
                ColumnDataType::Boolean,
            ] {
                let result = coerce_value_data(
                    &Some(ValueData::StringValue(s.to_string())),
                    target,
                    ColumnDataType::String,
                );
                assert_eq!(result, Ok(None), "{s:?} to {target:?}");
            }
        }
    }

    #[test]
    fn test_trace_value_datatype() {
        assert_eq!(
            trace_value_datatype(&ValueData::StringValue("x".to_string())),
            Some(ColumnDataType::String)
        );
        assert_eq!(
            trace_value_datatype(&ValueData::BoolValue(true)),
            Some(ColumnDataType::Boolean)
        );
        assert_eq!(
            trace_value_datatype(&ValueData::I64Value(1)),
            Some(ColumnDataType::Int64)
        );
        assert_eq!(
            trace_value_datatype(&ValueData::F64Value(1.0)),
            Some(ColumnDataType::Float64)
        );
        assert_eq!(
            trace_value_datatype(&ValueData::BinaryValue(vec![1_u8])),
            Some(ColumnDataType::Binary)
        );
    }

    #[test]
    fn test_resolve_new_trace_column_type() {
        assert_eq!(
            resolve_new_trace_column_type([ColumnDataType::Int64]),
            Ok(Some(ColumnDataType::Int64))
        );
        assert_eq!(
            resolve_new_trace_column_type([ColumnDataType::String, ColumnDataType::Int64]),
            Ok(Some(ColumnDataType::Int64))
        );
        assert_eq!(
            resolve_new_trace_column_type([ColumnDataType::String, ColumnDataType::Float64]),
            Ok(Some(ColumnDataType::Float64))
        );
        assert_eq!(
            resolve_new_trace_column_type([ColumnDataType::String, ColumnDataType::Boolean]),
            Ok(Some(ColumnDataType::Boolean))
        );
        assert_eq!(
            resolve_new_trace_column_type([ColumnDataType::Int64, ColumnDataType::Float64]),
            Ok(Some(ColumnDataType::Float64))
        );
        assert_eq!(
            resolve_new_trace_column_type([
                ColumnDataType::String,
                ColumnDataType::Int64,
                ColumnDataType::Float64,
            ]),
            Ok(Some(ColumnDataType::Float64))
        );
        assert_eq!(
            resolve_new_trace_column_type([
                ColumnDataType::Float64,
                ColumnDataType::String,
                ColumnDataType::Int64,
            ]),
            Ok(Some(ColumnDataType::Float64))
        );
    }
}
