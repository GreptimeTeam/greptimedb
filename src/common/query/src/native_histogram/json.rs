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

//! Lossless JSON strings for CSV and line-delimited JSON COPY.

use std::sync::Arc;

use datafusion_common::arrow::array::{
    Array, ArrayRef, AsArray, Float64Array, Int32Array, Int64Array, ListArray, StringArray,
    StringBuilder, StructArray, TimestampMillisecondArray, new_null_array,
};
use datafusion_common::arrow::buffer::NullBuffer;
use datafusion_common::arrow::datatypes::{
    ArrowPrimitiveType, DataType as ArrowDataType, Float64Type, Int32Type, Int64Type, Schema,
};
use datafusion_common::arrow::error::ArrowError;
use datafusion_common::arrow::record_batch::RecordBatch;
use datafusion_common::{DataFusionError, Result as DfResult};
use datafusion_physical_plan::SendableRecordBatchStream;
use datafusion_physical_plan::stream::RecordBatchStreamAdapter;
use futures_util::StreamExt;
use serde::{Deserialize, Deserializer, Serialize, Serializer};

use crate::native_histogram::{StoredHistogram, native_histogram_arrow_type};
use crate::prometheus::{
    PROMETHEUS_STALE_NAN_BITS, format_prometheus_float, is_prometheus_stale_nan,
};

#[derive(Clone, Copy)]
struct Float(f64);

impl Serialize for Float {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        if self.0.is_finite() {
            serializer.serialize_f64(self.0)
        } else if is_prometheus_stale_nan(self.0) {
            serializer.serialize_str("StaleNaN")
        } else {
            serializer.serialize_str(&format_prometheus_float(self.0))
        }
    }
}

impl<'de> Deserialize<'de> for Float {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        #[derive(Deserialize)]
        #[serde(untagged)]
        enum Number {
            Finite(f64),
            Token(String),
        }
        match Number::deserialize(deserializer)? {
            Number::Finite(n) => Ok(Self(n)),
            Number::Token(token) => match token.as_str() {
                "StaleNaN" => Ok(Self(f64::from_bits(PROMETHEUS_STALE_NAN_BITS))),
                "NaN" => Ok(Self(f64::NAN)),
                "Inf" | "+Inf" => Ok(Self(f64::INFINITY)),
                "-Inf" => Ok(Self(f64::NEG_INFINITY)),
                _ => Err(serde::de::Error::custom("invalid native histogram float")),
            },
        }
    }
}

pub(crate) mod float {
    use super::{Deserialize, Deserializer, Float, Serialize, Serializer};

    pub fn serialize<S: Serializer>(value: &f64, serializer: S) -> Result<S::Ok, S::Error> {
        Float(*value).serialize(serializer)
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<f64, D::Error> {
        Float::deserialize(d).map(|x| x.0)
    }
}

pub(crate) mod optional_float {
    use super::{Deserialize, Deserializer, Float, Serialize, Serializer};

    pub fn serialize<S: Serializer>(value: &Option<f64>, serializer: S) -> Result<S::Ok, S::Error> {
        value.map(Float).serialize(serializer)
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<Option<f64>, D::Error> {
        Ok(Option::<Float>::deserialize(d)?.map(|x| x.0))
    }
}

pub(crate) mod floats {
    use super::{Deserialize, Deserializer, Float, Serializer};

    pub fn serialize<S: Serializer>(values: &[f64], serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_seq(values.iter().copied().map(Float))
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<Vec<f64>, D::Error> {
        Ok(Vec::<Float>::deserialize(d)?
            .into_iter()
            .map(|x| x.0)
            .collect())
    }
}

/// Encodes each present histogram as one JSON object, preserving SQL nulls.
pub fn encode_native_histogram_array_to_json(array: &StructArray) -> DfResult<StringArray> {
    let mut strings = StringBuilder::new();
    for row in 0..array.len() {
        if array.is_null(row) {
            strings.append_null();
            continue;
        }
        let histogram = StoredHistogram::read(array, row)?;
        strings.append_value(serde_json::to_string(&histogram).map_err(invalid)?);
    }
    Ok(strings.finish())
}

fn invalid(error: impl std::fmt::Display) -> DataFusionError {
    ArrowError::ParseError(format!("invalid native histogram: {error}")).into()
}

/// Decodes JSON objects stored as strings. Only CSV treats an empty cell as null.
pub fn decode_native_histogram_json_array(
    array: &dyn Array,
    empty_str_is_null: bool,
) -> DfResult<ArrayRef> {
    let ty = native_histogram_arrow_type();
    let strings: Box<dyn Iterator<Item = Option<&str>> + '_> = match array.data_type() {
        ArrowDataType::Null => return Ok(new_null_array(&ty, array.len())),
        ArrowDataType::Utf8 => Box::new(array.as_string::<i32>().iter()),
        ArrowDataType::LargeUtf8 => Box::new(array.as_string::<i64>().iter()),
        ArrowDataType::Utf8View => Box::new(array.as_string_view().iter()),
        other => return Err(invalid(format!("expected a string, got {other}"))),
    };
    let rows = strings
        .map(|s| match s {
            None => Ok(None),
            Some("") if empty_str_is_null => Ok(None),
            Some(text) if text.trim_start().starts_with('{') => {
                let histogram: StoredHistogram = serde_json::from_str(text).map_err(invalid)?;
                histogram.validate().map_err(invalid)?;
                if !histogram.zero_threshold.is_finite() || histogram.zero_threshold < 0.0 {
                    return Err(invalid("zero_threshold must be finite and non-negative"));
                }
                Ok(Some(histogram))
            }
            Some(_) => Err(invalid("expected a JSON object")),
        })
        .collect::<DfResult<Vec<_>>>()?;
    let ArrowDataType::Struct(fields) = ty else {
        return Err(DataFusionError::Internal(
            "expected native histogram struct".into(),
        ));
    };
    fn list<T: ArrowPrimitiveType>(
        rows: &[Option<StoredHistogram>],
        values: fn(&StoredHistogram) -> &[T::Native],
    ) -> ArrayRef {
        Arc::new(ListArray::from_iter_primitive::<T, _, _>(rows.iter().map(
            |row| row.as_ref().map(|h| values(h).iter().copied().map(Some)),
        )))
    }

    let columns: Vec<ArrayRef> = vec![
        Arc::new(Int32Array::from_iter(
            rows.iter().map(|row| row.as_ref().map(|h| h.schema)),
        )),
        Arc::new(Float64Array::from_iter(
            rows.iter()
                .map(|row| row.as_ref().map(|h| h.zero_threshold)),
        )),
        Arc::new(Float64Array::from_iter(
            rows.iter().map(|row| row.as_ref().map(|h| h.sum)),
        )),
        Arc::new(Int32Array::from_iter(
            rows.iter().map(|row| row.as_ref().map(|h| h.reset_hint)),
        )),
        Arc::new(TimestampMillisecondArray::from_iter(
            rows.iter()
                .map(|row| row.as_ref().and_then(|h| h.start_timestamp)),
        )),
        list::<Float64Type>(&rows, |h| &h.custom_values),
        list::<Int32Type>(&rows, |h| &h.positive_span_offsets),
        list::<Int32Type>(&rows, |h| &h.positive_span_lengths),
        list::<Int32Type>(&rows, |h| &h.negative_span_offsets),
        list::<Int32Type>(&rows, |h| &h.negative_span_lengths),
        Arc::new(Int64Array::from_iter(
            rows.iter()
                .map(|row| row.as_ref().and_then(|h| h.count_i64)),
        )),
        Arc::new(Int64Array::from_iter(
            rows.iter()
                .map(|row| row.as_ref().and_then(|h| h.zero_count_i64)),
        )),
        list::<Int64Type>(&rows, |h| &h.positive_buckets_i64),
        list::<Int64Type>(&rows, |h| &h.negative_buckets_i64),
        Arc::new(Float64Array::from_iter(
            rows.iter()
                .map(|row| row.as_ref().and_then(|h| h.count_f64)),
        )),
        Arc::new(Float64Array::from_iter(
            rows.iter()
                .map(|row| row.as_ref().and_then(|h| h.zero_count_f64)),
        )),
        list::<Float64Type>(&rows, |h| &h.positive_buckets_f64),
        list::<Float64Type>(&rows, |h| &h.negative_buckets_f64),
    ];
    let validity = NullBuffer::from_iter(rows.iter().map(Option::is_some));
    let array = StructArray::try_new(fields, columns, Some(validity))?;
    Ok(Arc::new(array))
}

/// Converts native histogram columns to JSON strings for text writers.
pub fn encode_native_histogram_columns(
    stream: SendableRecordBatchStream,
) -> SendableRecordBatchStream {
    let schema = stream.schema();
    map_columns(stream, &schema, ArrowDataType::Utf8, |column| {
        let array = column
            .as_struct_opt()
            .ok_or_else(|| invalid("expected a struct"))?;
        Ok(Arc::new(encode_native_histogram_array_to_json(array)?))
    })
}

/// Restores histogram columns according to the projected destination schema.
pub fn decode_native_histogram_columns(
    stream: SendableRecordBatchStream,
    target: &Schema,
    empty_str_is_null: bool,
) -> SendableRecordBatchStream {
    map_columns(
        stream,
        target,
        native_histogram_arrow_type(),
        move |column| decode_native_histogram_json_array(column, empty_str_is_null),
    )
}

fn map_columns(
    stream: SendableRecordBatchStream,
    histogram_schema: &Schema,
    output_type: ArrowDataType,
    convert: impl Fn(&dyn Array) -> DfResult<ArrayRef> + Send + 'static,
) -> SendableRecordBatchStream {
    let input = stream.schema();
    let histogram = native_histogram_arrow_type();
    let indices = histogram_schema
        .fields()
        .iter()
        .zip(input.fields())
        .enumerate()
        .filter_map(|(idx, (target, source))| {
            (target.data_type() == &histogram && source.data_type() != &output_type).then_some(idx)
        })
        .collect::<Vec<_>>();
    if indices.is_empty() {
        return stream;
    }
    let mut fields = input.fields().to_vec();
    for &idx in &indices {
        fields[idx] = Arc::new(
            fields[idx]
                .as_ref()
                .clone()
                .with_data_type(output_type.clone()),
        );
    }
    let schema = Arc::new(Schema::new_with_metadata(fields, input.metadata().clone()));
    let output = schema.clone();
    let stream = stream.map(move |batch| {
        let batch = batch?;
        let mut columns = batch.columns().to_vec();
        for &idx in &indices {
            let column = columns.get_mut(idx).ok_or_else(|| {
                DataFusionError::Internal(format!("missing histogram column {idx}"))
            })?;
            *column = convert(column.as_ref())?;
        }
        Ok(RecordBatch::try_new(output.clone(), columns)?)
    });
    Box::pin(RecordBatchStreamAdapter::new(schema, stream))
}

#[cfg(test)]
mod tests {
    use datafusion_common::arrow::array::{LargeStringArray, NullArray, StringViewArray};
    use serde_json::json;

    use super::*;

    fn fixture() -> serde_json::Value {
        let count = (1i64 << 54) + 7;
        json!({
            "schema": 1, "zero_threshold": 0.001, "sum": "StaleNaN", "reset_hint": 2,
            "start_timestamp": 0, "custom_values": [],
            "positive_span_offsets": [0], "positive_span_lengths": [1],
            "negative_span_offsets": [], "negative_span_lengths": [],
            "count_i64": count, "zero_count_i64": 0,
            "positive_buckets_i64": [count], "negative_buckets_i64": [],
            "count_f64": null, "zero_count_f64": null,
            "positive_buckets_f64": [], "negative_buckets_f64": []
        })
    }

    #[test]
    fn preserves_counts_special_floats_and_timestamps() {
        let integer = fixture();
        let mut float = integer.clone();
        float["count_i64"] = json!(null);
        float["zero_count_i64"] = json!(null);
        float["positive_buckets_i64"] = json!([]);
        float["count_f64"] = json!(5.25);
        float["zero_count_f64"] = json!(0.25);
        float["positive_buckets_f64"] = json!([1.5]);
        float["negative_buckets_f64"] = json!([3.5]);
        float["negative_span_offsets"] = json!([-2]);
        float["negative_span_lengths"] = json!([1]);
        float["start_timestamp"] = json!(null);
        float["sum"] = json!("NaN");
        let mut custom = integer.clone();
        custom["schema"] = json!(-53);
        custom["zero_threshold"] = json!(0.0);
        custom["custom_values"] = json!(["-Inf", 0.12345678901234568]);
        custom["sum"] = json!("+Inf");
        custom["start_timestamp"] = json!(1234567890123i64);
        let values = [integer, float, custom];
        let strings =
            StringArray::from_iter(values.iter().map(|v| Some(v.to_string())).chain([None]));
        let decoded = decode_native_histogram_json_array(&strings, false).unwrap();
        assert_eq!(decoded.data_type(), &native_histogram_arrow_type());
        let array = decoded.as_struct();
        let sums = array
            .column_by_name("sum")
            .unwrap()
            .as_primitive::<Float64Type>();
        assert_eq!(sums.value(0).to_bits(), PROMETHEUS_STALE_NAN_BITS);
        assert!(sums.value(1).is_nan());
        assert_ne!(sums.value(1).to_bits(), PROMETHEUS_STALE_NAN_BITS);
        let encoded = encode_native_histogram_array_to_json(array).unwrap();
        assert!(encoded.is_null(3));
        for (i, expected) in values.iter().enumerate() {
            assert_eq!(
                &serde_json::from_str::<serde_json::Value>(encoded.value(i)).unwrap(),
                expected
            );
        }
    }

    #[test]
    fn null_empty_and_string_types() {
        let text = fixture().to_string();
        let arrays: Vec<ArrayRef> = vec![
            Arc::new(StringViewArray::from(vec![text.as_str()])),
            Arc::new(LargeStringArray::from(vec![text.as_str()])),
        ];
        for array in arrays {
            assert_eq!(
                decode_native_histogram_json_array(array.as_ref(), false)
                    .unwrap()
                    .null_count(),
                0
            );
        }
        let empty = StringArray::from(vec![Some(""), None]);
        assert_eq!(
            decode_native_histogram_json_array(&empty, true)
                .unwrap()
                .null_count(),
            2
        );
        assert!(decode_native_histogram_json_array(&empty, false).is_err());
        for len in [0, 2] {
            let array = decode_native_histogram_json_array(&NullArray::new(len), false).unwrap();
            assert_eq!(array.null_count(), len);
            assert_eq!(array.data_type(), &native_histogram_arrow_type());
        }
    }

    #[test]
    fn validates_zero_threshold_as_a_record_error() {
        let mut row = fixture();
        row["sum"] = json!(1.0);
        for threshold in [
            json!(-1.0),
            json!("NaN"),
            json!("StaleNaN"),
            json!("Inf"),
            json!("+Inf"),
            json!("-Inf"),
        ] {
            row["zero_threshold"] = threshold;
            let strings = StringArray::from(vec![row.to_string()]);
            assert!(matches!(
                decode_native_histogram_json_array(&strings, true),
                Err(DataFusionError::ArrowError(err, _))
                    if matches!(err.as_ref(), ArrowError::ParseError(msg) if msg.contains("zero_threshold"))
            ));
        }

        row["zero_threshold"] = json!(-0.0);
        let strings = StringArray::from(vec![row.to_string()]);
        decode_native_histogram_json_array(&strings, false).unwrap();
    }

    #[test]
    fn rejects_invalid_histograms_as_record_errors() {
        for (field, value) in [
            ("count_f64", json!(1.0)),
            ("schema", json!(53)),
            ("positive_span_offsets", json!([i32::MIN])),
            ("positive_buckets_i64", json!([-1])),
            ("sum", json!("bad")),
            ("sum", json!(null)),
            ("count_i64", json!(1.5)),
            ("typo", json!(true)),
        ] {
            let mut row = fixture();
            row[field] = value;
            let strings = StringArray::from(vec![row.to_string()]);
            assert!(
                matches!(
                    decode_native_histogram_json_array(&strings, true),
                    Err(DataFusionError::ArrowError(..))
                ),
                "{field}"
            );
        }
    }
}
