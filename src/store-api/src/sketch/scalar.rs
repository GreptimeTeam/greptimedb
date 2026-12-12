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

use api::helper;
use api::v1::{self, region as pb};
use common_error::ext::BoxedError;
use common_time::duration::Duration;
use datatypes::types::Decimal128Type;
use datatypes::value::Value;

use crate::sketch::invalid;

type EncodedValue = (Option<v1::Value>, Option<pb::SketchTypedValue>);

pub(crate) fn encode_value(value: Value) -> Result<EncodedValue, BoxedError> {
    use pb::sketch_typed_value::{Decimal, Duration as PbDuration, Kind};
    let kind = match value {
        Value::Duration(d) => Kind::Duration(PbDuration {
            ticks: d.value(),
            unit: helper::to_pb_time_unit(d.unit()) as i32,
        }),
        Value::Decimal128(d) => Kind::Decimal(Decimal {
            value: Some(helper::convert_to_pb_decimal128(d)),
            r#type: Some(v1::DecimalTypeExtension {
                precision: d.precision().into(),
                scale: d.scale().into(),
            }),
        }),
        Value::List(_) | Value::Struct(_) | Value::Json(_) => {
            return Err(invalid("unsupported sketch scalar type"));
        }
        value => return Ok((Some(helper::to_grpc_value(value)), None)),
    };
    Ok((None, Some(pb::SketchTypedValue { kind: Some(kind) })))
}

pub(crate) fn decode_value(
    value: Option<v1::Value>,
    typed: Option<pb::SketchTypedValue>,
) -> Result<Value, BoxedError> {
    decode_optional_value(value, typed)?.ok_or_else(|| invalid("missing sketch scalar"))
}

pub(crate) fn decode_optional_value(
    value: Option<v1::Value>,
    typed: Option<pb::SketchTypedValue>,
) -> Result<Option<Value>, BoxedError> {
    use pb::sketch_typed_value::Kind;
    match (value, typed) {
        (None, None) => Ok(None),
        (Some(_), Some(_)) => Err(invalid("conflicting sketch scalar encodings")),
        (Some(value), None) => decode_plain_value(value).map(Some),
        (None, Some(typed)) => Ok(Some(
            match typed
                .kind
                .ok_or_else(|| invalid("missing typed sketch scalar"))?
            {
                Kind::Duration(d) => {
                    let unit = v1::TimeUnit::try_from(d.unit)
                        .map_err(|_| invalid("unknown duration unit"))?;
                    Value::Duration(Duration::new(d.ticks, helper::from_pb_time_unit(unit)))
                }
                Kind::Decimal(d) => {
                    let decimal = d.value.ok_or_else(|| invalid("missing sketch decimal"))?;
                    let ty = d.r#type.ok_or_else(|| invalid("missing decimal type"))?;
                    Decimal128Type::try_new(ty.precision, ty.scale)
                        .ok_or_else(|| invalid("invalid decimal precision or scale"))?;
                    let value = v1::Value {
                        value_data: Some(v1::value::ValueData::Decimal128Value(decimal)),
                    };
                    let ext = v1::ColumnDataTypeExtension {
                        type_ext: Some(v1::column_data_type_extension::TypeExt::DecimalType(ty)),
                    };
                    helper::pb_value_to_value_ref(&value, Some(&ext))
                        .map_err(BoxedError::new)?
                        .into()
                }
            },
        )),
    }
}

fn decode_plain_value(value: v1::Value) -> Result<Value, BoxedError> {
    use v1::value::ValueData;
    // A decimal in the plain carrier has no scale or precision; it must use SketchTypedValue.
    match value.value_data.as_ref() {
        Some(
            ValueData::ListValue(_)
            | ValueData::StructValue(_)
            | ValueData::Decimal128Value(_)
            | ValueData::JsonValue(_),
        ) => return Err(invalid("query value requires unsupported type extensions")),
        Some(ValueData::I8Value(v)) if i8::try_from(*v).is_err() => {
            return Err(invalid("i8 value out of range"));
        }
        Some(ValueData::I16Value(v)) if i16::try_from(*v).is_err() => {
            return Err(invalid("i16 value out of range"));
        }
        Some(ValueData::U8Value(v)) if u8::try_from(*v).is_err() => {
            return Err(invalid("u8 value out of range"));
        }
        Some(ValueData::U16Value(v)) if u16::try_from(*v).is_err() => {
            return Err(invalid("u16 value out of range"));
        }
        _ => {}
    }
    Ok(helper::pb_value_to_value_ref(&value, None)
        .map_err(BoxedError::new)?
        .into())
}

#[cfg(test)]
mod tests {
    use common_time::timestamp::TimeUnit;

    use super::*;

    #[test]
    fn typed_scalars_roundtrip_without_coercion() {
        let duration = Value::Duration(Duration::new(1, TimeUnit::Microsecond));
        let (plain, typed) = encode_value(duration.clone()).unwrap();
        assert!(plain.is_none());
        assert_eq!(decode_value(plain, typed).unwrap(), duration);

        let d = pb::sketch_typed_value::Decimal {
            value: Some(v1::Decimal128 { hi: -1, lo: -120 }),
            r#type: Some(v1::DecimalTypeExtension {
                precision: 18,
                scale: 7,
            }),
        };
        let typed = Some(pb::SketchTypedValue {
            kind: Some(pb::sketch_typed_value::Kind::Decimal(d)),
        });
        assert_eq!(
            encode_value(decode_value(None, typed).unwrap()).unwrap(),
            (None, typed)
        );
        assert!(decode_value(Some(v1::Value::default()), typed).is_err());
        assert!(
            decode_value(
                Some(v1::Value {
                    value_data: Some(v1::value::ValueData::U8Value(256))
                }),
                None
            )
            .is_err()
        );
    }
}
