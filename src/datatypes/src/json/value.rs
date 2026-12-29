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

use std::collections::BTreeMap;
use std::fmt::{Display, Formatter};
use std::hash::{Hash, Hasher};
use std::sync::{Arc, OnceLock};

use num_traits::ToPrimitive;
use ordered_float::OrderedFloat;
use serde::{Deserialize, Serialize};
use serde_json::Number;
use snafu::{OptionExt, ensure};

use crate::Result;
use crate::data_type::ConcreteDataType;
use crate::error::{AlignJsonValueSnafu, InvalidJsonSnafu, InvalidJsonbSnafu};
use crate::types::json_type::{JsonNativeType, JsonNumberType, is_include};
use crate::types::{StructField, StructType};
use crate::value::{ListValue, StructValue, Value};

pub type JsonObjectVariant = BTreeMap<String, JsonVariant>;

/// Number in json, can be a positive integer, a negative integer, or a floating number.
/// Each of which is represented as `u64`, `i64` and `f64`.
///
/// This follows how `serde_json` designs number.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum JsonNumber {
    PosInt(u64),
    NegInt(i64),
    Float(OrderedFloat<f64>),
}

impl JsonNumber {
    pub(crate) fn as_u64(&self) -> Option<u64> {
        match self {
            JsonNumber::PosInt(n) => Some(*n),
            JsonNumber::NegInt(n) => (*n >= 0).then_some(*n as u64),
            _ => None,
        }
    }

    fn as_i64(&self) -> Option<i64> {
        match self {
            JsonNumber::PosInt(n) => (*n <= i64::MAX as u64).then_some(*n as i64),
            JsonNumber::NegInt(n) => Some(*n),
            _ => None,
        }
    }

    fn as_f64(&self) -> f64 {
        match self {
            JsonNumber::PosInt(n) => *n as f64,
            JsonNumber::NegInt(n) => *n as f64,
            JsonNumber::Float(n) => n.0,
        }
    }

    fn native_type(&self) -> JsonNativeType {
        match self {
            JsonNumber::PosInt(_) => JsonNativeType::u64(),
            JsonNumber::NegInt(_) => JsonNativeType::i64(),
            JsonNumber::Float(_) => JsonNativeType::f64(),
        }
    }
}

impl From<u64> for JsonNumber {
    fn from(i: u64) -> Self {
        Self::PosInt(i)
    }
}

impl From<i64> for JsonNumber {
    fn from(n: i64) -> Self {
        Self::NegInt(n)
    }
}

impl From<f64> for JsonNumber {
    fn from(i: f64) -> Self {
        Self::Float(i.into())
    }
}

impl From<Number> for JsonNumber {
    fn from(n: Number) -> Self {
        if let Some(i) = n.as_i64() {
            i.into()
        } else if let Some(i) = n.as_u64() {
            i.into()
        } else {
            n.as_f64().unwrap_or(f64::NAN).into()
        }
    }
}

impl Display for JsonNumber {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::PosInt(x) => write!(f, "{x}"),
            Self::NegInt(x) => write!(f, "{x}"),
            Self::Float(x) => write!(f, "{x}"),
        }
    }
}

/// Variants of json.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize, Default)]
pub enum JsonVariant {
    #[default]
    Null,
    Bool(bool),
    Number(JsonNumber),
    String(String),
    Array(Vec<JsonVariant>),
    Object(JsonObjectVariant),
    /// A special "variant" value of JSON, to represent a union result of conflict JSON type values.
    Variant(Vec<u8>),
}

impl JsonVariant {
    pub(crate) fn as_i64(&self) -> Option<i64> {
        match self {
            JsonVariant::Number(n) => n.as_i64(),
            _ => None,
        }
    }

    pub(crate) fn as_u64(&self) -> Option<u64> {
        match self {
            JsonVariant::Number(n) => n.as_u64(),
            _ => None,
        }
    }

    pub(crate) fn native_type(&self) -> JsonNativeType {
        match self {
            JsonVariant::Null => JsonNativeType::Null,
            JsonVariant::Bool(_) => JsonNativeType::Bool,
            JsonVariant::Number(n) => n.native_type(),
            JsonVariant::String(_) => JsonNativeType::String,
            JsonVariant::Array(array) => {
                json_array_native_type(array.iter().map(JsonVariant::native_type))
            }
            JsonVariant::Object(object) => {
                json_object_native_type(object.iter().map(|(k, v)| (k, v.native_type())))
            }
            JsonVariant::Variant(_) => JsonNativeType::Variant,
        }
    }

    /// Returns whether this value recursively contains an empty object.
    pub(crate) fn contains_empty_object(&self) -> bool {
        match self {
            JsonVariant::Array(array) => array.iter().any(JsonVariant::contains_empty_object),
            JsonVariant::Object(object) => {
                object.is_empty() || object.values().any(JsonVariant::contains_empty_object)
            }
            _ => false,
        }
    }

    fn as_ref(&self) -> JsonVariantRef<'_> {
        match self {
            JsonVariant::Null => JsonVariantRef::Null,
            JsonVariant::Bool(x) => (*x).into(),
            JsonVariant::Number(x) => match x {
                JsonNumber::PosInt(i) => (*i).into(),
                JsonNumber::NegInt(i) => (*i).into(),
                JsonNumber::Float(f) => (f.0).into(),
            },
            JsonVariant::String(x) => x.as_str().into(),
            JsonVariant::Array(array) => {
                JsonVariantRef::Array(array.iter().map(|x| x.as_ref()).collect())
            }
            JsonVariant::Object(object) => JsonVariantRef::Object(
                object
                    .iter()
                    .map(|(k, v)| (k.as_str(), v.as_ref()))
                    .collect(),
            ),
            JsonVariant::Variant(v) => JsonVariantRef::Variant(v),
        }
    }
}

impl From<()> for JsonVariant {
    fn from(_: ()) -> Self {
        Self::Null
    }
}

impl From<bool> for JsonVariant {
    fn from(v: bool) -> Self {
        Self::Bool(v)
    }
}

impl<T: Into<JsonNumber>> From<T> for JsonVariant {
    fn from(v: T) -> Self {
        Self::Number(v.into())
    }
}

impl From<&str> for JsonVariant {
    fn from(v: &str) -> Self {
        Self::String(v.to_string())
    }
}

impl From<String> for JsonVariant {
    fn from(v: String) -> Self {
        Self::String(v)
    }
}

impl<const N: usize, T: Into<JsonVariant>> From<[T; N]> for JsonVariant {
    fn from(vs: [T; N]) -> Self {
        Self::Array(vs.into_iter().map(|x| x.into()).collect())
    }
}

impl<K: Into<String>, V: Into<JsonVariant>, const N: usize> From<[(K, V); N]> for JsonVariant {
    fn from(vs: [(K, V); N]) -> Self {
        Self::Object(vs.into_iter().map(|(k, v)| (k.into(), v.into())).collect())
    }
}

impl From<serde_json::Value> for JsonVariant {
    fn from(v: serde_json::Value) -> Self {
        fn helper(v: serde_json::Value) -> JsonVariant {
            match v {
                serde_json::Value::Null => JsonVariant::Null,
                serde_json::Value::Bool(b) => b.into(),
                serde_json::Value::Number(n) => n.into(),
                serde_json::Value::String(s) => s.into(),
                serde_json::Value::Array(array) => {
                    JsonVariant::Array(array.into_iter().map(helper).collect())
                }
                serde_json::Value::Object(object) => {
                    JsonVariant::Object(object.into_iter().map(|(k, v)| (k, helper(v))).collect())
                }
            }
        }
        helper(v)
    }
}

impl From<BTreeMap<String, JsonVariant>> for JsonVariant {
    fn from(v: BTreeMap<String, JsonVariant>) -> Self {
        Self::Object(v)
    }
}

impl Display for JsonVariant {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Null => write!(f, "null"),
            Self::Bool(x) => write!(f, "{x}"),
            Self::Number(x) => write!(f, "{x}"),
            Self::String(x) => write!(f, "{x}"),
            Self::Array(array) => write!(
                f,
                "[{}]",
                array
                    .iter()
                    .map(|x| x.to_string())
                    .collect::<Vec<_>>()
                    .join(", ")
            ),
            Self::Object(object) => {
                write!(
                    f,
                    "{{ {} }}",
                    object
                        .iter()
                        .map(|(k, v)| format!("{k}: {v}"))
                        .collect::<Vec<_>>()
                        .join(", ")
                )
            }
            Self::Variant(x) => match decode_json_variant(x) {
                Ok(v) => write!(f, "{v}"),
                Err(_) => write!(f, "{x:?}"),
            },
        }
    }
}

/// Represents any valid JSON value.
#[derive(Debug, Eq, Serialize, Deserialize)]
pub struct JsonValue {
    #[serde(skip)]
    json_type: OnceLock<Arc<JsonNativeType>>,
    json_variant: JsonVariant,
}

impl JsonValue {
    pub fn null() -> Self {
        ().into()
    }

    pub(crate) fn new(json_variant: JsonVariant) -> Self {
        Self {
            json_type: OnceLock::new(),
            json_variant,
        }
    }

    pub(crate) fn data_type(&self) -> ConcreteDataType {
        ConcreteDataType::json2(self.json_type().clone())
    }

    pub(crate) fn json_type(&self) -> &JsonNativeType {
        self.json_type
            .get_or_init(|| Arc::new(self.json_variant.native_type()))
            .as_ref()
    }

    pub(crate) fn is_null(&self) -> bool {
        matches!(self.json_variant, JsonVariant::Null)
    }

    /// Check if this JSON value is an empty object.
    pub fn is_empty_object(&self) -> bool {
        match &self.json_variant {
            JsonVariant::Object(object) => object.is_empty(),
            _ => false,
        }
    }

    pub(crate) fn as_i64(&self) -> Option<i64> {
        self.json_variant.as_i64()
    }

    pub(crate) fn as_u64(&self) -> Option<u64> {
        self.json_variant.as_u64()
    }

    pub(crate) fn as_f64_lossy(&self) -> Option<f64> {
        match self.json_variant {
            JsonVariant::Number(n) => Some(match n {
                JsonNumber::PosInt(i) => i as f64,
                JsonNumber::NegInt(i) => i as f64,
                JsonNumber::Float(f) => f.0,
            }),
            _ => None,
        }
    }

    pub(crate) fn as_bool(&self) -> Option<bool> {
        match self.json_variant {
            JsonVariant::Bool(b) => Some(b),
            _ => None,
        }
    }

    pub fn as_ref(&self) -> JsonValueRef<'_> {
        JsonValueRef {
            json_type: OnceLock::new(),
            json_variant: self.json_variant.as_ref(),
        }
    }

    pub fn into_variant(self) -> JsonVariant {
        self.json_variant
    }

    /// Borrows the JSON representation without constructing a tree of value references.
    pub fn variant(&self) -> &JsonVariant {
        &self.json_variant
    }

    pub(crate) fn into_value(self) -> Value {
        fn helper(v: JsonVariant) -> Value {
            match v {
                JsonVariant::Null => Value::Null,
                JsonVariant::Bool(x) => Value::Boolean(x),
                JsonVariant::Number(x) => match x {
                    JsonNumber::PosInt(i) => Value::UInt64(i),
                    JsonNumber::NegInt(i) => Value::Int64(i),
                    JsonNumber::Float(f) => Value::Float64(f),
                },
                JsonVariant::String(x) => Value::String(x.into()),
                JsonVariant::Array(array) => {
                    let values = array.into_iter().map(helper).collect::<Vec<_>>();
                    debug_assert!(
                        values
                            .windows(2)
                            .all(|w| w[0].data_type() == w[1].data_type())
                    );
                    let item_type = values
                        .first()
                        .map(|x| x.data_type())
                        .unwrap_or_else(ConcreteDataType::null_datatype);
                    Value::List(ListValue::new(values, Arc::new(item_type)))
                }
                JsonVariant::Object(object) => {
                    let mut fields = Vec::with_capacity(object.len());
                    let mut items = Vec::with_capacity(object.len());
                    for (k, v) in object {
                        let v = helper(v);
                        fields.push(StructField::new(k, v.data_type(), true));
                        items.push(v);
                    }
                    Value::Struct(StructValue::new(items, StructType::new(Arc::new(fields))))
                }
                JsonVariant::Variant(x) => Value::Binary(x.into()),
            }
        }
        helper(self.json_variant)
    }

    /// Recursively aligns this JSON value to `expected` in place. This is to make JSON values fill
    /// into a [StructArray], which requires a unified static datatype.
    ///
    /// Alignment follows these rules:
    /// - `Null` aligns to any type, and any value aligns to `Null` as `Null`.
    /// - Numbers are converted only within compatible number categories.
    /// - Arrays align each element recursively to the expected item type.
    /// - Objects require `expected` to have all fields from the current value.
    /// - `Variant` preserves the original JSON payload as serialized bytes.
    ///
    /// Returns an error if the value cannot be aligned without losing existing object fields or
    /// when a scalar type conversion is incompatible.
    pub(crate) fn try_align(&mut self, expected: &JsonNativeType) -> Result<()> {
        self.try_align_with_encoder(expected, encode_json_variant)
    }

    pub(crate) fn try_align_json2(&mut self, expected: &JsonNativeType) -> Result<()> {
        self.try_align_with_encoder(expected, encode_json2_variant)
    }

    fn try_align_with_encoder(
        &mut self,
        expected: &JsonNativeType,
        encode: fn(JsonVariant) -> Result<Vec<u8>>,
    ) -> Result<()> {
        if is_include(expected, self.json_type()) && !self.json_variant.contains_empty_object() {
            return Ok(());
        }

        fn helper(
            value: JsonVariant,
            expected: &JsonNativeType,
            encode: fn(JsonVariant) -> Result<Vec<u8>>,
        ) -> Result<JsonVariant> {
            Ok(match (value, expected) {
                (JsonVariant::Null, _) | (_, JsonNativeType::Null) => JsonVariant::Null,
                (JsonVariant::Bool(v), JsonNativeType::Bool) => JsonVariant::Bool(v),
                (JsonVariant::Number(v), JsonNativeType::Number(n)) => {
                    return match n {
                        JsonNumberType::U64 => v
                            .as_u64()
                            .map(|x| JsonVariant::Number(JsonNumber::PosInt(x))),
                        JsonNumberType::I64 => v
                            .as_i64()
                            .map(|x| JsonVariant::Number(JsonNumber::NegInt(x))),
                        JsonNumberType::F64 => {
                            Some(JsonVariant::Number(JsonNumber::Float(v.as_f64().into())))
                        }
                    }
                    .with_context(|| AlignJsonValueSnafu {
                        reason: format!("unable to align number ‘{}’ to type {}", v, expected),
                    });
                }
                (JsonVariant::String(v), JsonNativeType::String) => JsonVariant::String(v),

                (JsonVariant::Array(items), JsonNativeType::Array(expected)) => JsonVariant::Array(
                    items
                        .into_iter()
                        .map(|item| helper(item, expected.as_ref(), encode))
                        .collect::<Result<_>>()?,
                ),

                (JsonVariant::Object(mut kvs), JsonNativeType::Object(expected)) => {
                    ensure!(
                        expected.keys().len() >= kvs.keys().len()
                            && kvs.keys().all(|k| expected.contains_key(k)),
                        AlignJsonValueSnafu {
                            reason: format!(
                                "aligned type '{}' should be superset of value '{}'",
                                JsonNativeType::Object(expected.clone()),
                                JsonVariant::from(kvs),
                            )
                        }
                    );

                    for (field, field_type) in expected {
                        if let Some((k, v)) = kvs.remove_entry(field) {
                            kvs.insert(k, helper(v, field_type, encode)?);
                        }
                    }
                    JsonVariant::Object(kvs)
                }

                (v, JsonNativeType::Variant) => JsonVariant::Variant(encode(v)?),

                (value, expected) => {
                    return AlignJsonValueSnafu {
                        reason: format!(
                            "unable to align '{}' of type {} to type {}",
                            value,
                            value.native_type(),
                            expected,
                        ),
                    }
                    .fail();
                }
            })
        }

        let x = std::mem::take(&mut self.json_variant);

        self.json_variant = helper(x, expected, encode)?;
        self.json_type = OnceLock::new();
        Ok(())
    }
}

impl<T: Into<JsonVariant>> From<T> for JsonValue {
    fn from(v: T) -> Self {
        Self {
            json_type: OnceLock::new(),
            json_variant: v.into(),
        }
    }
}

impl TryFrom<JsonValue> for serde_json::Value {
    type Error = serde_json::Error;

    fn try_from(v: JsonValue) -> serde_json::Result<Self> {
        fn helper(v: JsonVariant) -> serde_json::Result<serde_json::Value> {
            Ok(match v {
                JsonVariant::Null => serde_json::Value::Null,
                JsonVariant::Bool(x) => serde_json::Value::Bool(x),
                JsonVariant::Number(x) => match x {
                    JsonNumber::PosInt(i) => serde_json::Value::Number(i.into()),
                    JsonNumber::NegInt(i) => serde_json::Value::Number(i.into()),
                    JsonNumber::Float(f) => {
                        if let Some(x) = Number::from_f64(f.0) {
                            serde_json::Value::Number(x)
                        } else {
                            serde_json::Value::String("NaN".into())
                        }
                    }
                },
                JsonVariant::String(x) => serde_json::Value::String(x),
                JsonVariant::Array(array) => serde_json::Value::Array(
                    array
                        .into_iter()
                        .map(helper)
                        .collect::<serde_json::Result<Vec<_>>>()?,
                ),
                JsonVariant::Object(object) => {
                    let mut map = serde_json::Map::with_capacity(object.len());
                    for (k, v) in object {
                        map.insert(k, helper(v)?);
                    }
                    serde_json::Value::Object(map)
                }
                JsonVariant::Variant(x) => decode_json_variant(&x).map_err(|err| {
                    serde_json::Error::io(std::io::Error::new(
                        std::io::ErrorKind::InvalidData,
                        err.to_string(),
                    ))
                })?,
            })
        }
        helper(v.json_variant)
    }
}

pub(crate) fn encode_json_variant(value: JsonVariant) -> Result<Vec<u8>> {
    match value {
        JsonVariant::Variant(bytes) => Ok(bytes),
        value => jsonb::Value::try_from(value).map(|value| value.to_vec()),
    }
}

pub(crate) fn encode_json2_variant(value: JsonVariant) -> Result<Vec<u8>> {
    encode_json2_variant_impl(value, false)
}

/// Encodes a reconstructed JSON2 value with the integer semantics of the old serde projection.
pub(crate) fn encode_json2_projected_variant(value: JsonVariant) -> Result<Vec<u8>> {
    encode_json2_variant_impl(value, true)
}

fn encode_json2_variant_impl(value: JsonVariant, unsigned_non_negative: bool) -> Result<Vec<u8>> {
    fn is_non_canonical_nan(value: f64) -> bool {
        value.is_nan() && value.to_bits() != f64::NAN.to_bits()
    }

    fn needs_builder(value: &JsonVariant) -> bool {
        match value {
            JsonVariant::Variant(_) => true,
            JsonVariant::Number(JsonNumber::Float(value)) => is_non_canonical_nan(value.0),
            JsonVariant::Array(values) => values.iter().any(needs_builder),
            JsonVariant::Object(values) => values.values().any(needs_builder),
            _ => false,
        }
    }

    match value {
        JsonVariant::Variant(bytes) => Ok(bytes),
        JsonVariant::Number(JsonNumber::Float(value)) if is_non_canonical_nan(value.0) => {
            // JSONB canonicalizes NaNs; reuse its normal Float64 encoding as a template.
            let template = 1.5_f64;
            let mut bytes = jsonb::Value::Number(jsonb::Number::Float64(template)).to_vec();
            ensure!(
                bytes.len() >= std::mem::size_of::<f64>()
                    && bytes.ends_with(&template.to_be_bytes()),
                InvalidJsonSnafu {
                    value: "unexpected JSONB Float64 template"
                }
            );
            let start = bytes.len() - std::mem::size_of::<f64>();
            bytes[start..].copy_from_slice(&value.0.to_be_bytes());
            let decoded =
                jsonb::from_slice(&bytes).map_err(|error| InvalidJsonbSnafu { error }.build())?;
            ensure!(
                matches!(decoded, jsonb::Value::Number(jsonb::Number::Float64(decoded))
                    if decoded.to_bits() == value.0.to_bits()),
                InvalidJsonSnafu {
                    value: "JSONB Float64 did not preserve NaN bits"
                }
            );
            Ok(bytes)
        }
        value if !needs_builder(&value) => {
            json_variant_to_jsonb(value, true, unsigned_non_negative).map(|value| value.to_vec())
        }
        // Use JSONB's builders for opaque values and non-canonical NaNs in containers.
        JsonVariant::Array(values) => {
            let values = values
                .into_iter()
                .map(|value| encode_json2_variant_impl(value, unsigned_non_negative))
                .collect::<Result<Vec<_>>>()?;
            jsonb::OwnedJsonb::build_array(values.iter().map(|value| jsonb::RawJsonb::new(value)))
                .map(|value| value.to_vec())
                .map_err(|error| InvalidJsonbSnafu { error }.build())
        }
        JsonVariant::Object(values) => {
            let values = values
                .into_iter()
                .map(|(key, value)| {
                    encode_json2_variant_impl(value, unsigned_non_negative)
                        .map(|value| (key, value))
                })
                .collect::<Result<Vec<_>>>()?;
            jsonb::OwnedJsonb::build_object(
                values
                    .iter()
                    .map(|(key, value)| (key, jsonb::RawJsonb::new(value))),
            )
            .map(|value| value.to_vec())
            .map_err(|error| InvalidJsonbSnafu { error }.build())
        }
        value => {
            json_variant_to_jsonb(value, true, unsigned_non_negative).map(|value| value.to_vec())
        }
    }
}

pub(crate) fn decode_json2_variant(bytes: &[u8]) -> Result<JsonVariant> {
    fn convert(value: jsonb::Value<'_>) -> JsonVariant {
        match value {
            jsonb::Value::Null => JsonVariant::Null,
            jsonb::Value::Bool(value) => JsonVariant::Bool(value),
            jsonb::Value::Number(jsonb::Number::Int64(value)) => value.into(),
            jsonb::Value::Number(jsonb::Number::UInt64(value)) => value.into(),
            jsonb::Value::Number(jsonb::Number::Float64(value)) => value.into(),
            jsonb::Value::String(value) => JsonVariant::String(value.into_owned()),
            jsonb::Value::Array(values) => {
                JsonVariant::Array(values.into_iter().map(convert).collect())
            }
            jsonb::Value::Object(values) => JsonVariant::Object(
                values
                    .into_iter()
                    .map(|(key, value)| (key, convert(value)))
                    .collect(),
            ),
            // Preserve the existing JSONB compatibility semantics for extended scalars.
            value => JsonVariant::from(serde_json::Value::from(value)),
        }
    }

    jsonb::from_slice(bytes)
        .map(convert)
        .map_err(|error| InvalidJsonbSnafu { error }.build())
}

pub(crate) fn decode_json_variant(
    bytes: &[u8],
) -> std::result::Result<serde_json::Value, jsonb::Error> {
    jsonb::from_slice(bytes).map(Into::into)
}

pub(crate) fn encode_serde_json_as_jsonb(value: serde_json::Value) -> Vec<u8> {
    jsonb::Value::from(value).to_vec()
}

impl TryFrom<JsonVariant> for jsonb::Value<'static> {
    type Error = crate::Error;

    fn try_from(value: JsonVariant) -> Result<Self> {
        json_variant_to_jsonb(value, false, false)
    }
}

fn json_variant_to_jsonb(
    value: JsonVariant,
    json2: bool,
    unsigned_non_negative: bool,
) -> Result<jsonb::Value<'static>> {
    Ok(match value {
        JsonVariant::Null => jsonb::Value::Null,
        JsonVariant::Bool(value) => jsonb::Value::Bool(value),
        JsonVariant::Number(JsonNumber::Float(value)) if json2 => {
            jsonb::Value::Number(jsonb::Number::Float64(value.0))
        }
        JsonVariant::Number(JsonNumber::NegInt(value)) if unsigned_non_negative && value >= 0 => {
            jsonb::Value::Number(jsonb::Number::UInt64(value as u64))
        }
        JsonVariant::Number(value) => jsonb::Value::Number(value.try_into()?),
        JsonVariant::String(value) => jsonb::Value::String(value.into()),
        JsonVariant::Array(values) => jsonb::Value::Array(
            values
                .into_iter()
                .map(|value| json_variant_to_jsonb(value, json2, unsigned_non_negative))
                .collect::<Result<_>>()?,
        ),
        JsonVariant::Object(values) => jsonb::Value::Object(
            values
                .into_iter()
                .map(|(key, value)| {
                    json_variant_to_jsonb(value, json2, unsigned_non_negative)
                        .map(|value| (key, value))
                })
                .collect::<Result<_>>()?,
        ),
        JsonVariant::Variant(value) => {
            let value =
                decode_json_variant(&value).map_err(|error| InvalidJsonbSnafu { error }.build())?;
            jsonb::Value::from(value)
        }
    })
}

impl TryFrom<JsonNumber> for jsonb::Number {
    type Error = crate::Error;

    fn try_from(value: JsonNumber) -> Result<Self> {
        Ok(match value {
            JsonNumber::PosInt(value) => jsonb::Number::UInt64(value),
            JsonNumber::NegInt(value) => jsonb::Number::Int64(value),
            JsonNumber::Float(value) => {
                ensure!(
                    !value.0.is_nan(),
                    InvalidJsonSnafu {
                        value: "NaN is not a valid JSON number"
                    }
                );
                jsonb::Number::Float64(value.0)
            }
        })
    }
}

impl Clone for JsonValue {
    fn clone(&self) -> Self {
        let Self {
            json_type: _,
            json_variant,
        } = self;
        Self {
            json_type: OnceLock::new(),
            json_variant: json_variant.clone(),
        }
    }
}

impl PartialEq<JsonValue> for JsonValue {
    fn eq(&self, other: &JsonValue) -> bool {
        let Self {
            json_type: _,
            json_variant,
        } = self;
        json_variant.eq(&other.json_variant)
    }
}

impl Hash for JsonValue {
    fn hash<H: Hasher>(&self, state: &mut H) {
        let Self {
            json_type: _,
            json_variant,
        } = self;
        json_variant.hash(state);
    }
}

impl Display for JsonValue {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.json_variant)
    }
}

/// References of variants of json.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub enum JsonVariantRef<'a> {
    Null,
    Bool(bool),
    Number(JsonNumber),
    String(&'a str),
    Array(Vec<JsonVariantRef<'a>>),
    Object(BTreeMap<&'a str, JsonVariantRef<'a>>),
    Variant(&'a [u8]),
}

impl JsonVariantRef<'_> {
    fn native_type(&self) -> JsonNativeType {
        match self {
            JsonVariantRef::Null => JsonNativeType::Null,
            JsonVariantRef::Bool(_) => JsonNativeType::Bool,
            JsonVariantRef::Number(n) => n.native_type(),
            JsonVariantRef::String(_) => JsonNativeType::String,
            JsonVariantRef::Array(array) => {
                json_array_native_type(array.iter().map(JsonVariantRef::native_type))
            }
            JsonVariantRef::Object(object) => {
                json_object_native_type(object.iter().map(|(k, v)| (*k, v.native_type())))
            }
            JsonVariantRef::Variant(_) => JsonNativeType::Variant,
        }
    }
}

fn json_array_native_type<I>(items: I) -> JsonNativeType
where
    I: IntoIterator<Item = JsonNativeType>,
{
    let mut iter = items.into_iter();
    let mut item_type = match iter.next() {
        Some(t) => t,
        None => return JsonNativeType::Array(Box::new(JsonNativeType::Null)),
    };

    for x in iter {
        if matches!(item_type, JsonNativeType::Variant) {
            break;
        }
        item_type.merge(&x);
    }
    JsonNativeType::Array(Box::new(item_type))
}

fn json_object_native_type<I, K>(fields: I) -> JsonNativeType
where
    I: IntoIterator<Item = (K, JsonNativeType)>,
    K: Into<String>,
{
    JsonNativeType::Object(fields.into_iter().map(|(k, v)| (k.into(), v)).collect())
}

impl From<()> for JsonVariantRef<'_> {
    fn from(_: ()) -> Self {
        Self::Null
    }
}

impl From<bool> for JsonVariantRef<'_> {
    fn from(v: bool) -> Self {
        Self::Bool(v)
    }
}

impl<T: Into<JsonNumber>> From<T> for JsonVariantRef<'_> {
    fn from(v: T) -> Self {
        Self::Number(v.into())
    }
}

impl<'a> From<&'a str> for JsonVariantRef<'a> {
    fn from(v: &'a str) -> Self {
        Self::String(v)
    }
}

impl<'a, const N: usize, T: Into<JsonVariantRef<'a>>> From<[T; N]> for JsonVariantRef<'a> {
    fn from(vs: [T; N]) -> Self {
        Self::Array(vs.into_iter().map(|x| x.into()).collect())
    }
}

impl<'a, V: Into<JsonVariantRef<'a>>, const N: usize> From<[(&'a str, V); N]>
    for JsonVariantRef<'a>
{
    fn from(vs: [(&'a str, V); N]) -> Self {
        Self::Object(vs.into_iter().map(|(k, v)| (k, v.into())).collect())
    }
}

impl<'a> From<Vec<JsonVariantRef<'a>>> for JsonVariantRef<'a> {
    fn from(v: Vec<JsonVariantRef<'a>>) -> Self {
        Self::Array(v)
    }
}

impl<'a> From<BTreeMap<&'a str, JsonVariantRef<'a>>> for JsonVariantRef<'a> {
    fn from(v: BTreeMap<&'a str, JsonVariantRef<'a>>) -> Self {
        Self::Object(v)
    }
}

impl From<&JsonVariantRef<'_>> for JsonVariant {
    fn from(v: &JsonVariantRef) -> Self {
        match v {
            JsonVariantRef::Null => Self::Null,
            JsonVariantRef::Bool(x) => Self::Bool(*x),
            JsonVariantRef::Number(x) => Self::Number(*x),
            JsonVariantRef::String(x) => Self::String(x.to_string()),
            JsonVariantRef::Array(array) => Self::Array(array.iter().map(Into::into).collect()),
            JsonVariantRef::Object(object) => Self::Object(
                object
                    .iter()
                    .map(|(k, v)| (k.to_string(), v.into()))
                    .collect(),
            ),
            JsonVariantRef::Variant(x) => Self::Variant(x.to_vec()),
        }
    }
}

impl<'a> From<&'a [u8]> for JsonVariantRef<'a> {
    fn from(value: &'a [u8]) -> Self {
        Self::Variant(value)
    }
}

/// Reference to representation of any valid JSON value.
#[derive(Debug, Serialize)]
pub struct JsonValueRef<'a> {
    #[serde(skip)]
    json_type: OnceLock<Arc<JsonNativeType>>,
    json_variant: JsonVariantRef<'a>,
}

impl<'a> JsonValueRef<'a> {
    pub fn null() -> Self {
        ().into()
    }

    /// Creates a JSON value reference with its precomputed native type.
    /// The native type must describe `json_variant` exactly.
    pub fn new_with_type(json_variant: JsonVariantRef<'a>, json_type: JsonNativeType) -> Self {
        Self {
            json_type: OnceLock::from(Arc::new(json_type)),
            json_variant,
        }
    }

    pub(crate) fn data_type(&self) -> ConcreteDataType {
        ConcreteDataType::json2(self.json_type().as_ref().clone())
    }

    pub(crate) fn json_type(&self) -> Arc<JsonNativeType> {
        self.json_type
            .get_or_init(|| Arc::new(self.json_variant.native_type()))
            .clone()
    }

    pub fn into_variant(self) -> JsonVariantRef<'a> {
        self.json_variant
    }

    pub(crate) fn is_null(&self) -> bool {
        matches!(self.json_variant, JsonVariantRef::Null)
    }

    pub fn is_object(&self) -> bool {
        matches!(self.json_variant, JsonVariantRef::Object(_))
    }

    pub(crate) fn as_f32(&self) -> Option<f32> {
        match self.json_variant {
            JsonVariantRef::Number(JsonNumber::Float(f)) => f.to_f32(),
            _ => None,
        }
    }

    pub(crate) fn as_f64(&self) -> Option<f64> {
        match self.json_variant {
            JsonVariantRef::Number(JsonNumber::Float(f)) => Some(f.0),
            _ => None,
        }
    }

    pub(crate) fn data_size(&self) -> usize {
        size_of_val(self)
    }

    pub(crate) fn variant(&self) -> &JsonVariantRef<'a> {
        &self.json_variant
    }
}

impl<'a, T: Into<JsonVariantRef<'a>>> From<T> for JsonValueRef<'a> {
    fn from(v: T) -> Self {
        Self {
            json_type: OnceLock::new(),
            json_variant: v.into(),
        }
    }
}

impl From<JsonValueRef<'_>> for JsonValue {
    fn from(v: JsonValueRef<'_>) -> Self {
        Self {
            json_type: OnceLock::new(),
            json_variant: JsonVariant::from(&v.json_variant),
        }
    }
}

impl PartialEq for JsonValueRef<'_> {
    fn eq(&self, other: &Self) -> bool {
        let Self {
            json_type: _,
            json_variant,
        } = self;
        json_variant == &other.json_variant
    }
}

impl Eq for JsonValueRef<'_> {}

impl Clone for JsonValueRef<'_> {
    fn clone(&self) -> Self {
        let Self {
            json_type: _,
            json_variant,
        } = self;
        Self {
            json_type: OnceLock::new(),
            json_variant: json_variant.clone(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::json::JsonSettings;
    use crate::types::json_type::{JsonObjectType, JsonStringEncoding};
    use crate::value::ValueRef;
    use crate::vectors::MutableVector;
    use crate::vectors::json::builder::JsonVectorBuilder;

    fn jsonb_bytes(json: &str) -> Vec<u8> {
        let value: serde_json::Value = serde_json::from_str(json).unwrap();
        encode_json_variant(value.into()).unwrap()
    }

    #[test]
    fn test_only_the_legacy_builder_infers_the_type_of_a_pushed_value() {
        let infers_type = |mut builder: JsonVectorBuilder| {
            let object = BTreeMap::from([("a", JsonVariantRef::from(1i64))]);
            let value = ValueRef::Json(Box::new(JsonVariantRef::from(object).into()));
            builder.try_push_value_ref(&value).unwrap();
            let ValueRef::Json(value) = &value else {
                unreachable!()
            };
            value.json_type.get().is_some()
        };
        let strings = JsonStringEncoding::Utf8;
        let explicit_only = JsonSettings::try_new(vec![], Some(0)).unwrap();

        assert!(!infers_type(JsonVectorBuilder::with_settings(
            &JsonSettings::new_v2(),
            1,
            strings
        )));
        assert!(!infers_type(JsonVectorBuilder::with_settings(
            &explicit_only,
            1,
            strings
        )));
        assert!(infers_type(JsonVectorBuilder::new(
            JsonNativeType::Null,
            1,
            strings
        )));
    }

    #[test]
    fn test_json2_variant_preserves_nan_bits() {
        fn assert_bits(value: &jsonb::Value<'_>, bits: u64) {
            let jsonb::Value::Number(jsonb::Number::Float64(value)) = value else {
                panic!("expected Float64, got {value:?}");
            };
            assert_eq!(value.to_bits(), bits);
        }

        for bits in [
            0x7ff8_0000_0000_0001,
            0x7ff0_0000_0000_0001,
            0xfff8_0000_0000_0000,
            0xfff8_0000_0000_0042,
            0xfff0_0000_0000_0001,
        ] {
            let value = JsonVariant::from(f64::from_bits(bits));
            let encoded = encode_json2_variant(value.clone()).unwrap();
            assert_bits(&jsonb::from_slice(&encoded).unwrap(), bits);

            let nested = JsonVariant::Object(BTreeMap::from([(
                "items".to_string(),
                JsonVariant::Array(vec![
                    value.clone(),
                    JsonVariant::Object(BTreeMap::from([("value".to_string(), value.clone())])),
                    JsonVariant::Array(vec![value]),
                ]),
            )]));
            let encoded = encode_json2_variant(nested).unwrap();
            let jsonb::Value::Object(object) = jsonb::from_slice(&encoded).unwrap() else {
                panic!("expected object");
            };
            let jsonb::Value::Array(items) = &object["items"] else {
                panic!("expected array");
            };
            assert_bits(&items[0], bits);
            let jsonb::Value::Object(object) = &items[1] else {
                panic!("expected nested object");
            };
            assert_bits(&object["value"], bits);
            let jsonb::Value::Array(array) = &items[2] else {
                panic!("expected nested array");
            };
            assert_bits(&array[0], bits);
        }
    }

    #[test]
    fn test_json2_variant_with_opaque_value_and_legacy_encoding() {
        let bits = 0xfff8_0000_0000_0042;
        let binary = [0, 1, 255];
        let opaque = jsonb::Value::Binary(&binary).to_vec();
        let nested = JsonVariant::Array(vec![
            JsonVariant::Variant(opaque),
            JsonVariant::Object(BTreeMap::from([(
                "nan".to_string(),
                JsonVariant::from(f64::from_bits(bits)),
            )])),
        ]);
        let encoded = encode_json2_variant(nested).unwrap();
        let jsonb::Value::Array(items) = jsonb::from_slice(&encoded).unwrap() else {
            panic!("expected array");
        };
        assert!(matches!(&items[0], jsonb::Value::Binary(bytes) if *bytes == binary));
        let jsonb::Value::Object(object) = &items[1] else {
            panic!("expected object");
        };
        let jsonb::Value::Number(jsonb::Number::Float64(value)) = &object["nan"] else {
            panic!("expected Float64");
        };
        assert_eq!(value.to_bits(), bits);

        let canonical = JsonVariant::from(f64::NAN);
        assert_eq!(
            encode_json2_variant(canonical.clone()).unwrap(),
            jsonb::Value::Number(jsonb::Number::Float64(f64::NAN)).to_vec()
        );
        let canonical_array = JsonVariant::Array(vec![canonical.clone()]);
        assert_eq!(
            encode_json2_variant(canonical_array.clone()).unwrap(),
            json_variant_to_jsonb(canonical_array.clone(), true, false)
                .unwrap()
                .to_vec()
        );
        assert!(encode_json_variant(canonical).is_err());
        assert!(encode_json_variant(canonical_array).is_err());
        assert!(encode_json_variant(JsonVariant::from(f64::from_bits(bits))).is_err());
        assert!(
            encode_json_variant(JsonVariant::Array(vec![JsonVariant::from(f64::from_bits(
                bits
            ))]))
            .is_err()
        );
        for value in [
            JsonVariant::from(1.5_f64),
            JsonVariant::from(-0.0_f64),
            JsonVariant::from(f64::INFINITY),
            JsonVariant::Array(vec![JsonVariant::from(1.5_f64), JsonVariant::from(true)]),
        ] {
            assert_eq!(
                encode_json2_variant(value.clone()).unwrap(),
                encode_json_variant(value).unwrap()
            );
        }
    }

    #[test]
    fn test_json2_projected_integer_encoding() {
        let parse = crate::types::parse_string_to_jsonb;
        let value = JsonVariant::Object(BTreeMap::from([
            ("a".to_string(), JsonVariant::from(1i64)),
            (
                "items".to_string(),
                JsonVariant::Array(vec![
                    JsonVariant::from(0i64),
                    JsonVariant::from(-1i64),
                    JsonVariant::from(i64::MAX),
                    JsonVariant::from(u64::MAX),
                ]),
            ),
        ]));
        assert_eq!(
            encode_json2_projected_variant(value.clone()).unwrap(),
            parse(r#"{"a":1,"items":[0,-1,9223372036854775807,18446744073709551615]}"#).unwrap()
        );
        assert_eq!(
            encode_json2_variant(value.clone()).unwrap(),
            encode_json_variant(value).unwrap()
        );
        assert_ne!(
            encode_json2_variant(JsonVariant::from(1i64)).unwrap(),
            encode_json2_projected_variant(JsonVariant::from(1i64)).unwrap()
        );

        let bits = 0xfff8_0000_0000_0042;
        let nan_and_integer = JsonVariant::Array(vec![
            JsonVariant::from(1i64),
            JsonVariant::from(f64::from_bits(bits)),
        ]);
        let encoded = encode_json2_projected_variant(nan_and_integer).unwrap();
        let jsonb::Value::Array(items) = jsonb::from_slice(&encoded).unwrap() else {
            panic!("expected array");
        };
        assert!(matches!(
            &items[0],
            jsonb::Value::Number(jsonb::Number::UInt64(1))
        ));
        assert!(matches!(
            &items[1],
            jsonb::Value::Number(jsonb::Number::Float64(value)) if value.to_bits() == bits
        ));

        let binary = [0, 1, 255];
        let opaque = jsonb::Value::Binary(&binary).to_vec();
        let value = JsonVariant::Object(BTreeMap::from([
            ("a".to_string(), JsonVariant::from(1i64)),
            ("negative".to_string(), JsonVariant::from(-1i64)),
            ("nan".to_string(), JsonVariant::from(f64::from_bits(bits))),
            ("opaque".to_string(), JsonVariant::Variant(opaque)),
        ]));
        let encoded = encode_json2_projected_variant(value).unwrap();
        let jsonb::Value::Object(object) = jsonb::from_slice(&encoded).unwrap() else {
            panic!("expected object");
        };
        assert!(matches!(
            &object["a"],
            jsonb::Value::Number(jsonb::Number::UInt64(1))
        ));
        assert!(matches!(
            &object["negative"],
            jsonb::Value::Number(jsonb::Number::Int64(-1))
        ));
        assert!(matches!(
            &object["nan"],
            jsonb::Value::Number(jsonb::Number::Float64(value)) if value.to_bits() == bits
        ));
        assert!(matches!(&object["opaque"], jsonb::Value::Binary(bytes) if *bytes == binary));
    }

    #[test]
    fn test_align_json_value() -> Result<()> {
        fn parse_json_value(json: &str) -> JsonValue {
            let value: serde_json::Value = serde_json::from_str(json).unwrap();
            value.into()
        }

        // Root type can be aligned to Null, and the cached json_type must be refreshed.
        let mut value = JsonValue::from(true);
        assert_eq!(value.json_type(), &JsonNativeType::Bool);
        value.try_align(&JsonNativeType::Null)?;
        assert_eq!(value, JsonValue::null());
        assert_eq!(value.json_type(), &JsonNativeType::Null);

        // Object alignment now requires the expected type to be a superset of the
        // value fields, while still filling missing expected fields with null.
        let expected = JsonNativeType::Object(JsonObjectType::from([
            ("extra".to_string(), JsonNativeType::u64()),
            (
                "items".to_string(),
                JsonNativeType::Array(Box::new(JsonNativeType::Object(JsonObjectType::from([
                    ("id".to_string(), JsonNativeType::u64()),
                    ("payload".to_string(), JsonNativeType::Variant),
                    ("note".to_string(), JsonNativeType::String),
                ])))),
            ),
            ("name".to_string(), JsonNativeType::String),
        ]));
        let mut value = parse_json_value(r#"{"items":[{"id":1,"payload":{"k":"v"}}],"extra":1}"#);
        assert_ne!(value.json_type(), &expected);
        value.try_align(&expected)?;
        assert_eq!(
            value,
            JsonValue::from(JsonVariant::Object(BTreeMap::from([
                ("extra".to_string(), JsonVariant::from(1_u64)),
                (
                    "items".to_string(),
                    JsonVariant::Array(vec![JsonVariant::Object(BTreeMap::from([
                        ("id".to_string(), JsonVariant::from(1_u64)),
                        (
                            "payload".to_string(),
                            JsonVariant::Variant(jsonb_bytes(r#"{"k":"v"}"#)),
                        ),
                    ]))]),
                ),
            ])))
        );

        // Empty objects have an empty Object type and remain distinct from Null.
        let expected = JsonNativeType::Object(JsonObjectType::from([(
            "empty".to_string(),
            JsonNativeType::Object(JsonObjectType::default()),
        )]));
        let mut value = parse_json_value(r#"{"empty":{}}"#);
        assert_eq!(value.json_type(), &expected);
        value.try_align(&expected)?;
        assert_eq!(
            value,
            JsonValue::from(JsonVariant::Object(BTreeMap::from([(
                "empty".to_string(),
                JsonVariant::Object(BTreeMap::default()),
            )])))
        );

        // Object alignment should fail if the expected type misses any field from the value.
        let expected = JsonNativeType::Object(JsonObjectType::from([(
            "items".to_string(),
            JsonNativeType::Array(Box::new(JsonNativeType::Object(JsonObjectType::from([
                ("id".to_string(), JsonNativeType::u64()),
                ("payload".to_string(), JsonNativeType::Variant),
            ])))),
        )]));
        let mut value =
            parse_json_value(r#"{"items":[{"id":1,"payload":{"k":"v"},"extra":true}]}"#);
        let err = value.try_align(&expected).unwrap_err();
        assert_eq!(
            err.to_string(),
            r#"Failed to align JSON value, reason: aligned type '{"id":"<Number>","payload":"<Variant>"}' should be superset of value '{ extra: true, id: 1, payload: { k: v } }'"#
        );

        // Root-level Variant alignment should preserve the original JSON payload.
        let mut value = parse_json_value(r#"{"foo":[1,true,null]}"#);
        value.try_align(&JsonNativeType::Variant)?;
        assert_eq!(
            value,
            JsonValue::from(JsonVariant::Variant(jsonb_bytes(
                r#"{"foo":[1,true,null]}"#
            )))
        );

        // Incompatible scalar alignment should fail instead of coercing the value.
        let mut value = JsonValue::from("hello");
        let err = value.try_align(&JsonNativeType::Bool).unwrap_err();
        assert_eq!(
            err.to_string(),
            r#"Failed to align JSON value, reason: unable to align 'hello' of type "<String>" to type "<Bool>""#
        );

        let mut value = JsonValue::from(f64::NAN);
        let err = value.try_align(&JsonNativeType::Variant).unwrap_err();
        assert_eq!(
            err.to_string(),
            "Invalid JSON: NaN is not a valid JSON number"
        );

        Ok(())
    }
}
