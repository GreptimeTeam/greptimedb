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

//! Data conversion between greptime's StructType and Json
//!
//! The idea of this module is to provide utilities to convert serde_json::Value to greptime's StructType and vice versa.
//!
//! The struct will carry all the fields of the Json object. We will not flatten any json object in this implementation.
//!

pub mod value;

use std::collections::BTreeMap;
use std::collections::btree_map::Entry;
use std::sync::Arc;

use serde::{Deserialize, Serialize};
use serde_json::{Map, Value as Json};
use snafu::ResultExt;

use crate::data_type::ConcreteDataType;
use crate::error::{self, InvalidJson2SettingsSnafu, Result, UnsupportedJsonTypeSnafu};
use crate::json::value::{
    JsonNumber, JsonValue, JsonVariant, decode_json2_variant, encode_json2_projected_variant,
    encode_json2_variant, encode_serde_json_as_jsonb,
};
use crate::prelude::DataType as _;
use crate::schema::{FulltextOptions, SkippingIndexOptions};
use crate::types::json_type::{JsonNativeType, JsonObjectType};
use crate::value::{ListValue, StructValue, Value};

/// Maximum number of JSON container levels represented as nested Arrow types.
pub const JSON2_MAX_STRUCTURED_DEPTH: usize = 50;
/// Reserved physical field containing unexpanded JSON2 paths.
pub const JSON2_REMAINDER_FIELD_NAME: &str = "!__remainder__!";
/// Default maximum number of unhinted JSON leaf paths expanded into Arrow fields.
pub const JSON2_DEFAULT_MAX_AUTO_EXPANDED_PATHS: u32 = 100;

/// JSON2 settings stored in column schema metadata and represented through
/// Arrow extension metadata.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
pub struct JsonSettings {
    #[serde(default)]
    type_hints: Vec<JsonTypeHint>,
    /// Maximum number of unhinted JSON paths expanded into Arrow fields.
    ///
    /// `None` preserves the legacy unlimited layout.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    max_auto_expanded_paths: Option<u32>,
}

#[derive(Deserialize)]
struct JsonSettingsSerde {
    #[serde(default)]
    type_hints: Vec<JsonTypeHint>,
    #[serde(default)]
    max_auto_expanded_paths: Option<u32>,
}

impl<'de> Deserialize<'de> for JsonSettings {
    fn deserialize<D>(deserializer: D) -> std::result::Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        let settings = JsonSettingsSerde::deserialize(deserializer)?;
        Self::try_new(settings.type_hints, settings.max_auto_expanded_paths)
            .map_err(serde::de::Error::custom)
    }
}

/// Declares selected JSON2 subpaths as typed fields.
///
/// These hints let JSON2 encode frequently used subpaths in a typed layout, so
/// queries over those subpaths can get behavior and performance closer to
/// ordinary columns.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct JsonTypeHint {
    /// JSON2 subpath for a typed field.
    ///
    /// Each item is one JSON object key. For example, `["user", "age"]`
    /// represents `user.age`.
    ///
    /// Array traversal is not currently supported. For example, a hint cannot
    /// describe `events[0].name` or fields shared by all items in `events[*]`.
    pub path: Vec<String>,
    #[serde(rename = "type")]
    pub data_type: ConcreteDataType,
    pub inverted_index: bool,
    /// Optional Bloom Filter configuration for this path.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub skipping_index: Option<SkippingIndexOptions>,
    /// Optional fulltext configuration for a string path.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fulltext_index: Option<FulltextOptions>,
}

impl JsonTypeHint {
    /// Returns the hint's data type as a native JSON type.
    ///
    /// # Panics
    /// Panics for a data type that [`JsonSettings::try_new`] rejects; the hints of a
    /// [`JsonSettings`] always convert.
    pub fn native_type(&self) -> JsonNativeType {
        JsonNativeType::try_from(&self.data_type)
            .expect("JsonSettings::try_new only accepts scalar type hints")
    }
}

/// Specifies how encoding handles a value that does not match its JSON2 type hint.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TypeHintMismatchPolicy {
    /// Rejects type mismatches and fills missing hinted paths with JSON null on insert.
    Reject,
    /// Coerces existing values to the hint type, encoding unconvertible values as null.
    /// Rewrites preserve missing paths, even for hints added after the row was written.
    CoerceOrNull,
}

/// Context for JSON encoding/decoding that tracks the current key path.
#[derive(Clone, Debug)]
pub struct JsonContext<'a> {
    /// Current key path from the JSON2 root.
    pub path: Vec<String>,
    /// Settings for JSON encoding/decoding.
    pub settings: &'a JsonSettings,
}

impl JsonSettings {
    /// Creates default v2 settings for newly created JSON2 columns.
    pub fn new_v2() -> Self {
        Self {
            type_hints: vec![],
            max_auto_expanded_paths: Some(JSON2_DEFAULT_MAX_AUTO_EXPANDED_PATHS),
        }
    }

    /// Creates and validates JSON2 settings.
    pub fn try_new(
        type_hints: Vec<JsonTypeHint>,
        max_auto_expanded_paths: Option<u32>,
    ) -> Result<Self> {
        validate_type_hints(&type_hints)?;
        Ok(Self {
            type_hints,
            max_auto_expanded_paths,
        })
    }

    pub fn type_hints(&self) -> &[JsonTypeHint] {
        &self.type_hints
    }

    pub fn max_auto_expanded_paths(&self) -> Option<u32> {
        self.max_auto_expanded_paths
    }

    pub fn into_parts(self) -> (Vec<JsonTypeHint>, Option<u32>) {
        (self.type_hints, self.max_auto_expanded_paths)
    }

    /// Returns whether the settings are equivalent, ignoring type hint order.
    pub fn equivalent(&self, other: &Self) -> bool {
        let Self {
            type_hints,
            max_auto_expanded_paths,
        } = self;
        let Self {
            type_hints: other_hints,
            max_auto_expanded_paths: other_max_auto_expanded_paths,
        } = other;

        if max_auto_expanded_paths != other_max_auto_expanded_paths
            || type_hints.len() != other_hints.len()
        {
            return false;
        }

        let mut hints = type_hints.iter().collect::<Vec<_>>();
        let mut other_hints = other_hints.iter().collect::<Vec<_>>();
        hints.sort_unstable_by(|a, b| a.path.cmp(&b.path));
        other_hints.sort_unstable_by(|a, b| a.path.cmp(&b.path));
        hints == other_hints
    }

    /// Decode an encoded StructValue back into a serde_json::Value.
    pub fn decode(&self, value: Value) -> Result<Json> {
        let mut context = JsonContext {
            path: Vec::new(),
            settings: self,
        };
        decode_value_with_context(value, &mut context)
    }

    /// Encode a serde_json::Value into a Value::Json using current settings.
    pub fn encode(&self, json: Json) -> Result<Value> {
        self.encode_with_type_hint_mismatch_policy(json, TypeHintMismatchPolicy::Reject)
    }

    /// Encodes a serde_json::Value using the given type hint mismatch policy.
    pub fn encode_with_type_hint_mismatch_policy(
        &self,
        json: Json,
        policy: TypeHintMismatchPolicy,
    ) -> Result<Value> {
        if let Json::Object(object) = &json
            && object.contains_key(JSON2_REMAINDER_FIELD_NAME)
        {
            return error::InvalidJsonSnafu {
                value: format!(
                    "root object cannot contain reserved field '{JSON2_REMAINDER_FIELD_NAME}'"
                ),
            }
            .fail();
        }
        let mut context = JsonContext {
            path: Vec::new(),
            settings: self,
        };
        encode_json_with_context(json, &mut context, policy).map(|v| Value::Json(Box::new(v)))
    }

    /// Encodes a JSON2 value without converting native non-finite floats to JSON text.
    pub(crate) fn encode_variant_with_type_hint_mismatch_policy(
        &self,
        value: JsonVariant,
        policy: TypeHintMismatchPolicy,
    ) -> Result<Value> {
        let value = unpack_json2_variant(value)?;
        if let JsonVariant::Object(object) = &value
            && object.contains_key(JSON2_REMAINDER_FIELD_NAME)
        {
            return error::InvalidJsonSnafu {
                value: format!(
                    "root object cannot contain reserved field '{JSON2_REMAINDER_FIELD_NAME}'"
                ),
            }
            .fail();
        }
        if !matches!(value, JsonVariant::Object(_)) {
            return UnsupportedJsonTypeSnafu.fail();
        }
        let mut context = JsonContext {
            path: Vec::new(),
            settings: self,
        };
        encode_json2_variant_with_context(value, &mut context, policy)
            .map(|v| Value::Json(Box::new(v)))
    }
}

fn unpack_json2_variant(value: JsonVariant) -> Result<JsonVariant> {
    match value {
        JsonVariant::Variant(bytes) => decode_json2_variant(&bytes),
        value => Ok(value),
    }
}

fn validate_type_hints(type_hints: &[JsonTypeHint]) -> Result<()> {
    if type_hints.is_empty() {
        return Ok(());
    }

    let mut object = JsonObjectType::new();
    for hint in type_hints {
        if let Some(options) = &hint.fulltext_index {
            if !hint.data_type.is_string() {
                return InvalidJson2SettingsSnafu {
                    reason: "JSON2 FULLTEXT index only supports string type hints",
                }
                .fail();
            }
            FulltextOptions::new(
                options.enable,
                options.analyzer.clone(),
                options.case_sensitive,
                options.backend.clone(),
                options.granularity,
                options.false_positive_rate(),
            )?
            .with_positions(options.positions)?;
        }
        if let Some(options) = &hint.skipping_index {
            SkippingIndexOptions::new(
                options.granularity,
                options.false_positive_rate(),
                options.index_type.clone(),
            )?;
        }
        if hint.path.len() > JSON2_MAX_STRUCTURED_DEPTH {
            return InvalidJson2SettingsSnafu {
                reason: format!(
                    "JSON2 type hint path cannot exceed {JSON2_MAX_STRUCTURED_DEPTH} segments"
                ),
            }
            .fail();
        }
        for part in &hint.path {
            if part.is_empty() {
                return InvalidJson2SettingsSnafu {
                    reason: "JSON2 type hint path segments must not be empty",
                }
                .fail();
            }
            if part == JSON2_REMAINDER_FIELD_NAME {
                return InvalidJson2SettingsSnafu {
                    reason: format!(
                        "JSON2 type hint path cannot contain reserved field '{JSON2_REMAINDER_FIELD_NAME}'"
                    ),
                }
                .fail();
            }
        }
        let data_type = match &hint.data_type {
            ConcreteDataType::Boolean(_)
            | ConcreteDataType::UInt64(_)
            | ConcreteDataType::Int64(_)
            | ConcreteDataType::Float64(_)
            | ConcreteDataType::String(_) => hint.native_type(),
            data_type => {
                return InvalidJson2SettingsSnafu {
                    reason: format!("unsupported JSON2 type hint data type: {data_type}"),
                }
                .fail();
            }
        };
        validate_type_hint(&mut object, &hint.path, data_type)?;
    }
    Ok(())
}

fn validate_type_hint(
    object: &mut JsonObjectType,
    path: &[String],
    data_type: JsonNativeType,
) -> Result<()> {
    let Some((name, path)) = path.split_first() else {
        return InvalidJson2SettingsSnafu {
            reason: "JSON2 type hint path must not be empty".to_string(),
        }
        .fail();
    };
    if path.is_empty() {
        if object.insert(name.clone(), data_type).is_some() {
            return InvalidJson2SettingsSnafu {
                reason: format!("duplicate JSON2 type hint path '{name}'"),
            }
            .fail();
        }
        return Ok(());
    }

    let child = object
        .entry(name.clone())
        .or_insert_with(|| JsonNativeType::Object(JsonObjectType::new()));
    let JsonNativeType::Object(child) = child else {
        return InvalidJson2SettingsSnafu {
            reason: format!("conflicting JSON2 type hint path at '{name}'"),
        }
        .fail();
    };
    validate_type_hint(child, path, data_type)
}

impl<'a> JsonContext<'a> {
    fn type_hint(&self) -> Option<&'a JsonTypeHint> {
        self.settings
            .type_hints
            .iter()
            .find(|hint| hint.path == self.path)
    }
}

fn with_key_context<T>(
    context: &mut JsonContext,
    key: &str,
    f: impl FnOnce(&mut JsonContext) -> Result<T>,
) -> Result<T> {
    context.path.push(key.to_string());
    let result = f(context);
    context.path.pop();
    result
}

/// Main encoding function with key path tracking
fn encode_json_with_context(
    json: Json,
    context: &mut JsonContext,
    policy: TypeHintMismatchPolicy,
) -> Result<JsonValue> {
    if context.path.is_empty() && !matches!(json, Json::Object(_)) {
        return UnsupportedJsonTypeSnafu.fail();
    }

    match json {
        Json::Object(json_object) => encode_json_object_with_context(json_object, context, policy),
        Json::Array(json_array) => encode_json_array_with_context(json_array, context, policy),
        _ => encode_json_value_with_context(json, context, policy),
    }
}

fn encode_json2_variant_with_context(
    value: JsonVariant,
    context: &mut JsonContext,
    policy: TypeHintMismatchPolicy,
) -> Result<JsonValue> {
    let value = unpack_json2_variant(value)?;
    if context.path.len() >= JSON2_MAX_STRUCTURED_DEPTH
        && matches!(&value, JsonVariant::Object(_) | JsonVariant::Array(_))
    {
        return Ok(JsonValue::new(JsonVariant::Variant(encode_json2_variant(
            value,
        )?)));
    }

    match value {
        JsonVariant::Object(values) => {
            let mut object = BTreeMap::new();
            for (key, value) in values {
                let value = with_key_context(context, &key, |context| {
                    if let Some(hint) = context.type_hint() {
                        encode_json2_variant_with_hint(value, hint, context, policy)
                    } else {
                        encode_json2_variant_with_context(value, context, policy)
                    }
                })?;
                object.insert(key, value.into_variant());
            }
            fill_missing_type_hints(&mut object, context, policy)?;
            Ok(JsonValue::new(JsonVariant::Object(object)))
        }
        JsonVariant::Array(values) => {
            let mut items = Vec::with_capacity(values.len());
            for (index, value) in values.into_iter().enumerate() {
                items.push(with_key_context(context, &index.to_string(), |context| {
                    encode_json2_variant_with_context(value, context, policy)
                })?);
            }
            align_json_array(items, true)
        }
        JsonVariant::Number(JsonNumber::Float(value)) if !value.0.is_finite() => Ok(
            JsonValue::new(JsonVariant::Number(JsonNumber::Float(value))),
        ),
        value => {
            let json = json2_scalar_to_json(value)?;
            encode_json_value_with_context(json, context, policy)
        }
    }
}

fn json2_scalar_to_json(value: JsonVariant) -> Result<Json> {
    Json::try_from(JsonValue::new(value)).map_err(|error| {
        error::InvalidJsonSnafu {
            value: error.to_string(),
        }
        .build()
    })
}

fn encode_json2_variant_with_hint(
    value: JsonVariant,
    hint: &JsonTypeHint,
    context: &mut JsonContext,
    policy: TypeHintMismatchPolicy,
) -> Result<JsonValue> {
    let value = unpack_json2_variant(value)?;
    match &value {
        JsonVariant::Number(JsonNumber::Float(number)) if !number.0.is_finite() => {
            if matches!(
                &hint.data_type,
                ConcreteDataType::Float32(_) | ConcreteDataType::Float64(_)
            ) {
                return Ok(JsonValue::new(value));
            }
        }
        JsonVariant::Object(_) | JsonVariant::Array(_) => {}
        _ => {
            return encode_json_value_with_hint(
                json2_scalar_to_json(value)?,
                hint,
                context,
                policy,
            );
        }
    }

    match policy {
        TypeHintMismatchPolicy::Reject => type_hint_mismatch(hint, context),
        TypeHintMismatchPolicy::CoerceOrNull => {
            let value = coerce_json2_variant_to_type(value, &hint.data_type)?;
            let json = Json::try_from(value).map_err(|error| {
                error::InvalidJsonSnafu {
                    value: error.to_string(),
                }
                .build()
            })?;
            Ok(JsonValue::new(json.into()))
        }
    }
}

fn encode_json_object_with_context<'a>(
    json_object: Map<String, Json>,
    context: &mut JsonContext<'a>,
    policy: TypeHintMismatchPolicy,
) -> Result<JsonValue> {
    let mut object = BTreeMap::new();
    for (key, value) in json_object {
        let value = with_key_context(context, &key, |context| {
            if let Some(hint) = context.type_hint() {
                encode_json_value_with_hint(value, hint, context, policy)
            } else {
                encode_json_value_with_context(value, context, policy)
            }
        })?;

        object.insert(key, value.into_variant());
    }

    fill_missing_type_hints(&mut object, context, policy)?;

    Ok(JsonValue::new(JsonVariant::Object(object)))
}

fn fill_missing_type_hints(
    object: &mut BTreeMap<String, JsonVariant>,
    context: &mut JsonContext,
    policy: TypeHintMismatchPolicy,
) -> Result<()> {
    for hint in &context.settings.type_hints {
        if hint.path.len() > context.path.len() && hint.path.starts_with(&context.path) {
            let depth = context.path.len();
            let key = &hint.path[depth];
            with_key_context(context, key, |context| {
                insert_missing_type_hint(object, context, hint, depth, policy)
            })?;
        }
    }
    Ok(())
}

fn insert_missing_type_hint(
    object: &mut BTreeMap<String, JsonVariant>,
    field_context: &mut JsonContext,
    hint: &JsonTypeHint,
    depth: usize,
    policy: TypeHintMismatchPolicy,
) -> Result<()> {
    let key = &hint.path[depth];
    let is_leaf = depth + 1 == hint.path.len();

    if is_leaf {
        if policy == TypeHintMismatchPolicy::Reject && !object.contains_key(key) {
            object.insert(key.clone(), JsonValue::null().into_variant());
        }
        return Ok(());
    }

    match object.entry(key.clone()) {
        Entry::Occupied(mut entry) => match entry.get_mut() {
            JsonVariant::Object(child) => {
                insert_missing_type_hint(child, field_context, hint, depth + 1, policy)
            }
            _ if policy == TypeHintMismatchPolicy::CoerceOrNull => {
                entry.insert(JsonValue::null().into_variant());
                Ok(())
            }
            _ => error::InvalidJsonSnafu {
                value: format!(
                    "JSON2 type hint path {} expects object at {}",
                    hint.path.join("."),
                    field_context.path.join(".")
                ),
            }
            .fail(),
        },
        Entry::Vacant(_) if policy == TypeHintMismatchPolicy::CoerceOrNull => Ok(()),
        Entry::Vacant(entry) => {
            let mut child = BTreeMap::new();
            insert_missing_type_hint(&mut child, field_context, hint, depth + 1, policy)?;
            entry.insert(JsonVariant::Object(child));
            Ok(())
        }
    }
}

fn encode_json_value_with_hint(
    json: Json,
    hint: &JsonTypeHint,
    context: &mut JsonContext,
    policy: TypeHintMismatchPolicy,
) -> Result<JsonValue> {
    if json.is_null() {
        return Ok(JsonValue::null());
    }

    let json = match (&hint.data_type, json) {
        (ConcreteDataType::String(_), Json::String(value)) => {
            return Ok(value.into());
        }
        (
            ConcreteDataType::Int8(_)
            | ConcreteDataType::Int16(_)
            | ConcreteDataType::Int32(_)
            | ConcreteDataType::Int64(_),
            Json::Number(value),
        ) => {
            if let Some(value) = value.as_i64() {
                return Ok(value.into());
            }
            Json::Number(value)
        }
        (
            ConcreteDataType::UInt8(_)
            | ConcreteDataType::UInt16(_)
            | ConcreteDataType::UInt32(_)
            | ConcreteDataType::UInt64(_),
            Json::Number(value),
        ) => {
            if let Some(value) = value.as_u64() {
                return Ok(value.into());
            }
            Json::Number(value)
        }
        (ConcreteDataType::Float32(_) | ConcreteDataType::Float64(_), Json::Number(value)) => {
            if let Some(value) = value.as_f64() {
                return Ok(value.into());
            }
            Json::Number(value)
        }
        (ConcreteDataType::Boolean(_), Json::Bool(value)) => {
            return Ok(value.into());
        }
        (_, json) => json,
    };

    match policy {
        TypeHintMismatchPolicy::Reject => type_hint_mismatch(hint, context),
        TypeHintMismatchPolicy::CoerceOrNull => {
            let value = coerce_json_value_to_type(json, &hint.data_type);
            let value = Json::try_from(value).map_err(|error| {
                error::InvalidJsonSnafu {
                    value: error.to_string(),
                }
                .build()
            })?;
            Ok(JsonValue::new(value.into()))
        }
    }
}

fn type_hint_mismatch(hint: &JsonTypeHint, context: &JsonContext) -> Result<JsonValue> {
    error::InvalidJsonSnafu {
        value: format!(
            "JSON value at {} does not match JSON2 type hint {}",
            context.path.join("."),
            hint.data_type
        ),
    }
    .fail()
}

/// Coerces a JSON value using the same semantics as JSON2 query projection.
/// Values that cannot be converted become null.
pub(crate) fn coerce_json_value_to_type(value: Json, to_type: &ConcreteDataType) -> Value {
    if value.is_null() {
        return Value::Null;
    }

    if to_type.is_string() {
        let value = match value {
            Json::String(value) => value,
            value => value.to_string(),
        };
        return Value::String(value.into());
    }

    if matches!(to_type, ConcreteDataType::Binary(_)) {
        return Value::Binary(encode_serde_json_as_jsonb(value).into());
    }

    if let Some(struct_type) = to_type.as_struct() {
        let Json::Object(mut object) = value else {
            return Value::Null;
        };
        let values = struct_type
            .fields()
            .iter()
            .map(|field| {
                object
                    .remove(field.name())
                    .map(|value| coerce_json_value_to_type(value, field.data_type()))
                    .unwrap_or(Value::Null)
            })
            .collect::<Vec<_>>();
        return Value::Struct(StructValue::new(values, struct_type.clone()));
    }

    if let Some(list_type) = to_type.as_list() {
        let Json::Array(values) = value else {
            return Value::Null;
        };
        let item_type = list_type.item_type().clone();
        let values = values
            .into_iter()
            .map(|value| coerce_json_value_to_type(value, &item_type))
            .collect::<Vec<_>>();
        return Value::List(ListValue::new(values, Arc::new(item_type)));
    }

    let value = match value {
        Json::Bool(value) => Value::Boolean(value),
        Json::Number(value) => {
            if let Some(value) = value.as_i64() {
                Value::Int64(value)
            } else if let Some(value) = value.as_u64() {
                Value::UInt64(value)
            } else if let Some(value) = value.as_f64() {
                Value::Float64(value.into())
            } else {
                Value::Null
            }
        }
        Json::String(value) => Value::String(value.into()),
        Json::Array(_) | Json::Object(_) | Json::Null => Value::Null,
    };
    to_type.try_cast(value).unwrap_or(Value::Null)
}

pub(crate) fn coerce_json2_variant_to_type(
    value: JsonVariant,
    to_type: &ConcreteDataType,
) -> Result<Value> {
    let value = match value {
        JsonVariant::Null => return Ok(Value::Null),
        JsonVariant::Variant(bytes) => decode_json2_variant(&bytes)?,
        value => value,
    };
    if matches!(value, JsonVariant::Null) {
        return Ok(Value::Null);
    }
    if to_type.is_string() {
        return match value {
            JsonVariant::String(value) => Ok(Value::String(value.into())),
            value => {
                let mut text = String::new();
                write_json2_text(&value, &mut text)?;
                Ok(Value::String(text.into()))
            }
        };
    }
    if matches!(to_type, ConcreteDataType::Binary(_)) {
        return Ok(Value::Binary(encode_json2_projected_variant(value)?.into()));
    }
    if let Some(struct_type) = to_type.as_struct() {
        let JsonVariant::Object(mut object) = value else {
            return Ok(Value::Null);
        };
        let values = struct_type
            .fields()
            .iter()
            .map(|field| {
                coerce_json2_variant_to_type(
                    object.remove(field.name()).unwrap_or(JsonVariant::Null),
                    field.data_type(),
                )
            })
            .collect::<Result<Vec<_>>>()?;
        return Ok(Value::Struct(StructValue::new(values, struct_type.clone())));
    }
    if let Some(list_type) = to_type.as_list() {
        let JsonVariant::Array(values) = value else {
            return Ok(Value::Null);
        };
        let item_type = list_type.item_type().clone();
        let values = values
            .into_iter()
            .map(|value| coerce_json2_variant_to_type(value, &item_type))
            .collect::<Result<Vec<_>>>()?;
        return Ok(Value::List(ListValue::new(values, Arc::new(item_type))));
    }
    let value = match value {
        JsonVariant::Bool(value) => Value::Boolean(value),
        JsonVariant::Number(JsonNumber::NegInt(value)) => Value::Int64(value),
        JsonVariant::Number(JsonNumber::PosInt(value)) => match i64::try_from(value) {
            Ok(value) => Value::Int64(value),
            Err(_) => Value::UInt64(value),
        },
        JsonVariant::Number(JsonNumber::Float(value)) => Value::Float64(value),
        JsonVariant::String(value) => Value::String(value.into()),
        _ => Value::Null,
    };
    Ok(to_type.try_cast(value).unwrap_or(Value::Null))
}

// String projection intentionally renders JSON, but never parses that text back into a value.
pub(crate) fn write_json2_text(value: &JsonVariant, out: &mut String) -> Result<()> {
    match value {
        JsonVariant::Null => out.push_str("null"),
        JsonVariant::Bool(value) => out.push_str(if *value { "true" } else { "false" }),
        JsonVariant::Number(JsonNumber::PosInt(value)) => out.push_str(&value.to_string()),
        JsonVariant::Number(JsonNumber::NegInt(value)) => out.push_str(&value.to_string()),
        JsonVariant::Number(JsonNumber::Float(value)) => {
            if let Some(value) = serde_json::Number::from_f64(value.0) {
                out.push_str(&value.to_string());
            } else {
                out.push_str(&value.0.to_string());
            }
        }
        JsonVariant::String(value) => {
            out.push_str(&serde_json::to_string(value).map_err(|error| {
                error::InvalidJsonSnafu {
                    value: error.to_string(),
                }
                .build()
            })?)
        }
        JsonVariant::Array(values) => {
            out.push('[');
            for (i, value) in values.iter().enumerate() {
                if i > 0 {
                    out.push(',');
                }
                write_json2_text(value, out)?;
            }
            out.push(']');
        }
        JsonVariant::Object(values) => {
            out.push('{');
            for (i, (key, value)) in values.iter().enumerate() {
                if i > 0 {
                    out.push(',');
                }
                write_json2_text(&JsonVariant::String(key.clone()), out)?;
                out.push(':');
                write_json2_text(value, out)?;
            }
            out.push('}');
        }
        JsonVariant::Variant(bytes) => write_json2_text(&decode_json2_variant(bytes)?, out)?,
    }
    Ok(())
}

fn encode_json_array_with_context<'a>(
    json_array: Vec<Json>,
    context: &mut JsonContext<'a>,
    policy: TypeHintMismatchPolicy,
) -> Result<JsonValue> {
    let json_array_len = json_array.len();
    let mut items = Vec::with_capacity(json_array_len);

    for (index, value) in json_array.into_iter().enumerate() {
        let item_value = with_key_context(context, &index.to_string(), |context| {
            encode_json_value_with_context(value, context, policy)
        })?;
        items.push(item_value);
    }

    align_json_array(items, false)
}

fn align_json_array(mut items: Vec<JsonValue>, json2: bool) -> Result<JsonValue> {
    // In specification, it's valid for a JSON array to have different types of items, for example,
    // ["a string", 1]. However, in implementation, the `JsonValue` will be converted to Arrow list
    // array, which requires all items have exactly the same type. So we merge out the maybe
    // different item types to a unified type, and align all the item values to it.

    let merged_item_type = if let Some((first, rests)) = items.split_first() {
        let mut merged = first.json_type().clone();
        for rest in rests.iter().map(|x| x.json_type()) {
            if matches!(merged, JsonNativeType::Variant) {
                break;
            }
            merged.merge(rest);
        }
        Some(merged)
    } else {
        None
    };
    if let Some(unified_item_type) = merged_item_type {
        for item in &mut items {
            if json2 {
                item.try_align_json2(&unified_item_type)?;
            } else {
                item.try_align(&unified_item_type)?;
            }
        }
    }
    let items = items
        .into_iter()
        .map(|x| x.into_variant())
        .collect::<Vec<_>>();
    Ok(JsonValue::new(JsonVariant::Array(items)))
}

/// Helper function to encode a JSON value to a Value and determine its ConcreteDataType with context
fn encode_json_value_with_context(
    json: Json,
    context: &mut JsonContext,
    policy: TypeHintMismatchPolicy,
) -> Result<JsonValue> {
    if context.path.len() >= JSON2_MAX_STRUCTURED_DEPTH
        && matches!(&json, Json::Object(_) | Json::Array(_))
    {
        return Ok(JsonValue::new(JsonVariant::Variant(
            encode_serde_json_as_jsonb(json),
        )));
    }

    match json {
        Json::Null => Ok(JsonValue::null()),
        Json::Bool(b) => Ok(b.into()),
        Json::Number(n) => {
            if let Some(i) = n.as_i64() {
                Ok(i.into())
            } else if let Some(u) = n.as_u64() {
                if u <= i64::MAX as u64 {
                    Ok((u as i64).into())
                } else {
                    Ok(u.into())
                }
            } else if let Some(f) = n.as_f64() {
                Ok(f.into())
            } else {
                // Fallback to string representation
                Ok(n.to_string().into())
            }
        }
        Json::String(s) => Ok(s.into()),
        Json::Array(arr) => encode_json_array_with_context(arr, context, policy),
        Json::Object(obj) => encode_json_object_with_context(obj, context, policy),
    }
}

/// Main decoding function with key path tracking
fn decode_value_with_context(value: Value, context: &mut JsonContext) -> Result<Json> {
    match value {
        Value::Struct(struct_value) => decode_struct_with_context(struct_value, context),
        Value::List(list_value) => decode_list_with_context(list_value, context),
        _ => decode_primitive_value(value),
    }
}

/// Decode a structured value to JSON object
fn decode_struct_with_context<'a>(
    struct_value: StructValue,
    context: &mut JsonContext<'a>,
) -> Result<Json> {
    let mut json_object = Map::with_capacity(struct_value.len());

    let (items, fields) = struct_value.into_parts();

    for (field, field_value) in fields.fields().iter().zip(items) {
        let json_value = with_key_context(context, field.name(), |context| {
            decode_value_with_context(field_value, context)
        })?;
        json_object.insert(field.name().to_string(), json_value);
    }

    Ok(Json::Object(json_object))
}

/// Decode a list value to JSON array
fn decode_list_with_context(list_value: ListValue, context: &mut JsonContext) -> Result<Json> {
    let mut json_array = Vec::with_capacity(list_value.len());

    let data_items = list_value.take_items();

    for (index, item) in data_items.into_iter().enumerate() {
        let json_value = with_key_context(context, &index.to_string(), |context| {
            decode_value_with_context(item, context)
        })?;
        json_array.push(json_value);
    }

    Ok(Json::Array(json_array))
}

/// Decode primitive value to JSON
fn decode_primitive_value(value: Value) -> Result<Json> {
    match value {
        Value::Null => Ok(Json::Null),
        Value::Boolean(b) => Ok(Json::Bool(b)),
        Value::UInt8(v) => Ok(Json::from(v)),
        Value::UInt16(v) => Ok(Json::from(v)),
        Value::UInt32(v) => Ok(Json::from(v)),
        Value::UInt64(v) => Ok(Json::from(v)),
        Value::Int8(v) => Ok(Json::from(v)),
        Value::Int16(v) => Ok(Json::from(v)),
        Value::Int32(v) => Ok(Json::from(v)),
        Value::Int64(v) => Ok(Json::from(v)),
        Value::Float32(v) => Ok(Json::from(v.0)),
        Value::Float64(v) => Ok(Json::from(v.0)),
        Value::String(s) => Ok(Json::String(s.as_utf8().to_string())),
        Value::Binary(b) => serde_json::to_value(b).context(error::SerializeSnafu),
        Value::Date(v) => Ok(Json::from(v.val())),
        Value::Timestamp(v) => serde_json::to_value(v.value()).context(error::SerializeSnafu),
        Value::Time(v) => serde_json::to_value(v.value()).context(error::SerializeSnafu),
        Value::IntervalYearMonth(v) => {
            serde_json::to_value(v.to_i32()).context(error::SerializeSnafu)
        }
        Value::IntervalDayTime(v) => {
            serde_json::to_value(v.to_i64()).context(error::SerializeSnafu)
        }
        Value::IntervalMonthDayNano(v) => {
            serde_json::to_value(v.to_i128()).context(error::SerializeSnafu)
        }
        Value::Duration(v) => serde_json::to_value(v.value()).context(error::SerializeSnafu),
        Value::Decimal128(v) => serde_json::to_value(v.to_string()).context(error::SerializeSnafu),
        Value::Struct(_) | Value::List(_) | Value::Json(_) => {
            // These should be handled by the context-aware functions
            Err(error::InvalidJsonSnafu {
                value: "Structured values should be handled by context-aware decoding".to_string(),
            }
            .build())
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use serde_json::json;

    use super::*;
    use crate::data_type::ConcreteDataType;
    use crate::types::{ListType, StructField, StructType};

    fn struct_field_value<'a>(struct_value: &'a StructValue, field_name: &str) -> &'a Value {
        let index = struct_value
            .struct_type()
            .fields()
            .iter()
            .position(|field| field.name() == field_name)
            .expect("field exists");
        &struct_value.items()[index]
    }

    fn json2_object(value: Value) -> BTreeMap<String, JsonVariant> {
        let Value::Json(value) = value else {
            panic!("expected a JSON2 value");
        };
        let JsonVariant::Object(object) = value.into_variant() else {
            panic!("expected an object");
        };
        object
    }

    fn json2_hint(path: &[&str], data_type: ConcreteDataType) -> JsonTypeHint {
        JsonTypeHint {
            path: path.iter().map(|part| part.to_string()).collect(),
            data_type,
            inverted_index: false,
            skipping_index: None,
            fulltext_index: None,
        }
    }

    #[test]
    fn test_encode_json2_variant_preserves_nonfinite_and_alignment() -> Result<()> {
        let settings = JsonSettings::try_new(
            vec![
                json2_hint(&["typed"], ConcreteDataType::float64_datatype()),
                json2_hint(&["missing", "nested"], ConcreteDataType::int64_datatype()),
            ],
            None,
        )?;
        for number in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY] {
            let payload: JsonVariant = [("value", number)].into();
            let value = JsonVariant::Object(BTreeMap::from([
                ("typed".to_string(), number.into()),
                (
                    "items".to_string(),
                    JsonVariant::Array(vec![number.into(), "text".into()]),
                ),
                (
                    "nested".to_string(),
                    JsonVariant::Variant(encode_json2_variant(payload.clone())?),
                ),
                ("text".to_string(), "NaN".into()),
            ]));
            let actual = json2_object(settings.encode_variant_with_type_hint_mismatch_policy(
                value,
                TypeHintMismatchPolicy::Reject,
            )?);
            assert_eq!(actual["typed"], JsonVariant::from(number));
            assert_eq!(actual["text"], JsonVariant::from("NaN"));
            assert_eq!(actual["nested"], payload);
            assert_eq!(
                actual["missing"],
                JsonVariant::from([("nested", JsonVariant::Null)])
            );
            let JsonVariant::Array(items) = &actual["items"] else {
                panic!("expected aligned array");
            };
            let JsonVariant::Variant(first) = &items[0] else {
                panic!("expected variant item");
            };
            assert_eq!(decode_json2_variant(first)?, number.into());
            let JsonVariant::Variant(second) = &items[1] else {
                panic!("expected variant item");
            };
            assert_eq!(decode_json2_variant(second)?, "text".into());
        }
        let mut deep = JsonVariant::from([("number", f64::NAN)]);
        for _ in 0..JSON2_MAX_STRUCTURED_DEPTH {
            deep = JsonVariant::from([("a", deep)]);
        }
        let encoded = json2_object(
            JsonSettings::default().encode_variant_with_type_hint_mismatch_policy(
                deep,
                TypeHintMismatchPolicy::Reject,
            )?,
        );
        let mut current = &encoded["a"];
        for _ in 1..JSON2_MAX_STRUCTURED_DEPTH {
            let JsonVariant::Object(object) = current else {
                panic!("expected object before depth limit");
            };
            current = &object["a"];
        }
        let JsonVariant::Variant(bytes) = current else {
            panic!("expected JSON2 payload at depth limit");
        };
        assert_eq!(
            decode_json2_variant(bytes)?,
            JsonVariant::from([("number", f64::NAN)])
        );
        Ok(())
    }

    #[test]
    fn test_encode_json2_variant_hint_mismatch_and_reserved_field() -> Result<()> {
        let settings = JsonSettings::try_new(
            vec![
                json2_hint(&["value"], ConcreteDataType::int64_datatype()),
                json2_hint(&["missing", "leaf"], ConcreteDataType::int64_datatype()),
            ],
            None,
        )?;
        let value = || JsonVariant::from([("value", f64::NAN)]);
        assert!(
            settings
                .encode_variant_with_type_hint_mismatch_policy(
                    value(),
                    TypeHintMismatchPolicy::Reject
                )
                .is_err()
        );
        let actual = json2_object(settings.encode_variant_with_type_hint_mismatch_policy(
            value(),
            TypeHintMismatchPolicy::CoerceOrNull,
        )?);
        assert_eq!(actual["value"], JsonVariant::Null);
        // CoerceOrNull preserves missing hinted paths even for new hints.
        assert!(!actual.contains_key("missing"));
        let conflict = JsonVariant::from([("missing", f64::INFINITY)]);
        assert!(
            settings
                .encode_variant_with_type_hint_mismatch_policy(
                    conflict.clone(),
                    TypeHintMismatchPolicy::Reject,
                )
                .is_err()
        );
        let actual = json2_object(settings.encode_variant_with_type_hint_mismatch_policy(
            conflict,
            TypeHintMismatchPolicy::CoerceOrNull,
        )?);
        assert_eq!(actual["missing"], JsonVariant::Null);
        let string_settings = JsonSettings::try_new(
            vec![json2_hint(&["value"], ConcreteDataType::string_datatype())],
            None,
        )?;
        let object = JsonVariant::from([("number", f64::NAN)]);
        let input = JsonVariant::from([("value", object)]);
        assert!(
            string_settings
                .encode_variant_with_type_hint_mismatch_policy(
                    input.clone(),
                    TypeHintMismatchPolicy::Reject,
                )
                .is_err()
        );
        let actual = json2_object(
            string_settings.encode_variant_with_type_hint_mismatch_policy(
                input,
                TypeHintMismatchPolicy::CoerceOrNull,
            )?,
        );
        assert_eq!(actual["value"], JsonVariant::from(r#"{"number":NaN}"#));

        let reserved = JsonVariant::from([(JSON2_REMAINDER_FIELD_NAME, f64::NAN)]);
        assert!(
            settings
                .encode_variant_with_type_hint_mismatch_policy(
                    reserved,
                    TypeHintMismatchPolicy::Reject
                )
                .is_err()
        );
        Ok(())
    }

    #[test]
    fn test_encode_json2_variant_matches_regular_json() -> Result<()> {
        let settings = JsonSettings::try_new(
            vec![
                json2_hint(&["value"], ConcreteDataType::int64_datatype()),
                json2_hint(&["missing", "leaf"], ConcreteDataType::string_datatype()),
            ],
            None,
        )?;
        for policy in [
            TypeHintMismatchPolicy::Reject,
            TypeHintMismatchPolicy::CoerceOrNull,
        ] {
            for value in [
                json!({"value": 1, "items": [2, "x", null], "empty": {}}),
                json!({"value": "invalid", "nested": {"a": [1.5, 2.5]}}),
                json!({"value": {"k": "v"}}),
            ] {
                let expected =
                    settings.encode_with_type_hint_mismatch_policy(value.clone(), policy);
                let actual =
                    settings.encode_variant_with_type_hint_mismatch_policy(value.into(), policy);
                match (expected, actual) {
                    (Ok(expected), Ok(actual)) => assert_eq!(actual, expected),
                    (Err(expected), Err(actual)) => {
                        assert_eq!(actual.to_string(), expected.to_string());
                    }
                    (expected, actual) => panic!("expected {expected:?}, got {actual:?}"),
                }
            }
        }
        Ok(())
    }

    #[test]
    fn test_fulltext_settings_roundtrip() {
        let old =
            r#"{"type_hints":[{"path":["message"],"type":{"String":{}},"inverted_index":false}]}"#;
        let legacy: JsonSettings = serde_json::from_str(old).unwrap();
        assert!(legacy.type_hints()[0].fulltext_index.is_none());
        let mut hints = legacy.type_hints().to_vec();
        hints[0].fulltext_index = Some(crate::schema::FulltextOptions {
            enable: true,
            ..Default::default()
        });
        let settings = JsonSettings::try_new(hints.clone(), Some(0)).unwrap();
        assert_eq!(
            settings,
            serde_json::from_str::<JsonSettings>(&serde_json::to_string(&settings).unwrap())
                .unwrap()
        );
        assert!(!settings.equivalent(&legacy));
        hints[0].data_type = ConcreteDataType::int64_datatype();
        assert!(JsonSettings::try_new(hints, Some(0)).is_err());
    }

    #[test]
    fn test_skipping_index_settings_roundtrip() {
        let old = r#"{"type_hints":[{"path":["service","name"],"type":{"String":{}},"inverted_index":true}]}"#;
        let legacy: JsonSettings = serde_json::from_str(old).unwrap();
        assert!(legacy.type_hints()[0].skipping_index.is_none());
        let mut hints = legacy.type_hints().to_vec();
        hints[0].skipping_index = Some(crate::schema::SkippingIndexOptions::default());
        let settings = JsonSettings::try_new(hints.clone(), Some(0)).unwrap();
        let json = serde_json::to_string(&settings).unwrap();
        assert_eq!(
            settings,
            serde_json::from_str::<JsonSettings>(&json).unwrap()
        );
        assert!(!settings.equivalent(&legacy));
        hints[0].skipping_index.as_mut().unwrap().granularity = 0;
        assert!(JsonSettings::try_new(hints, Some(0)).is_err());
    }

    #[test]
    fn test_json_settings_equivalent() -> Result<()> {
        let hints = vec![
            JsonTypeHint {
                path: vec!["user".to_string(), "name".to_string()],
                data_type: ConcreteDataType::string_datatype(),
                inverted_index: false,
                skipping_index: None,
                fulltext_index: None,
            },
            JsonTypeHint {
                path: vec!["count".to_string()],
                data_type: ConcreteDataType::int64_datatype(),
                inverted_index: false,
                skipping_index: None,
                fulltext_index: None,
            },
        ];
        let settings = JsonSettings::try_new(hints.clone(), Some(10))?;
        let mut reversed = hints.clone();
        reversed.reverse();
        let reordered = JsonSettings::try_new(reversed, Some(10))?;
        assert_ne!(settings, reordered);
        assert!(settings.equivalent(&reordered));
        assert!(reordered.equivalent(&settings));
        assert!(settings.equivalent(&settings));
        assert_eq!(hints, settings.type_hints());
        assert!(JsonSettings::default().equivalent(&JsonSettings::default()));

        for limit in [None, Some(0), Some(11)] {
            assert!(!settings.equivalent(&JsonSettings::try_new(hints.clone(), limit)?));
        }
        assert!(!settings.equivalent(&JsonSettings::try_new(vec![hints[0].clone()], Some(10))?));

        let mut changed = hints.clone();
        changed[0].path = vec!["user".to_string(), "id".to_string()];
        assert!(!settings.equivalent(&JsonSettings::try_new(changed, Some(10))?));

        let mut changed = hints.clone();
        changed[0].data_type = ConcreteDataType::int64_datatype();
        assert!(!settings.equivalent(&JsonSettings::try_new(changed, Some(10))?));

        let mut changed = hints;
        changed[0].inverted_index = true;
        assert!(!settings.equivalent(&JsonSettings::try_new(changed, Some(10))?));
        Ok(())
    }

    #[test]
    fn test_json_settings_deserializes_legacy_type_hint_constraints()
    -> std::result::Result<(), Box<dyn std::error::Error>> {
        let json_str = r#"{
            "type_hints": [
                {
                    "path": ["user", "age"],
                    "type": {
                        "Int64": {}
                    },
                    "nullable": false,
                    "default_constraint": {
                        "Value": {
                            "Int64": 18
                        }
                    },
                    "inverted_index": true
                },
                {
                    "path": ["user", "name"],
                    "type": {
                        "String": {
                            "size_type": "Utf8"
                        }
                    },
                    "nullable": true,
                    "inverted_index": false
                }
            ]
        }"#;

        let deserialized = serde_json::from_str::<JsonSettings>(json_str)?;

        let expected = JsonSettings::try_new(
            vec![
                JsonTypeHint {
                    path: vec!["user".to_string(), "age".to_string()],
                    data_type: ConcreteDataType::int64_datatype(),
                    inverted_index: true,
                    skipping_index: None,
                    fulltext_index: None,
                },
                JsonTypeHint {
                    path: vec!["user".to_string(), "name".to_string()],
                    data_type: ConcreteDataType::string_datatype(),
                    inverted_index: false,
                    skipping_index: None,
                    fulltext_index: None,
                },
            ],
            None,
        )?;
        assert_eq!(deserialized, expected);
        Ok(())
    }

    #[test]
    fn test_json_settings_ser_de() -> std::result::Result<(), Box<dyn std::error::Error>> {
        let type_hints = vec![
            JsonTypeHint {
                path: vec!["user".to_string(), "age".to_string()],
                data_type: ConcreteDataType::int64_datatype(),
                inverted_index: true,
                skipping_index: None,
                fulltext_index: None,
            },
            JsonTypeHint {
                path: vec!["user".to_string(), "name".to_string()],
                data_type: ConcreteDataType::string_datatype(),
                inverted_index: false,
                skipping_index: None,
                fulltext_index: None,
            },
        ];

        for settings in [
            JsonSettings {
                type_hints: type_hints.clone(),
                max_auto_expanded_paths: None,
            },
            JsonSettings {
                type_hints,
                max_auto_expanded_paths: Some(1),
            },
        ] {
            let serialized = serde_json::to_string(&settings)?;
            let deserialized = serde_json::from_str::<JsonSettings>(&serialized)?;
            assert_eq!(settings, deserialized);
        }
        Ok(())
    }

    #[test]
    fn test_json_settings_path_validation() {
        for (path, expected_valid) in [
            (vec![""], false),
            (vec!["", "nested"], false),
            (vec!["nested", ""], false),
            (vec!["nested", "", "leaf"], false),
            (vec!["nested", JSON2_REMAINDER_FIELD_NAME], false),
            (vec!["nested", JSON2_REMAINDER_FIELD_NAME, "leaf"], false),
            (vec!["nested", "leaf"], true),
            (vec![], false),
            (vec![JSON2_REMAINDER_FIELD_NAME], false),
            (vec![JSON2_REMAINDER_FIELD_NAME, "leaf"], false),
        ] {
            for inverted_index in [false, true] {
                let hint = JsonTypeHint {
                    path: path.iter().map(|part| (*part).to_string()).collect(),
                    data_type: ConcreteDataType::string_datatype(),
                    inverted_index,
                    skipping_index: None,
                    fulltext_index: None,
                };
                let serialized = json!({"type_hints": [hint.clone()]});
                assert_eq!(
                    JsonSettings::try_new(vec![hint], None).is_ok(),
                    expected_valid,
                    "path: {path:?}, inverted_index: {inverted_index}"
                );
                assert_eq!(
                    serde_json::from_value::<JsonSettings>(serialized).is_ok(),
                    expected_valid,
                    "path: {path:?}, inverted_index: {inverted_index}"
                );
            }
        }
    }

    #[test]
    fn test_json_settings_reject_invalid_type_hints() {
        for type_hints in [
            json!([{"path": [], "type": {"Int64": {}}, "nullable": true, "inverted_index": false}]),
            json!([
                {"path": ["a"], "type": {"Int64": {}}, "nullable": true, "inverted_index": false},
                {"path": ["a", "b"], "type": {"Int64": {}}, "nullable": true, "inverted_index": false}
            ]),
            json!([{"path": [JSON2_REMAINDER_FIELD_NAME], "type": {"Int64": {}}, "nullable": true, "inverted_index": false}]),
        ] {
            let settings = json!({"type_hints": type_hints});
            assert!(serde_json::from_value::<JsonSettings>(settings).is_err());
        }

        let hint = |path, data_type| JsonTypeHint {
            path,
            data_type,
            inverted_index: false,
            skipping_index: None,
            fulltext_index: None,
        };
        assert!(
            JsonSettings::try_new(
                vec![hint(
                    vec!["nested".to_string(), JSON2_REMAINDER_FIELD_NAME.to_string()],
                    ConcreteDataType::string_datatype(),
                )],
                None,
            )
            .is_err()
        );
        assert!(
            JsonSettings::try_new(
                vec![hint(
                    vec!["nested".to_string(); JSON2_MAX_STRUCTURED_DEPTH + 1],
                    ConcreteDataType::string_datatype(),
                )],
                None,
            )
            .is_err()
        );
        assert!(
            JsonSettings::try_new(
                vec![hint(
                    vec!["date".to_string()],
                    ConcreteDataType::date_datatype(),
                )],
                None,
            )
            .is_err()
        );
    }

    #[test]
    fn test_encode_root_non_object_json() {
        let settings = JsonSettings::default();
        let cases = [
            ("null", Json::Null),
            ("boolean", Json::Bool(true)),
            ("integer", Json::from(42)),
            ("float", Json::from(3.15)),
            ("string", Json::String("hello".to_string())),
            ("array", json!([1, 2, 3])),
            ("mixed array", json!([1, "hello", true, 3.15])),
            ("empty array", json!([])),
        ];

        for (name, json) in cases {
            let err = settings.encode(json).unwrap_err();
            assert!(
                matches!(err, crate::error::Error::UnsupportedJsonType { .. }),
                "{name}: {err:?}"
            );
        }
    }

    #[test]
    fn test_coerce_or_null_on_type_hint_mismatch() -> Result<()> {
        let settings = JsonSettings::try_new(
            vec![JsonTypeHint {
                path: vec!["kind".to_string()],
                data_type: ConcreteDataType::int64_datatype(),
                inverted_index: false,
                skipping_index: None,
                fulltext_index: None,
            }],
            None,
        )?;

        let result = settings
            .encode_with_type_hint_mismatch_policy(
                json!({"kind": "invalid", "message": "kept"}),
                TypeHintMismatchPolicy::CoerceOrNull,
            )?
            .into_json_inner()
            .unwrap();
        let Value::Struct(root) = result else {
            panic!("Expected Struct value");
        };
        assert_eq!(struct_field_value(&root, "kind"), &Value::Null);
        assert_eq!(
            struct_field_value(&root, "message"),
            &Value::String("kept".into())
        );
        Ok(())
    }

    #[test]
    fn test_coerce_or_null_converts_type_hint_values() -> Result<()> {
        let settings = JsonSettings::try_new(
            vec![
                JsonTypeHint {
                    path: vec!["to_string".to_string()],
                    data_type: ConcreteDataType::string_datatype(),
                    inverted_index: false,
                    skipping_index: None,
                    fulltext_index: None,
                },
                JsonTypeHint {
                    path: vec!["to_int".to_string()],
                    data_type: ConcreteDataType::int64_datatype(),
                    inverted_index: false,
                    skipping_index: None,
                    fulltext_index: None,
                },
            ],
            None,
        )?;

        let result = settings
            .encode_with_type_hint_mismatch_policy(
                json!({"to_string": 123, "to_int": "456", "invalid": "value"}),
                TypeHintMismatchPolicy::CoerceOrNull,
            )?
            .into_json_inner()
            .unwrap();
        let Value::Struct(root) = result else {
            panic!("Expected Struct value");
        };
        assert_eq!(
            struct_field_value(&root, "to_string"),
            &Value::String("123".into())
        );
        assert_eq!(struct_field_value(&root, "to_int"), &Value::Int64(456));
        assert_eq!(
            struct_field_value(&root, "invalid"),
            &Value::String("value".into())
        );
        Ok(())
    }

    #[test]
    fn test_coerce_or_null_on_nested_type_hint_structure_mismatch() -> Result<()> {
        let settings = JsonSettings::try_new(
            vec![JsonTypeHint {
                path: vec!["user".to_string(), "age".to_string()],
                data_type: ConcreteDataType::int64_datatype(),
                inverted_index: false,
                skipping_index: None,
                fulltext_index: None,
            }],
            None,
        )?;

        let result = settings
            .encode_with_type_hint_mismatch_policy(
                json!({"user": "invalid", "message": "kept"}),
                TypeHintMismatchPolicy::CoerceOrNull,
            )?
            .into_json_inner()
            .unwrap();
        let Value::Struct(root) = result else {
            panic!("Expected Struct value");
        };
        assert_eq!(struct_field_value(&root, "user"), &Value::Null);
        assert_eq!(
            struct_field_value(&root, "message"),
            &Value::String("kept".into())
        );
        Ok(())
    }

    #[test]
    fn test_encode_rejects_reserved_remainder_field() -> Result<()> {
        let settings = JsonSettings::default();
        let err = settings
            .encode(json!({"!__remainder__!": "user-value"}))
            .unwrap_err();
        assert!(
            err.to_string()
                .contains("root object cannot contain reserved field")
        );

        settings.encode(json!({"nested": {"!__remainder__!": "user-value"}}))?;
        Ok(())
    }

    #[test]
    fn test_encode_json_object() {
        let json = json!({
            "name": "John",
            "age": 30,
            "active": true
        });

        let settings = JsonSettings::default();
        let result = settings.encode(json).unwrap().into_json_inner().unwrap();
        let Value::Struct(result) = result else {
            panic!("Expected Struct value");
        };
        assert_eq!(result.items().len(), 3);

        let items = result.items();
        let struct_type = result.struct_type();

        // Check that we have the expected fields
        let fields = struct_type.fields();
        let field_names: Vec<&str> = fields.iter().map(|f| f.name()).collect();
        assert!(field_names.contains(&"name"));
        assert!(field_names.contains(&"age"));
        assert!(field_names.contains(&"active"));

        // Find and check each field
        for (i, field) in struct_type.fields().iter().enumerate() {
            match field.name() {
                "name" => {
                    assert_eq!(items[i], Value::String("John".into()));
                    assert_eq!(field.data_type(), &ConcreteDataType::string_datatype());
                }
                "age" => {
                    assert_eq!(items[i], Value::Int64(30));
                    assert_eq!(field.data_type(), &ConcreteDataType::int64_datatype());
                }
                "active" => {
                    assert_eq!(items[i], Value::Boolean(true));
                    assert_eq!(field.data_type(), &ConcreteDataType::boolean_datatype());
                }
                _ => panic!("Unexpected field: {}", field.name()),
            }
        }
    }

    #[test]
    fn test_encode_json_nested_object() {
        let json = json!({
            "person": {
                "name": "Alice",
                "age": 25
            },
            "scores": [95, 87, 92]
        });

        let settings = JsonSettings::default();
        let result = settings.encode(json).unwrap().into_json_inner().unwrap();
        let Value::Struct(result) = result else {
            panic!("Expected Struct value");
        };
        assert_eq!(result.items().len(), 2);

        let items = result.items();
        let struct_type = result.struct_type();

        // Check person field (nested struct)
        let person_index = struct_type
            .fields()
            .iter()
            .position(|f| f.name() == "person")
            .unwrap();
        if let Value::Struct(person_struct) = &items[person_index] {
            assert_eq!(person_struct.items().len(), 2);
            let fields = person_struct.struct_type().fields();
            let person_fields: Vec<&str> = fields.iter().map(|f| f.name()).collect();
            assert!(person_fields.contains(&"name"));
            assert!(person_fields.contains(&"age"));
        } else {
            panic!("Expected Struct value for person field");
        }

        // Check scores field (list)
        let scores_index = struct_type
            .fields()
            .iter()
            .position(|f| f.name() == "scores")
            .unwrap();
        if let Value::List(scores_list) = &items[scores_index] {
            assert_eq!(scores_list.items().len(), 3);
            assert_eq!(scores_list.items()[0], Value::Int64(95));
            assert_eq!(scores_list.items()[1], Value::Int64(87));
            assert_eq!(scores_list.items()[2], Value::Int64(92));
        } else {
            panic!("Expected List value for scores field");
        }
    }

    #[test]
    fn test_encode_json_structured() {
        let json = json!({
            "name": "Bob",
            "age": 35
        });

        let settings = JsonSettings::default();
        let result = settings.encode(json).unwrap().into_json_inner().unwrap();

        if let Value::Struct(struct_value) = result {
            assert_eq!(struct_value.items().len(), 2);
            let fields = struct_value.struct_type().fields();
            let field_names: Vec<&str> = fields.iter().map(|f| f.name()).collect();
            assert!(field_names.contains(&"name"));
            assert!(field_names.contains(&"age"));
        } else {
            panic!("Expected Struct value");
        }
    }

    #[test]
    fn test_encode_json_respects_type_hint() -> Result<()> {
        let type_hints = vec![JsonTypeHint {
            path: vec!["age".to_string()],
            data_type: ConcreteDataType::int64_datatype(),
            inverted_index: false,
            skipping_index: None,
            fulltext_index: None,
        }];
        let settings = JsonSettings::try_new(type_hints, None)?;

        let result = settings
            .encode(json!({
                "name": "Alice",
                "age": 42
            }))
            .unwrap()
            .into_json_inner()
            .unwrap();

        let Value::Struct(struct_value) = result else {
            panic!("Expected Struct value");
        };
        assert_eq!(struct_field_value(&struct_value, "age"), &Value::Int64(42));

        let err = settings
            .encode(json!({
                "age": "42"
            }))
            .unwrap_err();
        assert!(err.to_string().contains("does not match JSON2 type hint"));
        Ok(())
    }

    #[test]
    fn test_encode_json_respects_unsigned_type_hint() -> Result<()> {
        let type_hints = vec![JsonTypeHint {
            path: vec!["count".to_string()],
            data_type: ConcreteDataType::uint64_datatype(),
            inverted_index: false,
            skipping_index: None,
            fulltext_index: None,
        }];
        let settings = JsonSettings::try_new(type_hints, None)?;

        let result = settings
            .encode(json!({
                "count": u64::MAX
            }))
            .unwrap()
            .into_json_inner()
            .unwrap();

        let Value::Struct(struct_value) = result else {
            panic!("Expected Struct value");
        };
        assert_eq!(
            struct_field_value(&struct_value, "count"),
            &Value::UInt64(u64::MAX)
        );

        let err = settings
            .encode(json!({
                "count": -1
            }))
            .unwrap_err();
        assert!(err.to_string().contains("does not match JSON2 type hint"));
        Ok(())
    }

    #[test]
    fn test_encode_json_fills_missing_type_hint_with_null() -> Result<()> {
        let type_hints = vec![JsonTypeHint {
            path: vec!["user".to_string(), "age".to_string()],
            data_type: ConcreteDataType::int64_datatype(),
            inverted_index: false,
            skipping_index: None,
            fulltext_index: None,
        }];
        let settings = JsonSettings::try_new(type_hints, None)?;

        let result = settings
            .encode(json!({}))
            .unwrap()
            .into_json_inner()
            .unwrap();

        let Value::Struct(root) = result else {
            panic!("Expected Struct value");
        };
        let Value::Struct(user) = struct_field_value(&root, "user") else {
            panic!("Expected user Struct value");
        };
        assert_eq!(struct_field_value(user, "age"), &Value::Null);
        Ok(())
    }

    #[test]
    fn test_encode_json_fills_missing_nullable_type_hint_with_null() -> Result<()> {
        let type_hints = vec![JsonTypeHint {
            path: vec!["user".to_string(), "name".to_string()],
            data_type: ConcreteDataType::string_datatype(),
            inverted_index: false,
            skipping_index: None,
            fulltext_index: None,
        }];
        let settings = JsonSettings::try_new(type_hints, None)?;

        let result = settings
            .encode(json!({ "user": {} }))
            .unwrap()
            .into_json_inner()
            .unwrap();

        let Value::Struct(root) = result else {
            panic!("Expected Struct value");
        };
        let Value::Struct(user) = struct_field_value(&root, "user") else {
            panic!("Expected user Struct value");
        };
        assert_eq!(struct_field_value(user, "name"), &Value::Null);
        Ok(())
    }

    #[test]
    fn test_encode_json_allows_missing_type_hint() -> Result<()> {
        let type_hints = vec![JsonTypeHint {
            path: vec!["user".to_string(), "age".to_string()],
            data_type: ConcreteDataType::int64_datatype(),
            inverted_index: false,
            skipping_index: None,
            fulltext_index: None,
        }];
        let settings = JsonSettings::try_new(type_hints, None)?;

        settings.encode(json!({}))?;
        Ok(())
    }

    #[test]
    fn test_encode_json_merges_missing_type_hint_prefix() -> Result<()> {
        let type_hints = vec![
            JsonTypeHint {
                path: vec!["user".to_string(), "age".to_string()],
                data_type: ConcreteDataType::int64_datatype(),
                inverted_index: false,
                skipping_index: None,
                fulltext_index: None,
            },
            JsonTypeHint {
                path: vec!["user".to_string(), "name".to_string()],
                data_type: ConcreteDataType::string_datatype(),
                inverted_index: false,
                skipping_index: None,
                fulltext_index: None,
            },
        ];
        let settings = JsonSettings::try_new(type_hints, None)?;

        let result = settings.encode(json!({}))?.into_json_inner().unwrap();

        let Value::Struct(root) = result else {
            panic!("Expected Struct value");
        };
        let Value::Struct(user) = struct_field_value(&root, "user") else {
            panic!("Expected user Struct value");
        };
        assert_eq!(struct_field_value(user, "age"), &Value::Null);
        assert_eq!(struct_field_value(user, "name"), &Value::Null);
        Ok(())
    }

    #[test]
    fn test_json_settings_structured() {
        let json = json!({
            "name": "Eve",
            "score": 95
        });

        let settings = JsonSettings::default();
        let result = settings.encode(json).unwrap().into_json_inner().unwrap();

        if let Value::Struct(struct_value) = result {
            assert_eq!(struct_value.items().len(), 2);
        } else {
            panic!("Expected Struct value");
        }
    }

    #[cfg(test)]
    mod decode_tests {
        use ordered_float::OrderedFloat;
        use serde_json::json;

        use super::*;

        #[test]
        fn test_decode_primitive_values() {
            let settings = JsonSettings::default();

            // Test null
            let result = settings.decode(Value::Null).unwrap();
            assert_eq!(result, Json::Null);

            // Test boolean
            let result = settings.decode(Value::Boolean(true)).unwrap();
            assert_eq!(result, Json::Bool(true));

            // Test integer
            let result = settings.decode(Value::Int64(42)).unwrap();
            assert_eq!(result, Json::from(42));

            // Test float
            let result = settings.decode(Value::Float64(OrderedFloat(3.16))).unwrap();
            assert_eq!(result, Json::from(3.16));

            // Test string
            let result = settings.decode(Value::String("hello".into())).unwrap();
            assert_eq!(result, Json::String("hello".to_string()));
        }

        #[test]
        fn test_decode_struct() {
            let settings = JsonSettings::default();

            let struct_value = StructValue::new(
                vec![
                    Value::String("Alice".into()),
                    Value::Int64(25),
                    Value::Boolean(true),
                ],
                StructType::new(Arc::new(vec![
                    StructField::new(
                        "name".to_string(),
                        ConcreteDataType::string_datatype(),
                        true,
                    ),
                    StructField::new("age".to_string(), ConcreteDataType::int64_datatype(), true),
                    StructField::new(
                        "active".to_string(),
                        ConcreteDataType::boolean_datatype(),
                        true,
                    ),
                ])),
            );

            let result = settings.decode(Value::Struct(struct_value)).unwrap();
            let expected = json!({
                "name": "Alice",
                "age": 25,
                "active": true
            });
            assert_eq!(result, expected);
        }

        #[test]
        fn test_decode_list() {
            let settings = JsonSettings::default();

            let list_value = ListValue::new(
                vec![Value::Int64(1), Value::Int64(2), Value::Int64(3)],
                Arc::new(ConcreteDataType::int64_datatype()),
            );

            let result = settings.decode(Value::List(list_value)).unwrap();
            let expected = json!([1, 2, 3]);
            assert_eq!(result, expected);
        }

        #[test]
        fn test_decode_nested_structure() {
            let settings = JsonSettings::default();

            let inner_struct = StructValue::new(
                vec![Value::String("Alice".into()), Value::Int64(25)],
                StructType::new(Arc::new(vec![
                    StructField::new(
                        "name".to_string(),
                        ConcreteDataType::string_datatype(),
                        true,
                    ),
                    StructField::new("age".to_string(), ConcreteDataType::int64_datatype(), true),
                ])),
            );

            let score_list_item_type = Arc::new(ConcreteDataType::int64_datatype());
            let outer_struct = StructValue::new(
                vec![
                    Value::Struct(inner_struct),
                    Value::List(ListValue::new(
                        vec![Value::Int64(95), Value::Int64(87)],
                        score_list_item_type.clone(),
                    )),
                ],
                StructType::new(Arc::new(vec![
                    StructField::new(
                        "user".to_string(),
                        ConcreteDataType::Struct(StructType::new(Arc::new(vec![
                            StructField::new(
                                "name".to_string(),
                                ConcreteDataType::string_datatype(),
                                true,
                            ),
                            StructField::new(
                                "age".to_string(),
                                ConcreteDataType::int64_datatype(),
                                true,
                            ),
                        ]))),
                        true,
                    ),
                    StructField::new(
                        "scores".to_string(),
                        ConcreteDataType::List(ListType::new(score_list_item_type.clone())),
                        true,
                    ),
                ])),
            );

            let result = settings.decode(Value::Struct(outer_struct)).unwrap();
            let expected = json!({
                "user": {
                    "name": "Alice",
                    "age": 25
                },
                "scores": [95, 87]
            });
            assert_eq!(result, expected);
        }

        #[test]
        fn test_decode_missing_fields() {
            let settings = JsonSettings::default();

            // Struct with missing field (null value)
            let struct_value = StructValue::new(
                vec![
                    Value::String("Bob".into()),
                    Value::Null, // missing age field
                ],
                StructType::new(Arc::new(vec![
                    StructField::new(
                        "name".to_string(),
                        ConcreteDataType::string_datatype(),
                        true,
                    ),
                    StructField::new("age".to_string(), ConcreteDataType::int64_datatype(), true),
                ])),
            );

            let result = settings.decode(Value::Struct(struct_value)).unwrap();
            let expected = json!({
                "name": "Bob",
                "age": null
            });
            assert_eq!(result, expected);
        }
    }
}
