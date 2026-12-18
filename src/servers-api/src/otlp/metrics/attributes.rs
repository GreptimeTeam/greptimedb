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

//! Flatten OTLP metric attributes into Prometheus-style string labels.
//!
//! `KvlistValue` maps are expanded into dotted paths (`Dimensions.InstanceId`)
//! and then passed through [`translate_label_name`]. `ArrayValue` becomes a
//! compact JSON string under the original key; `BytesValue` becomes hex. Scalar
//! attributes are unchanged.
//!
//! Duplicate generated names within one attribute set are rejected. Recursion
//! depth, per-attribute label count, and key/value length are bounded, and the
//! bounds are enforced while walking and encoding so oversized input is
//! rejected before it is fully expanded, cloned, or serialized.

use std::collections::{BTreeMap, HashMap};
use std::fmt;
use std::io;

use otel_arrow_rust::proto::opentelemetry::common::v1::{AnyValue, KeyValue, any_value};
use serde::ser::{Error as _, SerializeMap, SerializeSeq};
use serde::{Serialize, Serializer};
use session::protocol_ctx::OtlpMetricTranslationStrategy;
use snafu::ensure;

use super::translate_label_name;
use crate::error::{self, Result};

/// Maximum nesting of `KvlistValue` / JSON-encoded `ArrayValue` contents.
pub(crate) const MAX_ATTRIBUTE_FLATTEN_DEPTH: usize = 16;

/// Maximum labels produced from a single original OTLP attribute.
pub(crate) const MAX_FLATTENED_LABELS_PER_ATTRIBUTE: usize = 64;

/// Maximum bytes of a generated (translated, possibly prefixed) label name.
pub(crate) const MAX_ATTRIBUTE_LABEL_KEY_LEN: usize = 256;

/// Maximum bytes of a generated label value (scalar string, hex, or JSON).
pub(crate) const MAX_ATTRIBUTE_LABEL_VALUE_LEN: usize = 4096;

pub(crate) const OTEL_SCOPE_LABEL_PREFIX: &str = "otel_scope_";

/// Flattens one attribute set into `(label_name, value)` pairs.
///
/// `key_prefix` is prepended after translation (scope attributes use
/// [`OTEL_SCOPE_LABEL_PREFIX`]). Collisions are detected on the final name.
pub(crate) fn flatten_metric_attributes(
    attrs: &[KeyValue],
    strategy: OtlpMetricTranslationStrategy,
    key_prefix: Option<&str>,
) -> Result<Vec<(String, String)>> {
    let mut names = LabelNames::new(strategy, key_prefix);
    let mut labels = Vec::new();
    for attr in attrs {
        walk_attribute(attr, |path, value| {
            let name = names.claim(&attr.key, path)?;
            let value = encode_label_value(&attr.key, value)?;
            labels.push((name, value));
            Ok(())
        })?;
    }
    Ok(labels)
}

/// Label names that this attribute set will emit, for batch layout grouping.
///
/// This walks names only: values are not cloned, hex-encoded, or serialized.
/// Name-level failures (depth, label count, key length, duplicates) fall back
/// to the original keys so grouping still has a stable identity; conversion
/// rejects the data point later with the same error. Value-limit failures are
/// only detected during conversion, which rejects the data point.
pub(crate) fn metric_attribute_label_names(
    attrs: &[KeyValue],
    strategy: OtlpMetricTranslationStrategy,
) -> Vec<String> {
    match collect_label_names(attrs, strategy, None) {
        Ok(names) => names,
        Err(_) => attrs.iter().map(|attr| attr.key.clone()).collect(),
    }
}

fn collect_label_names(
    attrs: &[KeyValue],
    strategy: OtlpMetricTranslationStrategy,
    key_prefix: Option<&str>,
) -> Result<Vec<String>> {
    let mut names = LabelNames::new(strategy, key_prefix);
    let mut out = Vec::new();
    for attr in attrs {
        walk_attribute(attr, |path, _| {
            out.push(names.claim(&attr.key, path)?);
            Ok(())
        })?;
    }
    Ok(out)
}

/// Where a generated label came from: the original attribute key and, for
/// nested maps, the dotted path inside it.
struct LabelSource {
    original_key: String,
    path: String,
}

impl fmt::Display for LabelSource {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if self.path == self.original_key {
            write!(f, "`{}`", self.path)
        } else {
            write!(f, "`{}` (nested `{}`)", self.original_key, self.path)
        }
    }
}

/// Translates, prefixes, length-checks, and de-duplicates generated label names.
struct LabelNames<'a> {
    strategy: OtlpMetricTranslationStrategy,
    key_prefix: Option<&'a str>,
    seen: HashMap<String, LabelSource>,
}

impl<'a> LabelNames<'a> {
    fn new(strategy: OtlpMetricTranslationStrategy, key_prefix: Option<&'a str>) -> Self {
        Self {
            strategy,
            key_prefix,
            seen: HashMap::new(),
        }
    }

    fn claim(&mut self, original_key: &str, path: String) -> Result<String> {
        let mut name = translate_label_name(&path, self.strategy);
        if let Some(prefix) = self.key_prefix {
            name = format!("{prefix}{name}");
        }
        ensure!(
            name.len() <= MAX_ATTRIBUTE_LABEL_KEY_LEN,
            error::InvalidOtlpMetricInputSnafu {
                reason: format!(
                    "OTLP attribute `{original_key}` generated label `{name}` exceeds the {MAX_ATTRIBUTE_LABEL_KEY_LEN}-byte key limit"
                ),
            }
        );
        let source = LabelSource {
            original_key: original_key.to_string(),
            path,
        };
        if let Some(previous) = self.seen.get(&name) {
            return error::InvalidOtlpMetricInputSnafu {
                reason: format!(
                    "duplicate OTLP metric label `{name}` generated from attributes {previous} and {source}"
                ),
            }
            .fail();
        }
        self.seen.insert(name.clone(), source);
        Ok(name)
    }
}

/// Walks one attribute, calling `on_leaf` with each generated path and the
/// value stored under it. Depth and the per-attribute label count are checked
/// as the walk proceeds, so an oversized attribute fails on the first label
/// past the limit.
fn walk_attribute<'v, F>(attr: &'v KeyValue, mut on_leaf: F) -> Result<()>
where
    F: FnMut(String, &'v any_value::Value) -> Result<()>,
{
    let mut produced = 0;
    walk_value(
        &attr.key,
        &attr.key,
        attr.value.as_ref(),
        0,
        &mut produced,
        &mut on_leaf,
    )
}

fn walk_value<'v, F>(
    original_key: &str,
    path: &str,
    value: Option<&'v AnyValue>,
    depth: usize,
    produced: &mut usize,
    on_leaf: &mut F,
) -> Result<()>
where
    F: FnMut(String, &'v any_value::Value) -> Result<()>,
{
    ensure!(
        depth <= MAX_ATTRIBUTE_FLATTEN_DEPTH,
        error::InvalidOtlpMetricInputSnafu {
            reason: format!(
                "OTLP attribute `{path}` exceeds the nested-attribute depth limit of {MAX_ATTRIBUTE_FLATTEN_DEPTH}"
            ),
        }
    );
    let Some(value) = value.and_then(|value| value.value.as_ref()) else {
        return Ok(());
    };
    match value {
        any_value::Value::KvlistValue(kvlist) => {
            let next_depth = depth + 1;
            for child in &kvlist.values {
                let child_path = format!("{path}.{}", child.key);
                walk_value(
                    original_key,
                    &child_path,
                    child.value.as_ref(),
                    next_depth,
                    produced,
                    on_leaf,
                )?;
            }
            Ok(())
        }
        leaf => {
            ensure!(
                *produced < MAX_FLATTENED_LABELS_PER_ATTRIBUTE,
                error::InvalidOtlpMetricInputSnafu {
                    reason: format!(
                        "OTLP attribute `{original_key}` flattens into more than {MAX_FLATTENED_LABELS_PER_ATTRIBUTE} labels, exceeding the limit of {MAX_FLATTENED_LABELS_PER_ATTRIBUTE}"
                    ),
                }
            );
            *produced += 1;
            on_leaf(path.to_string(), leaf)
        }
    }
}

fn value_limit_error(original_key: &str) -> error::Error {
    error::InvalidOtlpMetricInputSnafu {
        reason: format!(
            "OTLP attribute `{original_key}` generated a value exceeding the {MAX_ATTRIBUTE_LABEL_VALUE_LEN}-byte limit"
        ),
    }
    .build()
}

/// Encodes a non-map leaf value, checking the value limit before any copy or
/// encoding work that would exceed it.
fn encode_label_value(original_key: &str, value: &any_value::Value) -> Result<String> {
    let encoded = match value {
        any_value::Value::StringValue(s) => {
            if s.len() > MAX_ATTRIBUTE_LABEL_VALUE_LEN {
                return Err(value_limit_error(original_key));
            }
            s.clone()
        }
        any_value::Value::IntValue(v) => v.to_string(),
        any_value::Value::DoubleValue(v) => v.to_string(),
        any_value::Value::BoolValue(v) => v.to_string(),
        any_value::Value::BytesValue(bytes) => {
            if bytes.len().saturating_mul(2) > MAX_ATTRIBUTE_LABEL_VALUE_LEN {
                return Err(value_limit_error(original_key));
            }
            hex::encode(bytes)
        }
        any_value::Value::ArrayValue(_) => encode_array_json(original_key, value)?,
        // Maps are expanded by `walk_value` and never reach here; encode them as
        // JSON for completeness.
        any_value::Value::KvlistValue(_) => encode_array_json(original_key, value)?,
    };
    if encoded.len() > MAX_ATTRIBUTE_LABEL_VALUE_LEN {
        return Err(value_limit_error(original_key));
    }
    Ok(encoded)
}

fn encode_array_json(original_key: &str, value: &any_value::Value) -> Result<String> {
    let mut writer = CappedWriter::new(MAX_ATTRIBUTE_LABEL_VALUE_LEN);
    let json = JsonAnyValue { value, depth: 0 };
    if let Err(error) = serde_json::to_writer(&mut writer, &json) {
        if error.is_io() {
            return Err(value_limit_error(original_key));
        }
        return error::InvalidOtlpMetricInputSnafu {
            reason: format!(
                "OTLP attribute `{original_key}` could not be encoded as JSON: {error}"
            ),
        }
        .fail();
    }
    String::from_utf8(writer.buf).map_err(|error| {
        error::InvalidOtlpMetricInputSnafu {
            reason: format!(
                "OTLP attribute `{original_key}` could not be encoded as JSON: {error}"
            ),
        }
        .build()
    })
}

/// A writer that fails as soon as the output would exceed `limit` bytes, so
/// oversized JSON stops serializing instead of being built in full.
struct CappedWriter {
    buf: Vec<u8>,
    limit: usize,
}

impl CappedWriter {
    fn new(limit: usize) -> Self {
        Self {
            buf: Vec::new(),
            limit,
        }
    }
}

impl io::Write for CappedWriter {
    fn write(&mut self, data: &[u8]) -> io::Result<usize> {
        if self.buf.len().saturating_add(data.len()) > self.limit {
            return Err(io::Error::other(
                "generated label value exceeds the byte limit",
            ));
        }
        self.buf.extend_from_slice(data);
        Ok(data.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

/// Serializes an `AnyValue` as JSON straight from the protobuf, without
/// building an intermediate `serde_json::Value` or cloning strings.
///
/// Output matches the previous `serde_json::Value` encoding: maps have sorted
/// keys with the last duplicate winning (`serde_json::Map` without
/// `preserve_order`), bytes are hex strings, missing values are `null`, and
/// non-finite floats become `"NaN"` / `"Infinity"` / `"-Infinity"`.
struct JsonAnyValue<'a> {
    value: &'a any_value::Value,
    depth: usize,
}

impl JsonAnyValue<'_> {
    fn child<'b>(&self, value: &'b any_value::Value) -> JsonAnyValue<'b> {
        JsonAnyValue {
            value,
            depth: self.depth + 1,
        }
    }
}

impl Serialize for JsonAnyValue<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> {
        if self.depth > MAX_ATTRIBUTE_FLATTEN_DEPTH {
            return Err(S::Error::custom(format!(
                "nested value exceeds the nested-attribute depth limit of {MAX_ATTRIBUTE_FLATTEN_DEPTH}"
            )));
        }
        match self.value {
            any_value::Value::StringValue(s) => serializer.serialize_str(s),
            any_value::Value::BoolValue(v) => serializer.serialize_bool(*v),
            any_value::Value::IntValue(v) => serializer.serialize_i64(*v),
            any_value::Value::DoubleValue(v) => serialize_f64(*v, serializer),
            any_value::Value::BytesValue(bytes) => {
                if bytes.len().saturating_mul(2) > MAX_ATTRIBUTE_LABEL_VALUE_LEN {
                    return Err(S::Error::custom(format!(
                        "nested bytes value exceeds the {MAX_ATTRIBUTE_LABEL_VALUE_LEN}-byte value limit"
                    )));
                }
                serializer.serialize_str(&hex::encode(bytes))
            }
            any_value::Value::ArrayValue(array) => {
                let mut seq = serializer.serialize_seq(Some(array.values.len()))?;
                for item in &array.values {
                    match item.value.as_ref() {
                        Some(inner) => seq.serialize_element(&self.child(inner))?,
                        None => seq.serialize_element(&())?,
                    }
                }
                seq.end()
            }
            any_value::Value::KvlistValue(kvlist) => {
                let mut entries = BTreeMap::new();
                for item in &kvlist.values {
                    let inner = item.value.as_ref().and_then(|value| value.value.as_ref());
                    entries.insert(item.key.as_str(), inner);
                }
                let mut map = serializer.serialize_map(Some(entries.len()))?;
                for (key, inner) in entries {
                    match inner {
                        Some(inner) => map.serialize_entry(key, &self.child(inner))?,
                        None => map.serialize_entry(key, &())?,
                    }
                }
                map.end()
            }
        }
    }
}

/// Finite floats become JSON numbers; NaN / ±Inf become strings so encoding
/// cannot fail (JSON has no non-finite numbers).
fn serialize_f64<S: Serializer>(value: f64, serializer: S) -> std::result::Result<S::Ok, S::Error> {
    if value.is_finite() {
        serializer.serialize_f64(value)
    } else if value.is_nan() {
        serializer.serialize_str("NaN")
    } else if value.is_sign_positive() {
        serializer.serialize_str("Infinity")
    } else {
        serializer.serialize_str("-Infinity")
    }
}

#[cfg(test)]
mod tests {
    use otel_arrow_rust::proto::opentelemetry::common::v1::{ArrayValue, KeyValueList};
    use session::protocol_ctx::OtlpMetricTranslationStrategy;

    use super::*;

    fn any(value: any_value::Value) -> AnyValue {
        AnyValue { value: Some(value) }
    }

    fn kv(key: &str, value: any_value::Value) -> KeyValue {
        KeyValue {
            key: key.to_string(),
            value: Some(any(value)),
        }
    }

    fn string_kv(key: &str, value: &str) -> KeyValue {
        kv(key, any_value::Value::StringValue(value.to_string()))
    }

    fn kvlist_value(values: Vec<KeyValue>) -> any_value::Value {
        any_value::Value::KvlistValue(KeyValueList { values })
    }

    fn array_value(values: Vec<AnyValue>) -> any_value::Value {
        any_value::Value::ArrayValue(ArrayValue { values })
    }

    fn flatten(
        attrs: &[KeyValue],
        strategy: OtlpMetricTranslationStrategy,
    ) -> Result<Vec<(String, String)>> {
        flatten_metric_attributes(attrs, strategy, None)
    }

    fn nested_kvlist(depth: usize) -> any_value::Value {
        let mut value = any_value::Value::StringValue("leaf".to_string());
        for level in (0..depth).rev() {
            value = kvlist_value(vec![kv(&format!("k{level}"), value)]);
        }
        value
    }

    #[test]
    fn scalars_are_unchanged() {
        let attrs = vec![
            string_kv("host", "api"),
            kv("count", any_value::Value::IntValue(7)),
            kv("ratio", any_value::Value::DoubleValue(1.5)),
            kv("ok", any_value::Value::BoolValue(true)),
        ];
        let labels = flatten(&attrs, OtlpMetricTranslationStrategy::NoTranslation).unwrap();
        assert_eq!(
            labels,
            vec![
                ("host".to_string(), "api".to_string()),
                ("count".to_string(), "7".to_string()),
                ("ratio".to_string(), "1.5".to_string()),
                ("ok".to_string(), "true".to_string()),
            ]
        );
    }

    #[test]
    fn flattens_multi_level_kvlist() {
        let attrs = vec![kv(
            "a",
            kvlist_value(vec![kv(
                "b",
                kvlist_value(vec![string_kv("c", "v"), string_kv("d", "w")]),
            )]),
        )];
        let labels = flatten(&attrs, OtlpMetricTranslationStrategy::NoTranslation).unwrap();
        assert_eq!(
            labels,
            vec![
                ("a.b.c".to_string(), "v".to_string()),
                ("a.b.d".to_string(), "w".to_string()),
            ]
        );
    }

    #[test]
    fn translates_flattened_paths() {
        let attrs = vec![kv(
            "Dimensions",
            kvlist_value(vec![
                string_kv("InstanceId", "i-123456"),
                string_kv("InstanceType", "m5.large"),
            ]),
        )];

        let no_translation = flatten(&attrs, OtlpMetricTranslationStrategy::NoTranslation).unwrap();
        assert_eq!(
            no_translation,
            vec![
                ("Dimensions.InstanceId".to_string(), "i-123456".to_string()),
                (
                    "Dimensions.InstanceType".to_string(),
                    "m5.large".to_string()
                ),
            ]
        );

        let escaped = flatten(
            &attrs,
            OtlpMetricTranslationStrategy::UnderscoreEscapingWithSuffixes,
        )
        .unwrap();
        assert_eq!(
            escaped,
            vec![
                ("Dimensions_InstanceId".to_string(), "i-123456".to_string()),
                (
                    "Dimensions_InstanceType".to_string(),
                    "m5.large".to_string()
                ),
            ]
        );
    }

    #[test]
    fn scope_prefix_is_applied_after_translation() {
        let attrs = vec![kv(
            "Dimensions",
            kvlist_value(vec![string_kv("InstanceId", "i-1")]),
        )];
        let labels = flatten_metric_attributes(
            &attrs,
            OtlpMetricTranslationStrategy::UnderscoreEscapingWithSuffixes,
            Some(OTEL_SCOPE_LABEL_PREFIX),
        )
        .unwrap();
        assert_eq!(
            labels,
            vec![(
                "otel_scope_Dimensions_InstanceId".to_string(),
                "i-1".to_string()
            )]
        );

        let untranslated = flatten_metric_attributes(
            &attrs,
            OtlpMetricTranslationStrategy::NoTranslation,
            Some(OTEL_SCOPE_LABEL_PREFIX),
        )
        .unwrap();
        assert_eq!(
            untranslated,
            vec![(
                "otel_scope_Dimensions.InstanceId".to_string(),
                "i-1".to_string()
            )]
        );
    }

    #[test]
    fn encodes_array_and_bytes_under_original_key() {
        let attrs = vec![
            kv("codes", array_value(vec![])),
            kv(
                "flags",
                array_value(vec![
                    any(any_value::Value::IntValue(1)),
                    any(any_value::Value::StringValue("ok".to_string())),
                ]),
            ),
            kv("raw", any_value::Value::BytesValue(vec![0xde, 0xad, 0xbe])),
        ];
        let labels = flatten(&attrs, OtlpMetricTranslationStrategy::NoTranslation).unwrap();
        assert_eq!(
            labels,
            vec![
                ("codes".to_string(), "[]".to_string()),
                ("flags".to_string(), r#"[1,"ok"]"#.to_string()),
                ("raw".to_string(), "deadbe".to_string()),
            ]
        );
    }

    #[test]
    fn does_not_flatten_array_elements_by_index() {
        let attrs = vec![kv(
            "Dimensions",
            kvlist_value(vec![kv(
                "tags",
                array_value(vec![
                    any(any_value::Value::StringValue("a".to_string())),
                    any(any_value::Value::StringValue("b".to_string())),
                ]),
            )]),
        )];
        let labels = flatten(&attrs, OtlpMetricTranslationStrategy::NoTranslation).unwrap();
        assert_eq!(
            labels,
            vec![("Dimensions.tags".to_string(), r#"["a","b"]"#.to_string())]
        );
        assert!(labels.iter().all(|(name, _)| !name.contains('0')));
    }

    #[test]
    fn rejects_flat_versus_nested_path_collision() {
        let attrs = vec![
            string_kv("a.b", "x"),
            kv("a", kvlist_value(vec![string_kv("b", "x")])),
        ];
        let error = flatten(&attrs, OtlpMetricTranslationStrategy::NoTranslation).unwrap_err();
        let message = error.to_string();
        assert!(
            message.contains("duplicate OTLP metric label `a.b`"),
            "{message}"
        );
    }

    #[test]
    fn rejects_translation_collision_between_underscore_and_nested() {
        let attrs = vec![
            string_kv("a_b", "x"),
            kv("a", kvlist_value(vec![string_kv("b", "x")])),
        ];
        let error = flatten(
            &attrs,
            OtlpMetricTranslationStrategy::UnderscoreEscapingWithSuffixes,
        )
        .unwrap_err();
        let message = error.to_string();
        assert!(
            message.contains("duplicate OTLP metric label `a_b`"),
            "{message}"
        );
    }

    #[test]
    fn rejects_depth_limit() {
        let attrs = vec![kv("root", nested_kvlist(MAX_ATTRIBUTE_FLATTEN_DEPTH + 1))];
        let error = flatten(&attrs, OtlpMetricTranslationStrategy::NoTranslation).unwrap_err();
        assert!(error.to_string().contains("depth limit"), "{}", error);
    }

    #[test]
    fn accepts_depth_at_limit() {
        let attrs = vec![kv("root", nested_kvlist(MAX_ATTRIBUTE_FLATTEN_DEPTH))];
        flatten(&attrs, OtlpMetricTranslationStrategy::NoTranslation).unwrap();
    }

    #[test]
    fn rejects_flattened_label_count_limit() {
        let children = (0..=MAX_FLATTENED_LABELS_PER_ATTRIBUTE)
            .map(|i| string_kv(&format!("k{i}"), "v"))
            .collect();
        let attrs = vec![kv("map", kvlist_value(children))];
        let error = flatten(&attrs, OtlpMetricTranslationStrategy::NoTranslation).unwrap_err();
        assert!(
            error.to_string().contains("exceeding the limit"),
            "{}",
            error
        );
    }

    #[test]
    fn rejects_generated_key_length_limit() {
        let key = "k".repeat(MAX_ATTRIBUTE_LABEL_KEY_LEN + 1);
        let attrs = vec![string_kv(&key, "v")];
        let error = flatten(&attrs, OtlpMetricTranslationStrategy::NoTranslation).unwrap_err();
        assert!(error.to_string().contains("key limit"), "{}", error);
    }

    #[test]
    fn rejects_value_length_limit() {
        let value = "v".repeat(MAX_ATTRIBUTE_LABEL_VALUE_LEN + 1);
        let attrs = vec![string_kv("k", &value)];
        let error = flatten(&attrs, OtlpMetricTranslationStrategy::NoTranslation).unwrap_err();
        assert!(error.to_string().contains("value exceeding"), "{}", error);
    }

    #[test]
    fn grouping_names_match_flattened_labels() {
        let attrs = vec![kv(
            "Dimensions",
            kvlist_value(vec![
                string_kv("InstanceId", "i-1"),
                string_kv("InstanceType", "m5.large"),
            ]),
        )];
        let strategy = OtlpMetricTranslationStrategy::UnderscoreEscapingWithSuffixes;
        assert_eq!(
            metric_attribute_label_names(&attrs, strategy),
            vec![
                "Dimensions_InstanceId".to_string(),
                "Dimensions_InstanceType".to_string()
            ]
        );
    }

    #[test]
    fn duplicate_error_names_flat_and_nested_sources() {
        let attrs = vec![
            string_kv("a.b", "x"),
            kv("a", kvlist_value(vec![string_kv("b", "y")])),
        ];
        let error = flatten(&attrs, OtlpMetricTranslationStrategy::NoTranslation).unwrap_err();
        let message = error.to_string();
        assert!(
            message.contains(
                "duplicate OTLP metric label `a.b` generated from attributes `a.b` and `a` (nested `a.b`)"
            ),
            "{message}"
        );
    }

    #[test]
    fn duplicate_error_names_nested_then_flat_sources() {
        let attrs = vec![
            kv("a", kvlist_value(vec![string_kv("b", "y")])),
            string_kv("a_b", "x"),
        ];
        let error = flatten(
            &attrs,
            OtlpMetricTranslationStrategy::UnderscoreEscapingWithSuffixes,
        )
        .unwrap_err();
        let message = error.to_string();
        assert!(
            message.contains(
                "duplicate OTLP metric label `a_b` generated from attributes `a` (nested `a.b`) and `a_b`"
            ),
            "{message}"
        );
    }

    #[test]
    fn label_count_limit_fails_before_walking_remaining_children() {
        // The child after the limit is deeper than the depth limit; failing on
        // the label count first shows the walk stops at the 65th label.
        let mut children: Vec<KeyValue> = (0..=MAX_FLATTENED_LABELS_PER_ATTRIBUTE)
            .map(|i| string_kv(&format!("k{i}"), "v"))
            .collect();
        children.push(kv("deep", nested_kvlist(MAX_ATTRIBUTE_FLATTEN_DEPTH + 1)));
        let attrs = vec![kv("map", kvlist_value(children))];
        let message = flatten(&attrs, OtlpMetricTranslationStrategy::NoTranslation)
            .unwrap_err()
            .to_string();
        assert!(message.contains("exceeding the limit"), "{message}");
        assert!(!message.contains("depth limit"), "{message}");
    }

    #[test]
    fn accepts_label_count_at_limit() {
        let children = (0..MAX_FLATTENED_LABELS_PER_ATTRIBUTE)
            .map(|i| string_kv(&format!("k{i}"), "v"))
            .collect();
        let attrs = vec![kv("map", kvlist_value(children))];
        let labels = flatten(&attrs, OtlpMetricTranslationStrategy::NoTranslation).unwrap();
        assert_eq!(labels.len(), MAX_FLATTENED_LABELS_PER_ATTRIBUTE);
    }

    #[test]
    fn label_count_limit_is_per_attribute() {
        let children = |prefix: &str| {
            (0..MAX_FLATTENED_LABELS_PER_ATTRIBUTE)
                .map(|i| string_kv(&format!("{prefix}{i}"), "v"))
                .collect()
        };
        let attrs = vec![
            kv("first", kvlist_value(children("a"))),
            kv("second", kvlist_value(children("b"))),
        ];
        let labels = flatten(&attrs, OtlpMetricTranslationStrategy::NoTranslation).unwrap();
        assert_eq!(labels.len(), 2 * MAX_FLATTENED_LABELS_PER_ATTRIBUTE);
    }

    #[test]
    fn string_value_limit_is_inclusive() {
        let value = "v".repeat(MAX_ATTRIBUTE_LABEL_VALUE_LEN);
        let attrs = vec![string_kv("k", &value)];
        let labels = flatten(&attrs, OtlpMetricTranslationStrategy::NoTranslation).unwrap();
        assert_eq!(labels[0].1.len(), MAX_ATTRIBUTE_LABEL_VALUE_LEN);
    }

    #[test]
    fn bytes_value_limit_is_checked_before_hex_encoding() {
        let at_limit = vec![kv(
            "raw",
            any_value::Value::BytesValue(vec![0xab; MAX_ATTRIBUTE_LABEL_VALUE_LEN / 2]),
        )];
        let labels = flatten(&at_limit, OtlpMetricTranslationStrategy::NoTranslation).unwrap();
        assert_eq!(labels[0].1.len(), MAX_ATTRIBUTE_LABEL_VALUE_LEN);

        let over_limit = vec![kv(
            "raw",
            any_value::Value::BytesValue(vec![0xab; MAX_ATTRIBUTE_LABEL_VALUE_LEN / 2 + 1]),
        )];
        let message = flatten(&over_limit, OtlpMetricTranslationStrategy::NoTranslation)
            .unwrap_err()
            .to_string();
        assert!(message.contains("value exceeding"), "{message}");
    }

    #[test]
    fn array_json_limit_is_enforced_while_writing() {
        // `["..."]` adds four bytes around the string.
        let fits = "s".repeat(MAX_ATTRIBUTE_LABEL_VALUE_LEN - 4);
        let attrs = vec![kv(
            "tags",
            array_value(vec![any(any_value::Value::StringValue(fits))]),
        )];
        let labels = flatten(&attrs, OtlpMetricTranslationStrategy::NoTranslation).unwrap();
        assert_eq!(labels[0].1.len(), MAX_ATTRIBUTE_LABEL_VALUE_LEN);

        let too_long = "s".repeat(MAX_ATTRIBUTE_LABEL_VALUE_LEN - 3);
        let attrs = vec![kv(
            "tags",
            array_value(vec![any(any_value::Value::StringValue(too_long))]),
        )];
        let message = flatten(&attrs, OtlpMetricTranslationStrategy::NoTranslation)
            .unwrap_err()
            .to_string();
        assert!(message.contains("value exceeding"), "{message}");

        // Many small elements overflow the cap too.
        let items = (0..MAX_ATTRIBUTE_LABEL_VALUE_LEN)
            .map(|i| any(any_value::Value::IntValue(i as i64)))
            .collect();
        let attrs = vec![kv("tags", array_value(items))];
        let message = flatten(&attrs, OtlpMetricTranslationStrategy::NoTranslation)
            .unwrap_err()
            .to_string();
        assert!(message.contains("value exceeding"), "{message}");
    }

    #[test]
    fn capped_writer_stops_at_limit() {
        use std::io::Write;

        let mut writer = CappedWriter::new(4);
        writer.write_all(b"ab").unwrap();
        writer.write_all(b"cd").unwrap();
        assert!(writer.write_all(b"e").is_err());
        assert_eq!(writer.buf, b"abcd");
    }

    #[test]
    fn array_nested_bytes_limit_is_checked_before_hex_encoding() {
        let attrs = vec![kv(
            "tags",
            array_value(vec![any(any_value::Value::BytesValue(vec![
                0;
                MAX_ATTRIBUTE_LABEL_VALUE_LEN
                    / 2
                    + 1
            ]))]),
        )];
        let message = flatten(&attrs, OtlpMetricTranslationStrategy::NoTranslation)
            .unwrap_err()
            .to_string();
        assert!(message.contains("byte value limit"), "{message}");
    }

    #[test]
    fn array_json_encoding_is_unchanged() {
        let attrs = vec![kv(
            "mixed",
            array_value(vec![
                any(kvlist_value(vec![
                    kv("b", any_value::Value::IntValue(1)),
                    kv("a", any_value::Value::DoubleValue(f64::NAN)),
                    kv("b", any_value::Value::IntValue(2)),
                    KeyValue {
                        key: "c".to_string(),
                        value: None,
                    },
                ])),
                AnyValue { value: None },
                any(any_value::Value::DoubleValue(f64::INFINITY)),
                any(any_value::Value::DoubleValue(f64::NEG_INFINITY)),
                any(any_value::Value::DoubleValue(1.5)),
                any(any_value::Value::BoolValue(false)),
                any(any_value::Value::BytesValue(vec![0x01, 0xff])),
                any(array_value(vec![any(any_value::Value::StringValue(
                    "q\"uote".to_string(),
                ))])),
            ]),
        )];
        let labels = flatten(&attrs, OtlpMetricTranslationStrategy::NoTranslation).unwrap();
        assert_eq!(
            labels,
            vec![(
                "mixed".to_string(),
                r#"[{"a":"NaN","b":2,"c":null},null,"Infinity","-Infinity",1.5,false,"01ff",["q\"uote"]]"#
                    .to_string()
            )]
        );
    }

    #[test]
    fn array_json_depth_limit() {
        let mut value = any_value::Value::IntValue(1);
        for _ in 0..=MAX_ATTRIBUTE_FLATTEN_DEPTH {
            value = array_value(vec![any(value)]);
        }
        let attrs = vec![kv("deep", value)];
        let message = flatten(&attrs, OtlpMetricTranslationStrategy::NoTranslation)
            .unwrap_err()
            .to_string();
        assert!(message.contains("depth limit"), "{message}");
    }

    #[test]
    fn grouping_names_match_flattened_labels_for_all_value_kinds() {
        let attrs = vec![
            string_kv("host", "api"),
            kv("count", any_value::Value::IntValue(7)),
            kv("raw", any_value::Value::BytesValue(vec![1, 2])),
            kv(
                "tags",
                array_value(vec![any(any_value::Value::StringValue("a".to_string()))]),
            ),
            kv(
                "Dimensions",
                kvlist_value(vec![
                    string_kv("InstanceId", "i-1"),
                    kv("Inner", kvlist_value(vec![string_kv("Zone", "z")])),
                ]),
            ),
            KeyValue {
                key: "empty".to_string(),
                value: None,
            },
        ];
        for strategy in [
            OtlpMetricTranslationStrategy::NoTranslation,
            OtlpMetricTranslationStrategy::UnderscoreEscapingWithSuffixes,
        ] {
            let flattened: Vec<String> = flatten(&attrs, strategy)
                .unwrap()
                .into_iter()
                .map(|(name, _)| name)
                .collect();
            assert_eq!(metric_attribute_label_names(&attrs, strategy), flattened);
        }
    }

    #[test]
    fn grouping_names_apply_scope_prefix_like_flattening() {
        let attrs = vec![kv(
            "Dimensions",
            kvlist_value(vec![string_kv("InstanceId", "i-1")]),
        )];
        let strategy = OtlpMetricTranslationStrategy::UnderscoreEscapingWithSuffixes;
        let flattened: Vec<String> =
            flatten_metric_attributes(&attrs, strategy, Some(OTEL_SCOPE_LABEL_PREFIX))
                .unwrap()
                .into_iter()
                .map(|(name, _)| name)
                .collect();
        assert_eq!(
            collect_label_names(&attrs, strategy, Some(OTEL_SCOPE_LABEL_PREFIX)).unwrap(),
            flattened
        );
    }

    #[test]
    fn grouping_names_fall_back_to_original_keys_on_name_errors() {
        let strategy = OtlpMetricTranslationStrategy::NoTranslation;
        let duplicate = vec![
            string_kv("a.b", "x"),
            kv("a", kvlist_value(vec![string_kv("b", "x")])),
        ];
        assert_eq!(
            metric_attribute_label_names(&duplicate, strategy),
            vec!["a.b".to_string(), "a".to_string()]
        );

        let too_deep = vec![kv("root", nested_kvlist(MAX_ATTRIBUTE_FLATTEN_DEPTH + 1))];
        assert_eq!(
            metric_attribute_label_names(&too_deep, strategy),
            vec!["root".to_string()]
        );

        let too_many = vec![kv(
            "map",
            kvlist_value(
                (0..=MAX_FLATTENED_LABELS_PER_ATTRIBUTE)
                    .map(|i| string_kv(&format!("k{i}"), "v"))
                    .collect(),
            ),
        )];
        assert_eq!(
            metric_attribute_label_names(&too_many, strategy),
            vec!["map".to_string()]
        );

        let long_key = "k".repeat(MAX_ATTRIBUTE_LABEL_KEY_LEN + 1);
        let too_long = vec![string_kv(&long_key, "v")];
        assert_eq!(
            metric_attribute_label_names(&too_long, strategy),
            vec![long_key]
        );
    }

    #[test]
    fn grouping_names_do_not_encode_values() {
        // Names are collected without converting values, so an oversized value
        // does not change the layout names; conversion rejects it later.
        let value = "v".repeat(MAX_ATTRIBUTE_LABEL_VALUE_LEN + 1);
        let attrs = vec![kv(
            "Dimensions",
            kvlist_value(vec![string_kv("InstanceId", &value)]),
        )];
        let strategy = OtlpMetricTranslationStrategy::NoTranslation;
        assert_eq!(
            metric_attribute_label_names(&attrs, strategy),
            vec!["Dimensions.InstanceId".to_string()]
        );
        assert!(flatten(&attrs, strategy).is_err());
    }
}
