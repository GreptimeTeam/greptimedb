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
//! compact JSON string under the original key; `BytesValue` becomes hex.
//! Scalar attributes keep their previous naming, values, and last-write-wins
//! on duplicate generated names.
//!
//! Collisions that involve a flattened map, array, or bytes value are rejected.
//! Recursion depth is a single shared budget ([`MAX_ATTRIBUTE_FLATTEN_DEPTH`])
//! across `KvlistValue` flattening and JSON-encoded `ArrayValue` contents: the
//! walk depth is carried into the JSON encoder, so mixed nesting cannot exceed
//! the limit. Per-attribute label count and key/value length of composite
//! output are bounded. The per-set label cap ([`MAX_FLATTENED_LABELS_PER_SET`])
//! applies to the entire attribute set, including plain scalar attributes, not
//! only flattened composite output. Label-level bounds are enforced while
//! walking; the JSON byte bound is enforced while writing, after a nested map's
//! entries are collected for sorting and duplicate detection.
//!
//! Flattened labels become tag columns on the destination metric table (and, with
//! the metric engine, on the shared physical table). There is no ingest-time
//! switch to restore the previous drop-nested-attributes behaviour.

use std::collections::{BTreeMap, HashMap};
use std::fmt;
use std::io;

use otel_arrow_rust::proto::opentelemetry::common::v1::{AnyValue, KeyValue, any_value};
use serde::ser::{Error as _, SerializeMap, SerializeSeq};
use serde::{Serialize, Serializer};
use session::protocol_ctx::OtlpMetricTranslationStrategy;
use snafu::ensure;

use crate::error::{self, Result};
use crate::otlp::metrics::translate_label_name;

/// Shared nesting budget for `KvlistValue` flattening and JSON-encoded
/// `ArrayValue` / nested-map contents. Walk depth is carried into JSON
/// encoding so mixed map/array nesting cannot exceed this limit.
pub(crate) const MAX_ATTRIBUTE_FLATTEN_DEPTH: usize = 16;

/// Maximum labels produced from a single original OTLP attribute.
pub(crate) const MAX_FLATTENED_LABELS_PER_ATTRIBUTE: usize = 64;

/// Maximum distinct generated labels from one attribute set (resource, scope,
/// or data point). This cap applies to the whole set, including plain scalar
/// attributes; it is not limited to flattened composite output.
pub(crate) const MAX_FLATTENED_LABELS_PER_SET: usize = 256;

/// Maximum bytes of a generated (translated, possibly prefixed) label name.
/// Applied to composite output (flattened maps, arrays, bytes), not plain scalars.
pub(crate) const MAX_ATTRIBUTE_LABEL_KEY_LEN: usize = 256;

/// Maximum bytes of a generated composite label value (hex or JSON, or a
/// nested map leaf). Plain scalar strings are not bounded here.
pub(crate) const MAX_ATTRIBUTE_LABEL_VALUE_LEN: usize = 4096;

pub(crate) const OTEL_SCOPE_LABEL_PREFIX: &str = "otel_scope_";

/// True when every present value is a plain scalar (string/int/double/bool or
/// missing). `KvlistValue`, `ArrayValue`, and `BytesValue` need the flattening
/// walk for dotted paths, JSON, or hex encoding.
pub(crate) fn is_plain_scalar_attribute_set(attrs: &[KeyValue]) -> bool {
    !attrs.iter().any(|attr| {
        matches!(
            attr.value.as_ref().and_then(|value| value.value.as_ref()),
            Some(
                any_value::Value::KvlistValue(_)
                    | any_value::Value::ArrayValue(_)
                    | any_value::Value::BytesValue(_)
            )
        )
    })
}

/// Flattens one attribute set into `(label_name, value)` pairs.
///
/// `key_prefix` is prepended after translation (scope attributes use
/// [`OTEL_SCOPE_LABEL_PREFIX`]). Collisions that involve composite output are
/// rejected. When `scalar_last_write_wins` is true, two plain scalars that
/// share a generated name keep last-write-wins; when false, both values are
/// emitted so the caller can reject the duplicate (exemplars). The per-set cap
/// ([`MAX_FLATTENED_LABELS_PER_SET`]) counts every distinct generated label in
/// the set, including plain scalars.
pub(crate) fn flatten_metric_attributes(
    attrs: &[KeyValue],
    strategy: OtlpMetricTranslationStrategy,
    key_prefix: Option<&str>,
    scalar_last_write_wins: bool,
) -> Result<Vec<(String, String)>> {
    let mut names = LabelNames::new(strategy, key_prefix, scalar_last_write_wins);
    let mut labels = Vec::new();
    for attr in attrs {
        walk_attribute(attr, |path, value, depth| {
            let is_composite = is_composite_leaf(&attr.key, &path, value);
            let claimed = names.claim(&attr.key, path, is_composite, labels.len())?;
            let value = encode_label_value(&attr.key, value, is_composite, depth)?;
            if let Some(index) = claimed.replace_index {
                labels[index] = (claimed.name, value);
            } else {
                labels.push((claimed.name, value));
            }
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
    match collect_label_names(attrs, strategy) {
        Ok(names) => names,
        Err(_) => attrs.iter().map(|attr| attr.key.clone()).collect(),
    }
}

fn collect_label_names(
    attrs: &[KeyValue],
    strategy: OtlpMetricTranslationStrategy,
) -> Result<Vec<String>> {
    let mut names = LabelNames::new(strategy, None, true);
    let mut out = Vec::new();
    for attr in attrs {
        walk_attribute(attr, |path, value, _depth| {
            let is_composite = is_composite_leaf(&attr.key, &path, value);
            let claimed = names.claim(&attr.key, path, is_composite, out.len())?;
            if let Some(index) = claimed.replace_index {
                out[index] = claimed.name;
            } else {
                out.push(claimed.name);
            }
            Ok(())
        })?;
    }
    Ok(out)
}

fn is_composite_leaf(original_key: &str, path: &str, value: &any_value::Value) -> bool {
    path != original_key
        || matches!(
            value,
            any_value::Value::ArrayValue(_)
                | any_value::Value::BytesValue(_)
                | any_value::Value::KvlistValue(_)
        )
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
    seen: HashMap<String, SeenLabel>,
    scalar_last_write_wins: bool,
}

struct SeenLabel {
    source: LabelSource,
    is_composite: bool,
    index: usize,
}

struct ClaimedName {
    name: String,
    replace_index: Option<usize>,
}

impl<'a> LabelNames<'a> {
    fn new(
        strategy: OtlpMetricTranslationStrategy,
        key_prefix: Option<&'a str>,
        scalar_last_write_wins: bool,
    ) -> Self {
        Self {
            strategy,
            key_prefix,
            seen: HashMap::new(),
            scalar_last_write_wins,
        }
    }

    fn claim(
        &mut self,
        original_key: &str,
        path: String,
        is_composite: bool,
        next_index: usize,
    ) -> Result<ClaimedName> {
        let mut name = translate_label_name(&path, self.strategy);
        if let Some(prefix) = self.key_prefix {
            name = format!("{prefix}{name}");
        }
        if is_composite {
            ensure!(
                name.len() <= MAX_ATTRIBUTE_LABEL_KEY_LEN,
                error::InvalidOtlpMetricInputSnafu {
                    reason: format!(
                        "OTLP attribute `{original_key}` generated label `{name}` exceeds the {MAX_ATTRIBUTE_LABEL_KEY_LEN}-byte key limit"
                    ),
                }
            );
        }
        let source = LabelSource {
            original_key: original_key.to_string(),
            path,
        };
        if let Some(previous) = self.seen.get(&name) {
            if previous.is_composite || is_composite {
                return error::InvalidOtlpMetricInputSnafu {
                    reason: format!(
                        "duplicate OTLP metric label `{name}` generated from attributes {} and {}",
                        previous.source, source
                    ),
                }
                .fail();
            }
            if !self.scalar_last_write_wins {
                // Keep both values so callers such as exemplars can reject the
                // duplicate generated name (e.g. `http.method` vs `http_method`).
                return Ok(ClaimedName {
                    name,
                    replace_index: None,
                });
            }
            let index = previous.index;
            self.seen.insert(
                name.clone(),
                SeenLabel {
                    source,
                    is_composite,
                    index,
                },
            );
            return Ok(ClaimedName {
                name,
                replace_index: Some(index),
            });
        }
        // Counts every generated name in the set, including plain scalars.
        ensure!(
            self.seen.len() < MAX_FLATTENED_LABELS_PER_SET,
            error::InvalidOtlpMetricInputSnafu {
                reason: format!(
                    "OTLP attribute set flattened into more than {MAX_FLATTENED_LABELS_PER_SET} labels, exceeding the limit of {MAX_FLATTENED_LABELS_PER_SET}"
                ),
            }
        );
        self.seen.insert(
            name.clone(),
            SeenLabel {
                source,
                is_composite,
                index: next_index,
            },
        );
        Ok(ClaimedName {
            name,
            replace_index: None,
        })
    }
}

/// Walks one attribute, calling `on_leaf` with each generated path, the value
/// stored under it, and the current walk depth. Depth and the per-attribute
/// label count are checked as the walk proceeds, so an oversized attribute
/// fails on the first label past the limit. The walk depth is the JSON
/// encoder's starting depth so `KvlistValue` and `ArrayValue` share
/// [`MAX_ATTRIBUTE_FLATTEN_DEPTH`].
fn walk_attribute<'v, F>(attr: &'v KeyValue, mut on_leaf: F) -> Result<()>
where
    F: FnMut(String, &'v any_value::Value, usize) -> Result<()>,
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
    F: FnMut(String, &'v any_value::Value, usize) -> Result<()>,
{
    ensure!(
        depth <= MAX_ATTRIBUTE_FLATTEN_DEPTH,
        error::InvalidOtlpMetricInputSnafu {
            reason: format!(
                "OTLP attribute `{path}` exceeds the nested-attribute depth limit of {MAX_ATTRIBUTE_FLATTEN_DEPTH}"
            ),
        }
    );
    ensure!(
        !path.is_empty(),
        error::InvalidOtlpMetricInputSnafu {
            reason: "OTLP attribute key is empty".to_string(),
        }
    );
    let Some(value) = value.and_then(|value| value.value.as_ref()) else {
        return Ok(());
    };
    match value {
        any_value::Value::KvlistValue(kvlist) => {
            let next_depth = depth + 1;
            for child in &kvlist.values {
                ensure!(
                    !child.key.is_empty(),
                    error::InvalidOtlpMetricInputSnafu {
                        reason: format!("OTLP attribute `{path}` contains an empty nested key"),
                    }
                );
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
            on_leaf(path.to_string(), leaf, depth)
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
/// encoding work that would exceed it. Length bounds apply to composite
/// output only; plain scalar strings are copied as-is.
fn encode_label_value(
    original_key: &str,
    value: &any_value::Value,
    is_composite: bool,
    depth: usize,
) -> Result<String> {
    let encoded = match value {
        any_value::Value::StringValue(s) => {
            if is_composite && s.len() > MAX_ATTRIBUTE_LABEL_VALUE_LEN {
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
        any_value::Value::ArrayValue(_) => encode_array_json(original_key, value, depth)?,
        // Maps are expanded by `walk_value` and never reach here; encode them as
        // JSON for completeness.
        any_value::Value::KvlistValue(_) => encode_array_json(original_key, value, depth)?,
    };
    if is_composite && encoded.len() > MAX_ATTRIBUTE_LABEL_VALUE_LEN {
        return Err(value_limit_error(original_key));
    }
    Ok(encoded)
}

fn encode_array_json(original_key: &str, value: &any_value::Value, depth: usize) -> Result<String> {
    let mut writer = CappedWriter::new(MAX_ATTRIBUTE_LABEL_VALUE_LEN);
    let json = JsonAnyValue { value, depth };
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
/// Maps have sorted keys and duplicate keys are rejected. Bytes are hex
/// strings, missing values are `null`, and non-finite floats become `"NaN"` /
/// `"Infinity"` / `"-Infinity"`. Depth starts at the walk depth of this value
/// so JSON nesting shares [`MAX_ATTRIBUTE_FLATTEN_DEPTH`] with `KvlistValue`.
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
                    if item.key.is_empty() {
                        return Err(S::Error::custom("nested map contains an empty key"));
                    }
                    let inner = item.value.as_ref().and_then(|value| value.value.as_ref());
                    if entries.insert(item.key.as_str(), inner).is_some() {
                        return Err(S::Error::custom(format!(
                            "nested map contains a duplicate key `{}`",
                            item.key
                        )));
                    }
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
        flatten_metric_attributes(attrs, strategy, None, true)
    }

    fn scalar_attrs(count: usize) -> Vec<KeyValue> {
        (0..count)
            .map(|i| string_kv(&format!("k{i}"), "v"))
            .collect()
    }

    fn flattened_attrs(count: usize) -> Vec<KeyValue> {
        let mut attrs = Vec::new();
        let mut remaining = count;
        let mut map_index = 0;
        while remaining > 0 {
            let n = remaining.min(MAX_FLATTENED_LABELS_PER_ATTRIBUTE);
            let children = (0..n)
                .map(|i| string_kv(&format!("m{map_index}_{i}"), "v"))
                .collect();
            attrs.push(kv(&format!("map{map_index}"), kvlist_value(children)));
            remaining -= n;
            map_index += 1;
        }
        attrs
    }

    fn nested_kvlist(depth: usize) -> any_value::Value {
        let mut value = any_value::Value::StringValue("leaf".to_string());
        for level in (0..depth).rev() {
            value = kvlist_value(vec![kv(&format!("k{level}"), value)]);
        }
        value
    }

    /// `maps` kvlist wraps around `arrays` nested arrays around an int leaf.
    /// Walk depth of the array leaf is `maps`; JSON innermost depth is
    /// `maps + arrays`.
    fn mixed_kvlist_then_array(maps: usize, arrays: usize) -> any_value::Value {
        let mut value = any_value::Value::IntValue(1);
        for _ in 0..arrays {
            value = array_value(vec![any(value)]);
        }
        for _ in 0..maps {
            value = kvlist_value(vec![kv("k", value)]);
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
            true,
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
            true,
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
    fn rejects_array_versus_scalar_collision_both_orders() {
        let array = kv(
            "codes",
            array_value(vec![any(any_value::Value::StringValue("a".to_string()))]),
        );
        let scalar = string_kv("codes", "b");
        for attrs in [vec![array.clone(), scalar.clone()], vec![scalar, array]] {
            let message = flatten(&attrs, OtlpMetricTranslationStrategy::NoTranslation)
                .unwrap_err()
                .to_string();
            assert!(
                message.contains("duplicate OTLP metric label `codes`"),
                "{message}"
            );
        }
    }

    #[test]
    fn rejects_bytes_versus_scalar_collision_both_orders() {
        let bytes = kv("raw", any_value::Value::BytesValue(vec![0xab, 0xcd]));
        let scalar = string_kv("raw", "plain");
        for attrs in [vec![bytes.clone(), scalar.clone()], vec![scalar, bytes]] {
            let message = flatten(&attrs, OtlpMetricTranslationStrategy::NoTranslation)
                .unwrap_err()
                .to_string();
            assert!(
                message.contains("duplicate OTLP metric label `raw`"),
                "{message}"
            );
        }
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
    fn accepts_generated_key_length_at_limit() {
        // `"m."` + 254 bytes = 256-byte generated path.
        let child = "k".repeat(MAX_ATTRIBUTE_LABEL_KEY_LEN - 2);
        let attrs = vec![kv("m", kvlist_value(vec![string_kv(&child, "v")]))];
        let labels = flatten(&attrs, OtlpMetricTranslationStrategy::NoTranslation).unwrap();
        assert_eq!(labels[0].0.len(), MAX_ATTRIBUTE_LABEL_KEY_LEN);

        // The limit is on the generated name, including the scope prefix.
        let child = "k".repeat(MAX_ATTRIBUTE_LABEL_KEY_LEN - OTEL_SCOPE_LABEL_PREFIX.len() - 2);
        let attrs = vec![kv("m", kvlist_value(vec![string_kv(&child, "v")]))];
        let labels = flatten_metric_attributes(
            &attrs,
            OtlpMetricTranslationStrategy::NoTranslation,
            Some(OTEL_SCOPE_LABEL_PREFIX),
            true,
        )
        .unwrap();
        assert_eq!(labels[0].0.len(), MAX_ATTRIBUTE_LABEL_KEY_LEN);
        assert!(labels[0].0.starts_with(OTEL_SCOPE_LABEL_PREFIX));
    }

    #[test]
    fn rejects_generated_key_length_limit() {
        // `"m."` + 255 bytes = 257-byte generated path.
        let child = "k".repeat(MAX_ATTRIBUTE_LABEL_KEY_LEN - 1);
        let attrs = vec![kv("m", kvlist_value(vec![string_kv(&child, "v")]))];
        let error = flatten(&attrs, OtlpMetricTranslationStrategy::NoTranslation).unwrap_err();
        assert!(error.to_string().contains("key limit"), "{}", error);

        let child = "k".repeat(MAX_ATTRIBUTE_LABEL_KEY_LEN - OTEL_SCOPE_LABEL_PREFIX.len() - 1);
        let attrs = vec![kv("m", kvlist_value(vec![string_kv(&child, "v")]))];
        let error = flatten_metric_attributes(
            &attrs,
            OtlpMetricTranslationStrategy::NoTranslation,
            Some(OTEL_SCOPE_LABEL_PREFIX),
            true,
        )
        .unwrap_err();
        assert!(error.to_string().contains("key limit"), "{}", error);
    }

    #[test]
    fn rejects_composite_value_length_limit() {
        let value = "v".repeat(MAX_ATTRIBUTE_LABEL_VALUE_LEN + 1);
        let attrs = vec![kv(
            "Dimensions",
            kvlist_value(vec![string_kv("InstanceId", &value)]),
        )];
        let error = flatten(&attrs, OtlpMetricTranslationStrategy::NoTranslation).unwrap_err();
        assert!(error.to_string().contains("value exceeding"), "{}", error);
    }

    #[test]
    fn accepts_unbounded_scalar_key_and_value() {
        let key = "k".repeat(MAX_ATTRIBUTE_LABEL_KEY_LEN + 1);
        let value = "v".repeat(MAX_ATTRIBUTE_LABEL_VALUE_LEN + 1);
        let attrs = vec![string_kv(&key, &value)];
        let labels = flatten(&attrs, OtlpMetricTranslationStrategy::NoTranslation).unwrap();
        assert_eq!(labels, vec![(key, value)]);
    }

    #[test]
    fn grouping_names_follow_scalar_last_write_wins() {
        let attrs = vec![
            string_kv("http.method", "GET"),
            string_kv("http_method", "POST"),
        ];
        let strategy = OtlpMetricTranslationStrategy::UnderscoreEscapingWithSuffixes;
        let flattened: Vec<String> = flatten(&attrs, strategy)
            .unwrap()
            .into_iter()
            .map(|(name, _)| name)
            .collect();
        assert_eq!(flattened, vec!["http_method".to_string()]);
        assert_eq!(metric_attribute_label_names(&attrs, strategy), flattened);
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
        let attrs = vec![kv(
            "Dimensions",
            kvlist_value(vec![string_kv("InstanceId", &value)]),
        )];
        let labels = flatten(&attrs, OtlpMetricTranslationStrategy::NoTranslation).unwrap();
        assert_eq!(labels[0].1.len(), MAX_ATTRIBUTE_LABEL_VALUE_LEN);
    }

    #[test]
    fn scalar_repeated_key_last_write_wins() {
        let attrs = vec![string_kv("host", "first"), string_kv("host", "second")];
        let labels = flatten(&attrs, OtlpMetricTranslationStrategy::NoTranslation).unwrap();
        assert_eq!(labels, vec![("host".to_string(), "second".to_string())]);
    }

    #[test]
    fn scalar_translation_collision_last_write_wins() {
        let attrs = vec![
            string_kv("http.method", "GET"),
            string_kv("http_method", "POST"),
        ];
        let labels = flatten(
            &attrs,
            OtlpMetricTranslationStrategy::UnderscoreEscapingWithSuffixes,
        )
        .unwrap();
        assert_eq!(
            labels,
            vec![("http_method".to_string(), "POST".to_string())]
        );
    }

    #[test]
    fn rejects_empty_attribute_keys() {
        let top_level = vec![string_kv("", "v")];
        let message = flatten(&top_level, OtlpMetricTranslationStrategy::NoTranslation)
            .unwrap_err()
            .to_string();
        assert!(message.contains("empty"), "{message}");

        let empty_child = vec![kv("Dimensions", kvlist_value(vec![string_kv("", "v")]))];
        let message = flatten(&empty_child, OtlpMetricTranslationStrategy::NoTranslation)
            .unwrap_err()
            .to_string();
        assert!(message.contains("empty nested key"), "{message}");

        let empty_parent = vec![kv("", kvlist_value(vec![string_kv("a", "v")]))];
        let message = flatten(&empty_parent, OtlpMetricTranslationStrategy::NoTranslation)
            .unwrap_err()
            .to_string();
        assert!(message.contains("empty"), "{message}");
    }

    #[test]
    fn accepts_attribute_set_label_count_at_limit() {
        let labels = flatten(
            &scalar_attrs(MAX_FLATTENED_LABELS_PER_SET),
            OtlpMetricTranslationStrategy::NoTranslation,
        )
        .unwrap();
        assert_eq!(labels.len(), MAX_FLATTENED_LABELS_PER_SET);

        let labels = flatten(
            &flattened_attrs(MAX_FLATTENED_LABELS_PER_SET),
            OtlpMetricTranslationStrategy::NoTranslation,
        )
        .unwrap();
        assert_eq!(labels.len(), MAX_FLATTENED_LABELS_PER_SET);
    }

    #[test]
    fn rejects_attribute_set_label_count_over_limit() {
        let message = flatten(
            &scalar_attrs(MAX_FLATTENED_LABELS_PER_SET + 1),
            OtlpMetricTranslationStrategy::NoTranslation,
        )
        .unwrap_err()
        .to_string();
        assert!(
            message.contains("attribute set flattened into more than"),
            "{message}"
        );

        let message = flatten(
            &flattened_attrs(MAX_FLATTENED_LABELS_PER_SET + 1),
            OtlpMetricTranslationStrategy::NoTranslation,
        )
        .unwrap_err()
        .to_string();
        assert!(
            message.contains("attribute set flattened into more than"),
            "{message}"
        );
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
    fn array_json_encoding_is_deterministic() {
        let attrs = vec![kv(
            "mixed",
            array_value(vec![
                any(kvlist_value(vec![
                    kv("b", any_value::Value::IntValue(2)),
                    kv("a", any_value::Value::DoubleValue(f64::NAN)),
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
    fn rejects_empty_key_in_array_nested_map() {
        let attrs = vec![kv(
            "mixed",
            array_value(vec![any(kvlist_value(vec![
                string_kv("ok", "v"),
                string_kv("", "v"),
            ]))]),
        )];
        let err = flatten(&attrs, OtlpMetricTranslationStrategy::NoTranslation).unwrap_err();
        assert!(
            matches!(err, error::Error::InvalidOtlpMetricInput { .. }),
            "{err:?}"
        );
        let message = err.to_string();
        assert!(
            message.contains("nested map contains an empty key"),
            "{message}"
        );
    }

    #[test]
    fn rejects_duplicate_keys_in_array_nested_map() {
        let attrs = vec![kv(
            "mixed",
            array_value(vec![any(kvlist_value(vec![
                kv("b", any_value::Value::IntValue(1)),
                kv("b", any_value::Value::IntValue(2)),
            ]))]),
        )];
        let message = flatten(&attrs, OtlpMetricTranslationStrategy::NoTranslation)
            .unwrap_err()
            .to_string();
        assert!(message.contains("duplicate key `b`"), "{message}");
    }

    #[test]
    fn array_json_depth_limit() {
        let mut accepted = any_value::Value::IntValue(1);
        for _ in 0..MAX_ATTRIBUTE_FLATTEN_DEPTH {
            accepted = array_value(vec![any(accepted)]);
        }
        flatten(
            &[kv("deep", accepted)],
            OtlpMetricTranslationStrategy::NoTranslation,
        )
        .unwrap();

        let mut rejected = any_value::Value::IntValue(1);
        for _ in 0..=MAX_ATTRIBUTE_FLATTEN_DEPTH {
            rejected = array_value(vec![any(rejected)]);
        }
        let message = flatten(
            &[kv("deep", rejected)],
            OtlpMetricTranslationStrategy::NoTranslation,
        )
        .unwrap_err()
        .to_string();
        assert!(message.contains("depth limit"), "{message}");
    }

    #[test]
    fn accepts_mixed_kvlist_and_array_nesting_at_limit() {
        // 8 maps + 8 arrays: array leaf at walk depth 8, JSON innermost at 16.
        flatten(
            &[kv(
                "root",
                mixed_kvlist_then_array(8, MAX_ATTRIBUTE_FLATTEN_DEPTH - 8),
            )],
            OtlpMetricTranslationStrategy::NoTranslation,
        )
        .unwrap();
        // 15 maps wrapping one array of a scalar: array at 15, scalar at 16.
        flatten(
            &[kv(
                "root",
                mixed_kvlist_then_array(MAX_ATTRIBUTE_FLATTEN_DEPTH - 1, 1),
            )],
            OtlpMetricTranslationStrategy::NoTranslation,
        )
        .unwrap();
    }

    #[test]
    fn rejects_mixed_kvlist_and_array_nesting_over_limit() {
        // 8 maps + 9 arrays: JSON innermost at 17.
        let message = flatten(
            &[kv(
                "root",
                mixed_kvlist_then_array(8, MAX_ATTRIBUTE_FLATTEN_DEPTH - 8 + 1),
            )],
            OtlpMetricTranslationStrategy::NoTranslation,
        )
        .unwrap_err()
        .to_string();
        assert!(message.contains("depth limit"), "{message}");

        // 16 maps wrapping one array: array at 16, scalar child at 17.
        let message = flatten(
            &[kv(
                "root",
                mixed_kvlist_then_array(MAX_ATTRIBUTE_FLATTEN_DEPTH, 1),
            )],
            OtlpMetricTranslationStrategy::NoTranslation,
        )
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

        let child = "k".repeat(MAX_ATTRIBUTE_LABEL_KEY_LEN);
        let too_long = vec![kv("map", kvlist_value(vec![string_kv(&child, "v")]))];
        assert_eq!(
            metric_attribute_label_names(&too_long, strategy),
            vec!["map".to_string()]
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
