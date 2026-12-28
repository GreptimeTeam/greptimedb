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
//! Generated labels are not capped per set, top-level keys are not length
//! capped, and composite values are not length capped. Map expansion walks one
//! reusable path buffer (appended and truncated per child, never rebuilt per
//! sibling) and is bounded per original map attribute
//! ([`MAX_FLATTENED_LABELS_PER_ATTRIBUTE`]); a nested leaf's generated name is
//! bounded by [`MAX_ATTRIBUTE_LABEL_KEY_LEN`]. Paths that emit nothing are not
//! measured. Recursion depth is bounded by [`MAX_ATTRIBUTE_FLATTEN_DEPTH`] for
//! stack safety.
//!
//! Flattened labels become tag columns on the destination metric table (and, with
//! the metric engine, on the shared physical table). There is no ingest-time
//! switch to restore the previous drop-nested-attributes behaviour.

use std::collections::{BTreeMap, HashMap};
use std::fmt;

use otel_arrow_rust::proto::opentelemetry::common::v1::{AnyValue, KeyValue, any_value};
use serde::ser::{Error as _, SerializeMap, SerializeSeq};
use serde::{Serialize, Serializer};
use session::protocol_ctx::OtlpMetricTranslationStrategy;
use snafu::ensure;

use crate::error::{self, Result};
use crate::otlp::metrics::translate_label_name;

/// Nesting budget shared by `KvlistValue` flattening and the recursive JSON
/// encoder for `ArrayValue` / nested-map contents. Walk depth is carried into
/// JSON encoding so mixed map/array nesting cannot exceed it.
///
/// Both the walk and the encoder recurse over already-decoded protobuf, and
/// this workspace decodes protobuf with prost's `no-recursion-limit` feature
/// (`Cargo.toml`), so nothing upstream bounds nesting: a nesting level costs a
/// few bytes on the wire, and without this budget a small request would
/// overflow the stack instead of failing conversion.
pub(crate) const MAX_ATTRIBUTE_FLATTEN_DEPTH: usize = 16;

/// Maximum leaves one original map attribute expands into. Expanding a map
/// copies the parent path into every child path, so an unbounded map multiplies
/// generated label bytes per input byte. Plain scalars, top-level arrays, and
/// top-level bytes produce a single leaf and are never rejected by this.
pub(crate) const MAX_FLATTENED_LABELS_PER_ATTRIBUTE: usize = 64;

/// Maximum bytes of a nested leaf's generated (translated, possibly prefixed)
/// label name. Top-level scalar, array, and bytes keys are not bounded here.
pub(crate) const MAX_ATTRIBUTE_LABEL_KEY_LEN: usize = 256;

/// Raw bytes a nested path may reach before its label is copied. A generated
/// name character can hide up to four raw bytes (a multi-byte character is
/// escaped to one `_`), so the raw budget is four times the name budget; the
/// name check stays authoritative.
const MAX_ATTRIBUTE_NESTED_PATH_BYTES: usize = MAX_ATTRIBUTE_LABEL_KEY_LEN * 4;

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
/// emitted so the caller can reject the duplicate (exemplars).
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
            let value = encode_label_value(&attr.key, value, depth)?;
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
/// Failures (depth, map expansion limits, duplicates) fall back to the original
/// keys so grouping still has a stable identity; conversion rejects the data
/// point later with the same error.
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
        // Bounds a nested map leaf's generated name, not a top-level key.
        if path.as_str() != original_key {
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
/// stored under it, and the current walk depth. The walk depth is the JSON
/// encoder's starting depth so `KvlistValue` and `ArrayValue` share
/// [`MAX_ATTRIBUTE_FLATTEN_DEPTH`]. Map expansion is bounded per original
/// attribute ([`MAX_FLATTENED_LABELS_PER_ATTRIBUTE`]) and per nested leaf name
/// ([`MAX_ATTRIBUTE_LABEL_KEY_LEN`]).
fn walk_attribute<'v, F>(attr: &'v KeyValue, mut on_leaf: F) -> Result<()>
where
    F: FnMut(String, &'v any_value::Value, usize) -> Result<()>,
{
    let mut produced = 0;
    // One buffer for the whole attribute: children append and truncate instead
    // of copying the parent path, and only leaves copy a path out of it.
    let mut path = String::from(attr.key.as_str());
    walk_value(
        &attr.key,
        &mut path,
        attr.value.as_ref(),
        0,
        &mut produced,
        &mut on_leaf,
    )
}

fn walk_value<'v, F>(
    original_key: &str,
    path: &mut String,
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
                "OTLP attribute `{}` exceeds the nested-attribute depth limit of {MAX_ATTRIBUTE_FLATTEN_DEPTH}",
                path.as_str()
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
                        reason: format!(
                            "OTLP attribute `{}` contains an empty nested key",
                            path.as_str()
                        ),
                    }
                );
                let outer_len = path.len();
                path.push('.');
                path.push_str(&child.key);
                let walked = walk_value(
                    original_key,
                    &mut *path,
                    child.value.as_ref(),
                    next_depth,
                    produced,
                    on_leaf,
                );
                path.truncate(outer_len);
                walked?;
            }
            Ok(())
        }
        leaf => {
            // Only nested leaves copy a generated path, and a path that emitted
            // nothing never reaches here, so both checks are leaf-only.
            if path.as_str() != original_key {
                ensure!(
                    path.len() <= MAX_ATTRIBUTE_NESTED_PATH_BYTES,
                    error::InvalidOtlpMetricInputSnafu {
                        reason: format!(
                            "OTLP attribute `{original_key}` expands into a nested path longer than the {MAX_ATTRIBUTE_NESTED_PATH_BYTES}-byte limit"
                        ),
                    }
                );
            }
            ensure!(
                *produced < MAX_FLATTENED_LABELS_PER_ATTRIBUTE,
                error::InvalidOtlpMetricInputSnafu {
                    reason: format!(
                        "OTLP attribute `{}` expands into more than {MAX_FLATTENED_LABELS_PER_ATTRIBUTE} labels, exceeding the limit of {MAX_FLATTENED_LABELS_PER_ATTRIBUTE}",
                        path.as_str()
                    ),
                }
            );
            *produced += 1;
            on_leaf(path.clone(), leaf, depth)
        }
    }
}

/// Encodes a non-map leaf value. Plain scalars are copied as-is; bytes become
/// hex; arrays and maps become compact JSON.
fn encode_label_value(
    original_key: &str,
    value: &any_value::Value,
    depth: usize,
) -> Result<String> {
    Ok(match value {
        any_value::Value::StringValue(s) => s.clone(),
        any_value::Value::IntValue(v) => v.to_string(),
        any_value::Value::DoubleValue(v) => v.to_string(),
        any_value::Value::BoolValue(v) => v.to_string(),
        any_value::Value::BytesValue(bytes) => hex::encode(bytes),
        any_value::Value::ArrayValue(_) => encode_array_json(original_key, value, depth)?,
        // Maps are expanded by `walk_value` and never reach here; encode them as
        // JSON for completeness.
        any_value::Value::KvlistValue(_) => encode_array_json(original_key, value, depth)?,
    })
}

fn encode_array_json(original_key: &str, value: &any_value::Value, depth: usize) -> Result<String> {
    serde_json::to_string(&JsonAnyValue { value, depth }).map_err(|error| {
        error::InvalidOtlpMetricInputSnafu {
            reason: format!(
                "OTLP attribute `{original_key}` could not be encoded as JSON: {error}"
            ),
        }
        .build()
    })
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
            any_value::Value::BytesValue(bytes) => serializer.serialize_str(&hex::encode(bytes)),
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
    fn keeps_map_expansion_at_the_leaf_limit() {
        let children = (0..MAX_FLATTENED_LABELS_PER_ATTRIBUTE)
            .map(|i| string_kv(&format!("k{i}"), "v"))
            .collect();
        let attrs = vec![kv("map", kvlist_value(children))];
        let labels = flatten(&attrs, OtlpMetricTranslationStrategy::NoTranslation).unwrap();
        assert_eq!(labels.len(), MAX_FLATTENED_LABELS_PER_ATTRIBUTE);
        assert_eq!(labels[0].0, "map.k0");
        assert_eq!(
            labels[MAX_FLATTENED_LABELS_PER_ATTRIBUTE - 1].0,
            format!("map.k{}", MAX_FLATTENED_LABELS_PER_ATTRIBUTE - 1)
        );
    }

    #[test]
    fn rejects_map_expansion_past_the_leaf_limit() {
        let children = (0..=MAX_FLATTENED_LABELS_PER_ATTRIBUTE)
            .map(|i| string_kv(&format!("k{i}"), "v"))
            .collect();
        let attrs = vec![kv("map", kvlist_value(children))];
        let message = flatten(&attrs, OtlpMetricTranslationStrategy::NoTranslation)
            .unwrap_err()
            .to_string();
        assert!(message.contains("exceeding the limit"), "{message}");
    }

    #[test]
    fn keeps_nested_name_at_the_byte_limit() {
        // `"m."` + 254 bytes = a 256-byte generated name.
        let child = "k".repeat(MAX_ATTRIBUTE_LABEL_KEY_LEN - 2);
        let attrs = vec![kv("m", kvlist_value(vec![string_kv(&child, "v")]))];
        let labels = flatten(&attrs, OtlpMetricTranslationStrategy::NoTranslation).unwrap();
        assert_eq!(labels[0].0, format!("m.{child}"));
        assert_eq!(labels[0].0.len(), MAX_ATTRIBUTE_LABEL_KEY_LEN);

        // A deeper path shares the same byte budget.
        let inner = "k".repeat(MAX_ATTRIBUTE_LABEL_KEY_LEN - 4);
        let attrs = vec![kv(
            "a",
            kvlist_value(vec![kv("b", kvlist_value(vec![string_kv(&inner, "v")]))]),
        )];
        let labels = flatten(&attrs, OtlpMetricTranslationStrategy::NoTranslation).unwrap();
        assert_eq!(labels[0].0, format!("a.b.{inner}"));
        assert_eq!(labels[0].0.len(), MAX_ATTRIBUTE_LABEL_KEY_LEN);
    }

    #[test]
    fn rejects_nested_name_past_the_byte_limit() {
        // `"m."` + 255 bytes = a 257-byte generated name.
        let child = "k".repeat(MAX_ATTRIBUTE_LABEL_KEY_LEN - 1);
        let attrs = vec![kv("m", kvlist_value(vec![string_kv(&child, "v")]))];
        let message = flatten(&attrs, OtlpMetricTranslationStrategy::NoTranslation)
            .unwrap_err()
            .to_string();
        assert!(message.contains("key limit"), "{message}");
    }

    #[test]
    fn keeps_escaped_unicode_nested_name() {
        // 255 raw bytes escape to 85 characters, so the 87-byte generated name
        // is accepted even though the raw path is longer than the name budget.
        let child = "界".repeat(85);
        let attrs = vec![kv("m", kvlist_value(vec![string_kv(&child, "v")]))];
        let labels = flatten(
            &attrs,
            OtlpMetricTranslationStrategy::UnderscoreEscapingWithSuffixes,
        )
        .unwrap();
        assert_eq!(labels[0].0, format!("m_{}", "_".repeat(85)));
        assert_eq!(labels[0].0.len(), 87);
    }

    #[test]
    fn rejects_nested_path_past_the_raw_budget() {
        // 1200 raw bytes exceed the four-bytes-per-name-byte budget.
        let child = "界".repeat(400);
        let attrs = vec![kv("m", kvlist_value(vec![string_kv(&child, "v")]))];
        let message = flatten(
            &attrs,
            OtlpMetricTranslationStrategy::UnderscoreEscapingWithSuffixes,
        )
        .unwrap_err()
        .to_string();
        assert!(message.contains("nested path longer"), "{message}");
    }

    #[test]
    fn keeps_non_emitting_long_paths() {
        let long = "k".repeat(8 * 1024);
        let attrs = vec![
            kv(
                "a",
                kvlist_value(vec![KeyValue {
                    key: long.clone(),
                    value: None,
                }]),
            ),
            kv("b", kvlist_value(vec![])),
            kv("c", kvlist_value(vec![kv(&long, kvlist_value(vec![]))])),
            kv(
                "d",
                kvlist_value(vec![
                    string_kv("ok", "v"),
                    KeyValue {
                        key: long,
                        value: None,
                    },
                ]),
            ),
        ];
        let labels = flatten(&attrs, OtlpMetricTranslationStrategy::NoTranslation).unwrap();
        assert_eq!(labels, vec![("d.ok".to_string(), "v".to_string())]);
    }

    #[test]
    fn keeps_large_composite_values() {
        let value = "v".repeat(16 * 1024);
        let attrs = vec![kv(
            "Dimensions",
            kvlist_value(vec![string_kv("InstanceId", &value)]),
        )];
        let labels = flatten(&attrs, OtlpMetricTranslationStrategy::NoTranslation).unwrap();
        assert_eq!(labels, vec![("Dimensions.InstanceId".to_string(), value)]);
    }

    #[test]
    fn accepts_unbounded_scalar_key_and_value() {
        let key = "k".repeat(4 * 1024);
        let value = "v".repeat(16 * 1024);
        let attrs = vec![string_kv(&key, &value)];
        let labels = flatten(&attrs, OtlpMetricTranslationStrategy::NoTranslation).unwrap();
        assert_eq!(labels, vec![(key, value)]);
    }

    #[test]
    fn keeps_long_top_level_array_and_bytes_keys() {
        let array_key = "a".repeat(4 * 1024);
        let bytes_key = "b".repeat(4 * 1024);
        let attrs = vec![
            kv(
                &array_key,
                array_value(vec![any(any_value::Value::IntValue(1))]),
            ),
            kv(&bytes_key, any_value::Value::BytesValue(vec![0xab])),
        ];
        let labels = flatten(&attrs, OtlpMetricTranslationStrategy::NoTranslation).unwrap();
        assert_eq!(
            labels,
            vec![
                (array_key, "[1]".to_string()),
                (bytes_key, "ab".to_string())
            ]
        );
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
    fn deep_child_is_rejected_inside_a_compliant_map() {
        let mut children: Vec<KeyValue> =
            (0..10).map(|i| string_kv(&format!("k{i}"), "v")).collect();
        children.push(kv("deep", nested_kvlist(MAX_ATTRIBUTE_FLATTEN_DEPTH + 1)));
        let attrs = vec![kv("map", kvlist_value(children))];
        let message = flatten(&attrs, OtlpMetricTranslationStrategy::NoTranslation)
            .unwrap_err()
            .to_string();
        assert!(message.contains("depth limit"), "{message}");
    }

    #[test]
    fn keeps_labels_from_each_attribute() {
        let maps: Vec<_> = (0..8)
            .map(|m| {
                kv(
                    &format!("map{m}"),
                    kvlist_value((0..40).map(|i| string_kv(&format!("c{i}"), "v")).collect()),
                )
            })
            .collect();
        let labels = flatten(&maps, OtlpMetricTranslationStrategy::NoTranslation).unwrap();
        assert_eq!(labels.len(), 320);
        assert_eq!(labels[0].0, "map0.c0");
        assert_eq!(labels[319].0, "map7.c39");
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
    fn keeps_attribute_sets_beyond_the_former_label_cap() {
        let labels = flatten(
            &scalar_attrs(257),
            OtlpMetricTranslationStrategy::NoTranslation,
        )
        .unwrap();
        assert_eq!(labels.len(), 257);
        assert_eq!(labels[0].0, "k0");
        assert_eq!(labels[256].0, "k256");

        // 257 labels from five maps, each within the per-map leaf limit.
        let labels = flatten(
            &flattened_attrs(257),
            OtlpMetricTranslationStrategy::NoTranslation,
        )
        .unwrap();
        assert_eq!(labels.len(), 257);
        assert_eq!(labels[0].0, "map0.m0_0");
        assert_eq!(labels[256].0, "map4.m4_0");
    }

    #[test]
    fn keeps_scalars_mixed_with_compliant_maps_beyond_the_former_cap() {
        let mut attrs = scalar_attrs(257);
        attrs.push(kv(
            "Dimensions",
            kvlist_value(vec![string_kv("InstanceId", "i-1"), string_kv("Zone", "z")]),
        ));
        let labels = flatten(&attrs, OtlpMetricTranslationStrategy::NoTranslation).unwrap();
        assert_eq!(labels.len(), 259);
        assert_eq!(labels[257].0, "Dimensions.InstanceId");
        assert_eq!(labels[258].0, "Dimensions.Zone");
    }

    #[test]
    fn keeps_large_bytes_as_hex() {
        let bytes = vec![0xab; 3000];
        let attrs = vec![kv("raw", any_value::Value::BytesValue(bytes))];
        let labels = flatten(&attrs, OtlpMetricTranslationStrategy::NoTranslation).unwrap();
        assert_eq!(labels[0].1.len(), 6000);
        assert!(labels[0].1.chars().all(|c| c == 'a' || c == 'b'));
    }

    #[test]
    fn keeps_large_array_json() {
        let items = (0..4096)
            .map(|i| any(any_value::Value::IntValue(i as i64)))
            .collect();
        let attrs = vec![kv("tags", array_value(items))];
        let labels = flatten(&attrs, OtlpMetricTranslationStrategy::NoTranslation).unwrap();
        assert!(labels[0].1.starts_with("[0,1,2,"), "{}", labels[0].1);
        assert!(labels[0].1.ends_with(",4095]"), "{}", labels[0].1);

        let long = "s".repeat(16 * 1024);
        let attrs = vec![kv(
            "tags",
            array_value(vec![any(any_value::Value::StringValue(long.clone()))]),
        )];
        let labels = flatten(&attrs, OtlpMetricTranslationStrategy::NoTranslation).unwrap();
        assert_eq!(labels[0].1, format!("[\"{long}\"]"));
    }

    #[test]
    fn keeps_large_nested_bytes_as_hex() {
        let attrs = vec![kv(
            "tags",
            array_value(vec![any(any_value::Value::BytesValue(vec![0xab; 3000]))]),
        )];
        let labels = flatten(&attrs, OtlpMetricTranslationStrategy::NoTranslation).unwrap();
        // `["` + 6000 hex chars + `"]`
        assert_eq!(labels[0].1.len(), 6004);
        assert!(labels[0].1.starts_with("[\"abab"), "{}", labels[0].1);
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
    fn grouping_names_match_large_composite_labels() {
        // Names are collected without encoding values, so a large value does
        // not change the layout names.
        let value = "v".repeat(16 * 1024);
        let attrs = vec![kv(
            "Dimensions",
            kvlist_value(vec![string_kv("InstanceId", &value)]),
        )];
        let strategy = OtlpMetricTranslationStrategy::NoTranslation;
        assert_eq!(
            metric_attribute_label_names(&attrs, strategy),
            vec!["Dimensions.InstanceId".to_string()]
        );
        assert_eq!(
            flatten(&attrs, strategy).unwrap(),
            vec![("Dimensions.InstanceId".to_string(), value)]
        );
    }
}
