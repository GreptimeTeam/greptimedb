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
//! depth, per-attribute label count, and key/value length are bounded.

use std::collections::HashMap;

use otel_arrow_rust::proto::opentelemetry::common::v1::{AnyValue, KeyValue, any_value};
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
    let mut labels = Vec::new();
    let mut seen = HashMap::new();
    for attr in attrs {
        let mut produced = Vec::new();
        flatten_value(&attr.key, attr.value.as_ref(), 0, &mut produced)?;
        ensure!(
            produced.len() <= MAX_FLATTENED_LABELS_PER_ATTRIBUTE,
            error::InvalidOtlpMetricInputSnafu {
                reason: format!(
                    "OTLP attribute `{}` flattened into {} labels, exceeding the limit of {}",
                    attr.key,
                    produced.len(),
                    MAX_FLATTENED_LABELS_PER_ATTRIBUTE
                ),
            }
        );
        for (path, value) in produced {
            let mut name = translate_label_name(&path, strategy);
            if let Some(prefix) = key_prefix {
                name = format!("{prefix}{name}");
            }
            ensure!(
                name.len() <= MAX_ATTRIBUTE_LABEL_KEY_LEN,
                error::InvalidOtlpMetricInputSnafu {
                    reason: format!(
                        "OTLP attribute `{}` generated label `{}` exceeds the {}-byte key limit",
                        attr.key, name, MAX_ATTRIBUTE_LABEL_KEY_LEN
                    ),
                }
            );
            ensure!(
                value.len() <= MAX_ATTRIBUTE_LABEL_VALUE_LEN,
                error::InvalidOtlpMetricInputSnafu {
                    reason: format!(
                        "OTLP attribute `{}` generated a value exceeding the {}-byte limit",
                        attr.key, MAX_ATTRIBUTE_LABEL_VALUE_LEN
                    ),
                }
            );
            if let Some(previous) = seen.insert(name.clone(), path.clone()) {
                return error::InvalidOtlpMetricInputSnafu {
                    reason: format!(
                        "duplicate OTLP metric label `{name}` generated from attributes `{previous}` and `{path}`"
                    ),
                }
                .fail();
            }
            labels.push((name, value));
        }
    }
    Ok(labels)
}

/// Label names that this attribute set will emit, for batch layout grouping.
///
/// Flattening errors fall back to the original keys so grouping still has a
/// stable identity; conversion rejects the data point later with the same error.
pub(crate) fn metric_attribute_label_names(
    attrs: &[KeyValue],
    strategy: OtlpMetricTranslationStrategy,
) -> Vec<String> {
    match flatten_metric_attributes(attrs, strategy, None) {
        Ok(labels) => labels.into_iter().map(|(name, _)| name).collect(),
        Err(_) => attrs.iter().map(|attr| attr.key.clone()).collect(),
    }
}

fn flatten_value(
    path: &str,
    value: Option<&AnyValue>,
    depth: usize,
    out: &mut Vec<(String, String)>,
) -> Result<()> {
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
        any_value::Value::StringValue(s) => out.push((path.to_string(), s.clone())),
        any_value::Value::IntValue(v) => out.push((path.to_string(), v.to_string())),
        any_value::Value::DoubleValue(v) => out.push((path.to_string(), v.to_string())),
        any_value::Value::BoolValue(v) => out.push((path.to_string(), v.to_string())),
        any_value::Value::BytesValue(bytes) => out.push((path.to_string(), hex::encode(bytes))),
        any_value::Value::ArrayValue(_) => {
            let json = json_from_any(value, depth)?;
            let encoded = serde_json::to_string(&json).map_err(|error| {
                error::InvalidOtlpMetricInputSnafu {
                    reason: format!(
                        "OTLP attribute `{path}` could not be encoded as JSON: {error}"
                    ),
                }
                .build()
            })?;
            out.push((path.to_string(), encoded));
        }
        any_value::Value::KvlistValue(kvlist) => {
            let next_depth = depth + 1;
            for child in &kvlist.values {
                let child_path = format!("{path}.{}", child.key);
                flatten_value(&child_path, child.value.as_ref(), next_depth, out)?;
            }
        }
    }
    Ok(())
}

fn json_from_any(value: &any_value::Value, depth: usize) -> Result<serde_json::Value> {
    ensure!(
        depth <= MAX_ATTRIBUTE_FLATTEN_DEPTH,
        error::InvalidOtlpMetricInputSnafu {
            reason: format!(
                "OTLP attribute JSON encoding exceeds the nested-attribute depth limit of {MAX_ATTRIBUTE_FLATTEN_DEPTH}"
            ),
        }
    );
    match value {
        any_value::Value::StringValue(s) => Ok(serde_json::Value::String(s.clone())),
        any_value::Value::BoolValue(v) => Ok(serde_json::Value::Bool(*v)),
        any_value::Value::IntValue(v) => Ok(serde_json::Value::Number((*v).into())),
        any_value::Value::DoubleValue(v) => Ok(json_from_f64(*v)),
        any_value::Value::BytesValue(bytes) => Ok(serde_json::Value::String(hex::encode(bytes))),
        any_value::Value::ArrayValue(array) => {
            let next_depth = depth + 1;
            let values = array
                .values
                .iter()
                .map(|item| match item.value.as_ref() {
                    Some(inner) => json_from_any(inner, next_depth),
                    None => Ok(serde_json::Value::Null),
                })
                .collect::<Result<Vec<_>>>()?;
            Ok(serde_json::Value::Array(values))
        }
        any_value::Value::KvlistValue(kvlist) => {
            let next_depth = depth + 1;
            let mut map = serde_json::Map::new();
            for item in &kvlist.values {
                let child = match item.value.as_ref().and_then(|value| value.value.as_ref()) {
                    Some(inner) => json_from_any(inner, next_depth)?,
                    None => serde_json::Value::Null,
                };
                map.insert(item.key.clone(), child);
            }
            Ok(serde_json::Value::Object(map))
        }
    }
}

/// Finite floats become JSON numbers; NaN / ±Inf become strings so encoding
/// cannot fail (`serde_json` rejects non-finite numbers).
fn json_from_f64(value: f64) -> serde_json::Value {
    serde_json::Number::from_f64(value)
        .map(serde_json::Value::Number)
        .unwrap_or_else(|| {
            let text = if value.is_nan() {
                "NaN"
            } else if value.is_sign_positive() {
                "Infinity"
            } else {
                "-Infinity"
            };
            serde_json::Value::String(text.to_string())
        })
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
}
