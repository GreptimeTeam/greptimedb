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

//! The `text`/`keyword` decisions that Elasticsearch index templates and index mappings
//! make for string fields, resolved the way Elasticsearch picks the mapping of a new index.

use std::collections::HashMap;

use regex::Regex;
use serde_json::{Map, Value};

/// How a string field is indexed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum StringIntent {
    /// Analyzed full text: `text`, `match_only_text`.
    Text,
    /// Exact values: `keyword`, `constant_keyword`, `wildcard`.
    Keyword,
}

impl StringIntent {
    fn from_type(ty: Option<&str>) -> Option<Self> {
        match ty? {
            "text" | "match_only_text" => Some(Self::Text),
            "keyword" | "constant_keyword" | "wildcard" => Some(Self::Keyword),
            _ => None,
        }
    }
}

/// The string-field part of an Elasticsearch mapping.
#[derive(Debug, Default)]
pub(crate) struct StringMapping {
    /// Explicit fields by dotted path. `None` is an explicit type that is neither text nor
    /// keyword; it still hides the dynamic templates for that path.
    fields: HashMap<String, Option<StringIntent>>,
    dynamic_templates: Vec<DynamicTemplate>,
}

#[derive(Debug)]
struct DynamicTemplate {
    name: String,
    matches: Vec<Pattern>,
    unmatches: Vec<Pattern>,
    path_matches: Vec<Pattern>,
    path_unmatches: Vec<Pattern>,
    intent: Option<StringIntent>,
}

#[derive(Debug)]
enum Pattern {
    /// Elasticsearch's simple match: `*` matches any sequence.
    Simple(String),
    Regex(Regex),
}

impl Pattern {
    fn is_match(&self, s: &str) -> bool {
        match self {
            Pattern::Simple(p) => simple_match(p, s),
            Pattern::Regex(r) => r.is_match(s),
        }
    }
}

impl StringMapping {
    /// Parses the `mappings` object of an index template or an index.
    pub(crate) fn parse(mappings: &Value) -> Self {
        let mut mapping = Self::default();
        let Some(mappings) = untyped_mappings(mappings) else {
            return mapping;
        };
        if let Some(properties) = mappings.get("properties").and_then(Value::as_object) {
            collect_properties(&mut mapping.fields, "", properties);
        }
        if let Some(templates) = mappings.get("dynamic_templates").and_then(Value::as_array) {
            for template in templates.iter().filter_map(Value::as_object) {
                // Each entry is `{"<name>": {<template>}}`.
                for (name, template) in template {
                    if let Some(template) = DynamicTemplate::parse(name, template) {
                        mapping.dynamic_templates.push(template);
                    }
                }
            }
        }
        mapping
    }

    /// Lays `other` over `self`: its fields replace the same paths, and its dynamic
    /// templates replace the ones with the same name or are appended.
    fn overlay(&mut self, other: StringMapping) {
        self.fields.extend(other.fields);
        for template in other.dynamic_templates {
            match self
                .dynamic_templates
                .iter_mut()
                .find(|t| t.name == template.name)
            {
                Some(existing) => *existing = template,
                None => self.dynamic_templates.push(template),
            }
        }
    }

    /// The intent for a string field at a dotted path: an explicit field first, then the
    /// first dynamic template that matches.
    pub(crate) fn intent(&self, path: &str) -> Option<StringIntent> {
        if let Some(intent) = self.fields.get(path) {
            return *intent;
        }
        let leaf = path.rsplit('.').next().unwrap_or(path);
        self.dynamic_templates
            .iter()
            .find(|t| t.applies(leaf, path))
            .and_then(|t| t.intent)
    }
}

impl DynamicTemplate {
    fn parse(name: &str, template: &Value) -> Option<Self> {
        let template = template.as_object()?;
        // Only templates that can apply to string values matter here.
        let covers_string = |key: &str| {
            template
                .get(key)
                .map(|types| strings(types).iter().any(|t| *t == "string" || *t == "*"))
        };
        if covers_string("match_mapping_type") == Some(false)
            || covers_string("unmatch_mapping_type") == Some(true)
        {
            return None;
        }
        let regex = template.get("match_pattern").and_then(Value::as_str) == Some("regex");
        let patterns = |key: &str| -> Option<Vec<Pattern>> {
            template
                .get(key)
                .map(strings)
                .unwrap_or_default()
                .into_iter()
                .map(|p| {
                    if regex {
                        // Elasticsearch matches the whole name against the regex.
                        Regex::new(&format!("^(?:{p})$")).ok().map(Pattern::Regex)
                    } else {
                        Some(Pattern::Simple(p.to_string()))
                    }
                })
                .collect()
        };
        let mapping = template.get("mapping").and_then(Value::as_object);
        Some(Self {
            name: name.to_string(),
            matches: patterns("match")?,
            unmatches: patterns("unmatch")?,
            path_matches: patterns("path_match")?,
            path_unmatches: patterns("path_unmatch")?,
            intent: StringIntent::from_type(
                mapping.and_then(|m| m.get("type")).and_then(Value::as_str),
            ),
        })
    }

    fn applies(&self, leaf: &str, path: &str) -> bool {
        let any = |patterns: &[Pattern], s: &str| patterns.iter().any(|p| p.is_match(s));
        (self.matches.is_empty() || any(&self.matches, leaf))
            && !any(&self.unmatches, leaf)
            && (self.path_matches.is_empty() || any(&self.path_matches, path))
            && !any(&self.path_unmatches, path)
    }
}

/// Unwraps the mapping type of a 6.x style `{"mappings": {"_doc": {...}}}`.
fn untyped_mappings(mappings: &Value) -> Option<&Map<String, Value>> {
    let mappings = mappings.as_object()?;
    if mappings.contains_key("properties") || mappings.contains_key("dynamic_templates") {
        return Some(mappings);
    }
    match mappings.values().collect::<Vec<_>>().as_slice() {
        [Value::Object(typed)]
            if typed.contains_key("properties") || typed.contains_key("dynamic_templates") =>
        {
            Some(typed)
        }
        _ => Some(mappings),
    }
}

fn collect_properties(
    fields: &mut HashMap<String, Option<StringIntent>>,
    prefix: &str,
    properties: &Map<String, Value>,
) {
    for (name, property) in properties {
        let path = if prefix.is_empty() {
            name.clone()
        } else {
            format!("{prefix}.{name}")
        };
        let Some(property) = property.as_object() else {
            continue;
        };
        let ty = property.get("type").and_then(Value::as_str);
        match property.get("properties").and_then(Value::as_object) {
            // An object field; `nested` fields are not flattened into columns.
            Some(children) if ty.is_none() || ty == Some("object") => {
                collect_properties(fields, &path, children)
            }
            _ => {
                fields.insert(path, StringIntent::from_type(ty));
            }
        }
    }
}

/// A string or an array of strings.
fn strings(value: &Value) -> Vec<&str> {
    match value {
        Value::String(s) => vec![s.as_str()],
        Value::Array(values) => values.iter().filter_map(Value::as_str).collect(),
        _ => vec![],
    }
}

/// Elasticsearch's `Regex.simpleMatch`: `*` matches any sequence, everything else is
/// literal.
pub(crate) fn simple_match(pattern: &str, s: &str) -> bool {
    let mut parts = pattern.split('*');
    // SAFETY: `split` yields at least one part.
    let first = parts.next().unwrap();
    let Some(mut rest) = s.strip_prefix(first) else {
        return false;
    };
    let parts: Vec<&str> = parts.collect();
    let Some((last, middle)) = parts.split_last() else {
        return rest.is_empty();
    };
    for part in middle {
        match rest.find(part) {
            Some(at) => rest = &rest[at + part.len()..],
            None => return false,
        }
    }
    rest.len() >= last.len() && rest.ends_with(last)
}

/// The index patterns of a template: `index_patterns` (a string or an array), or the
/// `template` string of 6.x legacy templates.
pub(crate) fn index_patterns(template: &Value) -> Vec<&str> {
    match template.get("index_patterns") {
        Some(patterns) => strings(patterns),
        None => template
            .get("template")
            .and_then(Value::as_str)
            .into_iter()
            .collect(),
    }
}

fn matches_index(template: &Value, index: &str) -> bool {
    index_patterns(template)
        .iter()
        .any(|p| simple_match(p, index))
}

/// Whether some index name matches both patterns, `*` matching any sequence in either.
fn patterns_overlap(a: &str, b: &str) -> bool {
    let (a, b) = (a.as_bytes(), b.as_bytes());
    // `overlap[i][j]`: whether `a[i..]` and `b[j..]` match a common string.
    let mut overlap = vec![vec![false; b.len() + 1]; a.len() + 1];
    for i in (0..=a.len()).rev() {
        for j in (0..=b.len()).rev() {
            overlap[i][j] = match (a.get(i), b.get(j)) {
                (None, None) => true,
                (Some(b'*'), _) => overlap[i + 1][j] || (j < b.len() && overlap[i][j + 1]),
                (_, Some(b'*')) => overlap[i][j + 1] || (i < a.len() && overlap[i + 1][j]),
                (Some(x), Some(y)) => x == y && overlap[i + 1][j + 1],
                _ => false,
            };
        }
    }
    overlap[0][0]
}

/// The stored composable templates, other than `name`, that have the same priority as
/// `template` and an index pattern overlapping one of its patterns. Elasticsearch rejects
/// such a template, since no single template would win for an index both match.
pub(crate) fn same_priority_overlaps<'a>(
    name: &str,
    template: &Value,
    index_templates: &'a [(String, Value)],
) -> Vec<&'a (String, Value)> {
    let priority = number(template, "priority");
    let patterns = index_patterns(template);
    index_templates
        .iter()
        .filter(|(other_name, other)| {
            other_name != name
                && number(other, "priority") == priority
                && index_patterns(other)
                    .iter()
                    .any(|p| patterns.iter().any(|q| patterns_overlap(p, q)))
        })
        .collect()
}

fn number(template: &Value, key: &str) -> i64 {
    template.get(key).and_then(Value::as_i64).unwrap_or(0)
}

/// The composable index template Elasticsearch applies to a new index: the matching one
/// with the highest `priority`.
pub(crate) fn matching_index_template<'a>(
    index: &str,
    index_templates: &'a [(String, Value)],
) -> Option<&'a (String, Value)> {
    index_templates
        .iter()
        .filter(|(_, t)| matches_index(t, index))
        // Overlapping templates of equal priority are rejected when stored; the name keeps
        // the choice deterministic for ones stored before that check.
        .max_by(|(a_name, a), (b_name, b)| {
            number(a, "priority")
                .cmp(&number(b, "priority"))
                .then_with(|| b_name.cmp(a_name))
        })
}

/// Resolves the string mapping of a new index like Elasticsearch does: the matching
/// composable index template with the highest `priority`, or, when none matches, all
/// matching legacy templates merged in ascending `order`; the index's own mappings are
/// laid over the template's.
///
/// `composed_of` component templates are not resolved.
pub(crate) fn resolve(
    index: &str,
    index_templates: &[(String, Value)],
    legacy_templates: &[(String, Value)],
    index_mappings: Option<&Value>,
) -> StringMapping {
    let mut mapping = match matching_index_template(index, index_templates) {
        Some((_, template)) => template
            .get("template")
            .and_then(|t| t.get("mappings"))
            .map(StringMapping::parse)
            .unwrap_or_default(),
        None => {
            let mut matching: Vec<_> = legacy_templates
                .iter()
                .filter(|(_, t)| matches_index(t, index))
                .collect();
            matching.sort_by_key(|(name, t)| (number(t, "order"), name.clone()));
            let mut mapping = StringMapping::default();
            for (_, template) in matching {
                if let Some(mappings) = template.get("mappings") {
                    mapping.overlay(StringMapping::parse(mappings));
                }
            }
            mapping
        }
    };
    if let Some(mappings) = index_mappings {
        mapping.overlay(StringMapping::parse(mappings));
    }
    mapping
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    #[test]
    fn test_simple_match() {
        for (pattern, s, expected) in [
            ("*", "", true),
            ("filebeat-*", "filebeat-8.19.9", true),
            ("filebeat-*", "metricbeat-8", false),
            ("logs-*-*", "logs-generic-default", true),
            ("logs-*-*", "logs-generic", false),
            ("*.ip", "source.ip", true),
            ("a*a", "a", false),
            ("a*a", "aa", true),
            ("exact", "exact", true),
            ("exact", "exactly", false),
        ] {
            assert_eq!(simple_match(pattern, s), expected, "{pattern} {s}");
        }
    }

    #[test]
    fn test_string_mapping() {
        let mapping = StringMapping::parse(&json!({
            "dynamic_templates": [
                {"ips": {"path_match": "*.ip", "mapping": {"type": "ip"}}},
                {"messages": {"match_mapping_type": "string", "match": "*message", "mapping": {"type": "match_only_text"}}},
                {"numbers": {"match_mapping_type": "long", "mapping": {"type": "keyword"}}},
                {"codes": {"match_pattern": "regex", "match": "^[a-z]+_code$", "mapping": {"type": "keyword"}}},
                {"path_codes": {"match_pattern": "regex", "path_match": "^http\\.[a-z]+$", "mapping": {"type": "text"}}},
                {"not_strings": {"unmatch_mapping_type": "string", "match": "level", "mapping": {"type": "text"}}},
                {"strings_as_keyword": {"match_mapping_type": ["string"], "unmatch": "raw_*", "mapping": {"type": "keyword"}}}
            ],
            "properties": {
                "host": {"properties": {"name": {"type": "text"}, "ip": {"type": "keyword"}}},
                "http.method": {"type": "keyword"},
                "count": {"type": "long"},
                "tags": {"type": "nested", "properties": {"a": {"type": "keyword"}}}
            }
        }));
        for (path, expected) in [
            ("host.name", Some(StringIntent::Text)),
            ("host.ip", Some(StringIntent::Keyword)),
            ("http.method", Some(StringIntent::Keyword)),
            // An explicit non-string type hides the dynamic templates.
            ("count", None),
            ("tags", None),
            ("source.ip", None),
            ("error.message", Some(StringIntent::Text)),
            ("status_code", Some(StringIntent::Keyword)),
            ("user.name", Some(StringIntent::Keyword)),
            // The regex applies to `path_match` too.
            ("http.version", Some(StringIntent::Text)),
            ("http.v1.version", Some(StringIntent::Keyword)),
            // A template that excludes strings does not decide a string field.
            ("level", Some(StringIntent::Keyword)),
            ("raw_line", None),
        ] {
            assert_eq!(mapping.intent(path), expected, "{path}");
        }
    }

    #[test]
    fn test_typed_mappings() {
        let mapping =
            StringMapping::parse(&json!({"_doc": {"properties": {"a": {"type": "keyword"}}}}));
        assert_eq!(mapping.intent("a"), Some(StringIntent::Keyword));
    }

    #[test]
    fn test_resolve() {
        let index_templates = vec![
            (
                "low".to_string(),
                json!({"index_patterns": ["logs-*"], "priority": 1,
                    "template": {"mappings": {"properties": {"a": {"type": "text"}}}}}),
            ),
            (
                "high".to_string(),
                json!({"index_patterns": "logs-app*", "priority": 10,
                    "template": {"mappings": {"properties": {"a": {"type": "keyword"}}}}}),
            ),
        ];
        let legacy = vec![
            (
                "second".to_string(),
                json!({"index_patterns": ["*"], "order": 2,
                    "mappings": {"properties": {"b": {"type": "keyword"}}}}),
            ),
            (
                "first".to_string(),
                json!({"template": "other*", "order": 1,
                    "mappings": {"properties": {"a": {"type": "keyword"}, "b": {"type": "text"}}}}),
            ),
        ];

        let mapping = resolve("logs-app-1", &index_templates, &legacy, None);
        assert_eq!(mapping.intent("a"), Some(StringIntent::Keyword));
        // A matching composable template hides the legacy templates.
        assert_eq!(mapping.intent("b"), None);

        let mapping = resolve("logs-web", &index_templates, &legacy, None);
        assert_eq!(mapping.intent("a"), Some(StringIntent::Text));

        // Legacy templates merge in ascending order.
        let mapping = resolve("other-1", &index_templates, &legacy, None);
        assert_eq!(mapping.intent("a"), Some(StringIntent::Keyword));
        assert_eq!(mapping.intent("b"), Some(StringIntent::Keyword));

        // The index's own mappings win over the template's.
        let own = json!({"properties": {"a": {"type": "text"}}});
        let mapping = resolve("logs-app-1", &index_templates, &legacy, Some(&own));
        assert_eq!(mapping.intent("a"), Some(StringIntent::Text));

        assert_eq!(
            resolve("nothing", &index_templates, &[], None).intent("a"),
            None
        );
    }

    #[test]
    fn test_patterns_overlap() {
        for (a, b, expected) in [
            ("logs-*", "logs-app*", true),
            ("logs-*", "metrics-*", false),
            ("*-a", "b-*", true),
            ("a*b", "*c", false),
            ("a*c", "ab*", true),
            ("exact", "exact", true),
            ("exact", "exac", false),
            ("*", "anything", true),
        ] {
            assert_eq!(patterns_overlap(a, b), expected, "{a} {b}");
            assert_eq!(patterns_overlap(b, a), expected, "{b} {a}");
        }
    }
}
