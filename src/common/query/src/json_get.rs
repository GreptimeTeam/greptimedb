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

//! JSON path handling shared by the `json_get` function and index pruning.

use datafusion_common::{Result, exec_datafusion_err};
use jsonb::jsonpath::{ArrayIndex, Index, JsonPath, Path, parse_json_path};

/// Function name used for registration and predicate matching.
pub const NAME: &str = "json_get";

/// Parses the JSONPath expression accepted by `json_get`.
/// Keeps the legacy empty path as access to the root value.
pub fn parse_json_get_path(path: &str) -> std::result::Result<JsonPath<'_>, jsonb::Error> {
    if path.is_empty() {
        return Ok(JsonPath {
            paths: vec![Path::Root],
        });
    }
    parse_json_path(path.as_bytes())
}

/// One step of a parsed `json_get` path used by remainder path statistics.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum JsonPathSegment {
    /// An exact object key.
    Key(String),
    /// One array element layer selected by a single fixed numeric index.
    Array,
}

/// Returns the steps of `path` made of object keys and single fixed numeric indices,
/// or `None` for paths containing any other selector.
pub fn json_path_segments(path: &str) -> Result<Option<Vec<JsonPathSegment>>> {
    let json_path = parse_json_get_path(path)
        .map_err(|e| exec_datafusion_err!("Invalid JSONPath {path:?}: {e}"))?;
    let mut segments = Vec::with_capacity(json_path.paths.len());
    for segment in json_path.paths {
        match segment {
            Path::Root => {}
            Path::DotField(name) | Path::ColonField(name) | Path::ObjectField(name) => {
                segments.push(JsonPathSegment::Key(name.into_owned()));
            }
            Path::ArrayIndices(indices)
                if matches!(indices.as_slice(), [ArrayIndex::Index(Index::Index(_))]) =>
            {
                segments.push(JsonPathSegment::Array);
            }
            _ => return Ok(None),
        }
    }
    Ok(Some(segments))
}

/// Returns object keys for an exact JSON path (e.g., `$.a.b` → `["a", "b"]`),
/// or `None` for paths containing array access or other selectors.
pub fn json_object_path(path: &str) -> Result<Option<Vec<String>>> {
    Ok(parse_json_get_path(path)
        .map_err(|e| exec_datafusion_err!("Invalid JSONPath {path:?}: {e}"))?
        .paths
        .into_iter()
        .filter_map(|segment| match segment {
            Path::Root => None,
            Path::DotField(name) | Path::ColonField(name) | Path::ObjectField(name) => {
                Some(Some(name.into_owned()))
            }
            _ => Some(None),
        })
        .collect())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_parse_json_get_path_expression() -> std::result::Result<(), Box<dyn std::error::Error>>
    {
        for expression in [
            "$.l[0]",
            "$.l[*]",
            "$.o.*",
            "$.l[0 to 2]",
            "$.l ? (@.a == 1)",
        ] {
            let parsed = parse_json_get_path(expression).map_err(|e| e.to_string())?;
            assert_eq!(
                parsed,
                parse_json_path(expression.as_bytes()).map_err(|e| e.to_string())?
            );
            assert_eq!(json_object_path(expression)?, None);
        }
        Ok(())
    }

    #[test]
    fn test_json_object_path() -> Result<()> {
        for path in ["a.b", "$.a.b", r#"$ ."a"."b""#, r#"["a"]["b"]"#] {
            assert_eq!(json_object_path(path)?, Some(vec!["a".into(), "b".into()]));
        }
        for (path, field) in [
            (r#"$."a.b""#, "a.b"),
            (r#"$."a\"b""#, "a\"b"),
            (r#"$."a\\b""#, "a\\b"),
            (r#"["a.b"]"#, "a.b"),
            (r#"["a\"b"]"#, "a\"b"),
            (r#"["a\\b"]"#, "a\\b"),
            (r#"["a[0]"]"#, "a[0]"),
        ] {
            assert_eq!(json_object_path(path)?, Some(vec![field.into()]), "{path}");
        }
        for path in ["a[0]", "a[*]", "a.*", "$ ? (@.a == 1)"] {
            assert_eq!(json_object_path(path)?, None, "{path}");
        }
        assert!(json_object_path("a[").is_err());
        for path in ["$", ""] {
            assert_eq!(json_object_path(path)?, Some(vec![]));
        }
        Ok(())
    }

    #[test]
    fn test_parse_json_get_path_unterminated_quotes() {
        for path in [
            r#"$."a"#,
            r#""a"#,
            r#"$["a"#,
            r#"$."a\""#,
            r#"$."a\\"#,
            r#"$."\u0061"#,
            r#"$."中文"#,
            r#"$.a ? (@ == "value"#,
        ] {
            assert!(
                matches!(
                    parse_json_get_path(path),
                    Err(jsonb::Error::InvalidJsonPath)
                ),
                "{path}",
            );
        }
    }

    #[test]
    fn test_json_path_segments() -> Result<()> {
        let key = |name: &str| JsonPathSegment::Key(name.to_string());
        assert_eq!(json_path_segments("a.b")?, Some(vec![key("a"), key("b")]));
        assert_eq!(
            json_path_segments("$.a[0].b")?,
            Some(vec![key("a"), JsonPathSegment::Array, key("b")])
        );
        assert_eq!(
            json_path_segments("$.a[0][1].b")?,
            Some(vec![
                key("a"),
                JsonPathSegment::Array,
                JsonPathSegment::Array,
                key("b")
            ])
        );
        for (path, name) in [
            (r#"$."a.b""#, "a.b"),
            (r#"$["a[0]"]"#, "a[0]"),
            (r#"$["[*]"]"#, "[*]"),
            (r#"$["0"]"#, "0"),
        ] {
            assert_eq!(json_path_segments(path)?, Some(vec![key(name)]), "{path}");
        }
        for path in [
            "a[*]",
            "a.*",
            "a[0 to 1]",
            "a[last]",
            "a[0,1]",
            "$ ? (@.a == 1)",
        ] {
            assert_eq!(json_path_segments(path)?, None, "{path}");
        }
        for path in ["$", ""] {
            assert_eq!(json_path_segments(path)?, Some(vec![]), "{path}");
        }
        assert!(json_path_segments("a[").is_err());
        Ok(())
    }

    #[test]
    fn test_array_selector_semantics() -> std::result::Result<(), Box<dyn std::error::Error>> {
        let value =
            jsonb::parse_value(br#"{"a":{"id":1},"empty":[],"items":[{"id":2}]}"#)?.to_vec();
        let raw = jsonb::RawJsonb::new(&value);
        let select = |path: &str| {
            let parsed = parse_json_get_path(path).unwrap();
            raw.select_value_by_path(&parsed)
                .unwrap()
                .map(|value| value.to_string())
        };
        assert_eq!(select("$.a[*].id").as_deref(), Some("1"));
        assert_eq!(select("$.a[0].id"), None);
        assert_eq!(select("$.empty[*]"), None);
        assert_eq!(select("$.empty[0]"), None);
        assert_eq!(select("$.items[0].id").as_deref(), Some("2"));
        Ok(())
    }

    #[test]
    fn test_parse_json_get_path_quoted_keys() {
        for path in [
            r#"$."a.b""#,
            r#""a.b""#,
            r#""a\"b""#,
            r#""a\\b""#,
            r#"$["a\"b"]"#,
            r#"["a\\b"]"#,
            r#"$.a."""#,
            r#"$."""#,
            r#"$[""]"#,
        ] {
            assert_eq!(
                parse_json_get_path(path),
                parse_json_path(path.as_bytes()),
                "{path}",
            );
        }
    }
}
