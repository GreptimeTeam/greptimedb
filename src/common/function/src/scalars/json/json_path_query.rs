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

use std::borrow::Cow;
use std::fmt::{self, Display};
use std::sync::{Arc, LazyLock};

use arrow::array::{Array, AsArray, BinaryViewBuilder};
use arrow::compute;
use arrow_schema::{DataType, Field, FieldRef};
use datafusion_common::{Result, exec_datafusion_err, plan_err};
use datafusion_expr::{ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, Signature, Volatility};
use datatypes::extension::json::is_json2_extension_type;
use jsonb::jsonpath::{ArrayIndex, Index, Path, parse_json_path};
use jsonb::{OwnedJsonb, RawJsonb};

use crate::function::{Function, extract_args};

/// Consumes an ordered SQL/JSON item sequence without converting items to SQL scalars.
#[derive(Debug, Clone, Copy)]
pub(crate) enum JsonPathQuery {
    Array,
    First,
}

impl Display for JsonPathQuery {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.name().to_ascii_uppercase())
    }
}

impl Function for JsonPathQuery {
    fn name(&self) -> &str {
        match self {
            Self::Array => "json_path_query_array",
            Self::First => "json_path_query_first",
        }
    }

    fn signature(&self) -> &Signature {
        // JSON2 is still an unresolved Struct when DataFusion checks the signature.
        static SIGNATURE: LazyLock<Signature> =
            LazyLock::new(|| Signature::any(2, Volatility::Immutable));
        &SIGNATURE
    }

    fn return_type(&self, types: &[DataType]) -> Result<DataType> {
        match types {
            [
                DataType::Binary
                | DataType::LargeBinary
                | DataType::BinaryView
                | DataType::Struct(_)
                | DataType::Null,
                DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View | DataType::Null,
            ] => Ok(DataType::BinaryView),
            _ => plan_err!("{} expects a JSON value and a string path", self.name()),
        }
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs<'_>) -> Result<FieldRef> {
        if let [json, path] = args.arg_fields {
            if matches!(json.data_type(), DataType::Struct(_)) && !is_json2_extension_type(json) {
                return plan_err!("{} expects JSON2, not a plain struct", self.name());
            }
            let ty = self.return_type(&[json.data_type().clone(), path.data_type().clone()])?;
            Ok(Arc::new(Field::new(self.name(), ty, true)))
        } else {
            plan_err!("{} expects two arguments", self.name())
        }
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let [docs, paths] = extract_args(self.name(), &args)?;
        // JsonTypeConcretizeRule requests a complete Variant for a bare JSON2 column.
        let docs = compute::cast(&docs, &DataType::BinaryView)?;
        let paths = compute::cast(&paths, &DataType::Utf8View)?;
        let mut output = BinaryViewBuilder::with_capacity(docs.len());
        let mut cached = None;
        for (doc, path) in docs
            .as_binary_view()
            .iter()
            .zip(paths.as_string_view().iter())
        {
            let (Some(doc), Some(path)) = (doc, path) else {
                output.append_null();
                continue;
            };
            // Reuse a literal path across the batch without retaining arbitrary path columns.
            let compiled = match &cached {
                Some((previous, compiled)) if *previous == path => compiled,
                _ => &cached.insert((path, QueryPath::parse(path)?)).1,
            };
            let item = compiled
                .query(RawJsonb::new(doc), *self)
                .map_err(|e| exec_datafusion_err!("Failed to evaluate JSONPath {path:?}: {e}"))?;
            output.append_option(item);
        }
        Ok(ColumnarValue::Array(Arc::new(output.finish())))
    }
}

struct QueryPath<'a> {
    strict: bool,
    steps: Vec<Accessor<'a>>,
}

/// `None` denotes the wildcard of the corresponding accessor (`.*` or `[*]`).
enum Accessor<'a> {
    Member(Option<Cow<'a, str>>),
    Array(Option<ArrayIndex>),
}

impl<'a> QueryPath<'a> {
    fn parse(path: &'a str) -> Result<Self> {
        let path = path.trim();
        let root = path
            .find('$')
            .ok_or_else(|| exec_datafusion_err!("Missing JSONPath root in {path:?}"))?;
        let (mode, expression) = path.split_at(root);
        let strict = match mode.trim_end() {
            "" => false,
            mode if mode.eq_ignore_ascii_case("lax") => false,
            mode if mode.eq_ignore_ascii_case("strict") => true,
            _ => return Err(exec_datafusion_err!("Invalid JSONPath mode in {path:?}")),
        };
        let parsed = parse_json_path(expression.as_bytes())
            .map_err(|e| exec_datafusion_err!("Invalid JSONPath {path:?}: {e}"))?;
        let mut steps = parsed.paths.into_iter();
        if !matches!(steps.next(), Some(Path::Root)) {
            return Err(exec_datafusion_err!(
                "Unsupported JSONPath expression {path:?}"
            ));
        }
        let steps = steps
            .map(|step| match step {
                Path::DotField(name) => Ok(Accessor::Member(Some(name))),
                Path::DotWildcard => Ok(Accessor::Member(None)),
                Path::BracketWildcard => Ok(Accessor::Array(None)),
                Path::ArrayIndices(mut indices) if indices.len() == 1 => {
                    Ok(Accessor::Array(indices.pop()))
                }
                _ => Err(exec_datafusion_err!(
                    "Unsupported JSONPath expression {path:?}"
                )),
            })
            .collect::<Result<_>>()?;
        Ok(Self { strict, steps })
    }

    fn query(
        &self,
        root: RawJsonb<'_>,
        result: JsonPathQuery,
    ) -> Result<Option<OwnedJsonb>, jsonb::Error> {
        let mut items = Vec::new();
        if let Some((first, rest)) = self.steps.split_first() {
            self.apply(first, root, &mut items)?;
            // Even query_first must check later items for structural errors in strict mode.
            let mut next = Vec::new();
            for step in rest {
                for item in items.drain(..) {
                    self.apply(step, item.as_raw(), &mut next)?;
                }
                std::mem::swap(&mut items, &mut next);
            }
        } else {
            root.jsonb_item_type()?;
            items.push(root.to_owned());
        }
        match result {
            JsonPathQuery::First => Ok(items.into_iter().next()),
            JsonPathQuery::Array => {
                OwnedJsonb::build_array(items.iter().map(OwnedJsonb::as_raw)).map(Some)
            }
        }
    }

    fn apply(
        &self,
        step: &Accessor<'_>,
        item: RawJsonb<'_>,
        out: &mut Vec<OwnedJsonb>,
    ) -> Result<(), jsonb::Error> {
        match step {
            Accessor::Member(name) => {
                // Only unwrap one level, not arrays nested inside the outer array.
                if !self.strict
                    && let Some(values) = item.array_values()?
                {
                    for value in values {
                        self.member(name.as_deref(), value.as_raw(), out)?;
                    }
                    Ok(())
                } else {
                    self.member(name.as_deref(), item, out)
                }
            }
            Accessor::Array(index) => self.array(index.as_ref(), item, out),
        }
    }

    fn array(
        &self,
        index: Option<&ArrayIndex>,
        item: RawJsonb<'_>,
        out: &mut Vec<OwnedJsonb>,
    ) -> Result<(), jsonb::Error> {
        let len = item.array_length()?;
        if self.strict && len.is_none() {
            return Err(jsonb::Error::Message("expected an array".into()));
        }
        // A non-array acts like a singleton in lax mode. Resolve signed offsets
        // before clipping, so an empty array's `last` remains -1.
        let size = len.unwrap_or(1) as i64;
        let resolve = |index: &Index| match index {
            Index::Index(i) => i64::from(*i),
            Index::LastIndex(i) => size - 1 + i64::from(*i),
        };
        let (start, end) = match index {
            None => (0, size - 1),
            Some(ArrayIndex::Index(i)) => (resolve(i), resolve(i)),
            Some(ArrayIndex::Slice((a, b))) => (resolve(a), resolve(b)),
        };
        if self.strict && index.is_some() && (start < 0 || end >= size || start > end) {
            return Err(jsonb::Error::Message(
                "array subscript is out of bounds".into(),
            ));
        }
        let (start, end) = (start.max(0), end.min(size - 1));
        if start > end {
            return Ok(());
        }
        if len.is_none() {
            out.push(item.to_owned());
        } else if start == end {
            out.extend(item.get_by_index(start as usize)?);
        } else if let Some(values) = item.array_values()? {
            out.extend(
                values
                    .into_iter()
                    .take(end as usize + 1)
                    .skip(start as usize),
            );
        }
        Ok(())
    }

    fn member(
        &self,
        name: Option<&str>,
        item: RawJsonb<'_>,
        out: &mut Vec<OwnedJsonb>,
    ) -> Result<(), jsonb::Error> {
        if !item.is_object()? {
            if self.strict {
                return Err(jsonb::Error::Message("expected an object".into()));
            }
        } else if let Some(name) = name {
            if let Some(value) = item.get_by_name(name, false)? {
                out.push(value);
            } else if self.strict {
                return Err(jsonb::Error::Message(format!(
                    "object has no member {name:?}"
                )));
            }
        } else if let Some(entries) = item.object_each()? {
            out.extend(entries.into_iter().map(|(_, value)| value));
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use arrow::array::{BinaryArray, StringArray};
    use datafusion_common::ScalarValue;
    use datatypes::extension::json::Json2ExtensionType;

    use super::*;

    fn query(doc: &str, path: &str, kind: JsonPathQuery) -> Option<String> {
        let root = doc.parse::<OwnedJsonb>().unwrap();
        QueryPath::parse(path)
            .unwrap()
            .query(root.as_raw(), kind)
            .unwrap()
            .map(|v| v.to_string())
    }

    #[test]
    fn test_query_array() {
        for (doc, path, expected) in [
            ("[1,2]", "$", "[[1,2]]"),
            ("null", "$", "[null]"),
            (r#"{"a.b":[1,2,2]}"#, r#"$."a.b"[*]"#, "[1,2,2]"),
            (r#"{"x":{"a":1},"y":{"a":2}}"#, "strict $.*.a", "[1,2]"),
            (
                r#"[{"a":1},{},{"a":null},[{"a":2}]]"#,
                "lax $.a",
                "[1,null]",
            ),
            (r#"{"x":42}"#, "$.x[0]", "[42]"),
            ("42", "$[*]", "[42]"),
            ("42", "$[1]", "[]"),
            ("[10,20,30]", "strict $[last - 1 to last]", "[20,30]"),
            ("[10,20,30]", "$[-1 to last + 1]", "[10,20,30]"),
            ("[1]", "$[0 to last - 2]", "[]"),
            ("[1]", "$[last + 2147483647]", "[]"),
            ("[]", "$[0 to last]", "[]"),
            ("[]", "strict $[*]", "[]"),
            ("[1]", "STRICT$[0]", "[1]"),
        ] {
            assert_eq!(
                query(doc, path, JsonPathQuery::Array).as_deref(),
                Some(expected),
                "{doc} {path}"
            );
        }
    }

    #[test]
    fn test_query_first() {
        assert_eq!(
            query("[null,2]", "$[*]", JsonPathQuery::First).as_deref(),
            Some("null")
        );
        assert_eq!(query("[]", "$[*]", JsonPathQuery::First), None);
        assert_eq!(
            query("[1,2,3]", "$[1 to last]", JsonPathQuery::First).as_deref(),
            Some("2")
        );
    }

    #[test]
    fn test_errors() {
        for path in [
            "",
            "a.b",
            "wrong $.a",
            "$.a[",
            "$.missing.**",
            "$[0,1]",
            "$[*] ? (@ > 3)",
            "$.a == 1",
        ] {
            assert!(QueryPath::parse(path).is_err(), "{path}");
        }
        for (doc, path) in [
            ("{}", "strict $.missing"),
            ("1", "strict $[*]"),
            ("[]", "strict $[last]"),
            ("[1]", "strict $[0 to 1]"),
            ("[1]", "strict $.x"),
            (r#"[{"x":1},{}]"#, "strict $[*].x"),
        ] {
            let root = doc.parse::<OwnedJsonb>().unwrap();
            let path = QueryPath::parse(path).unwrap();
            assert!(path.query(root.as_raw(), JsonPathQuery::First).is_err());
        }
    }

    #[test]
    fn test_json2_planning() {
        let field = Field::new("j", DataType::Struct(Default::default()), true);
        let plan = |field| {
            JsonPathQuery::Array.return_field_from_args(ReturnFieldArgs {
                arg_fields: &[
                    Arc::new(field),
                    Arc::new(Field::new("p", DataType::Utf8, true)),
                ],
                scalar_arguments: &[None, None],
            })
        };
        assert!(plan(field.clone()).is_err());
        let json2 = field.with_extension_type(Json2ExtensionType::default());
        assert_eq!(plan(json2).unwrap().data_type(), &DataType::BinaryView);
        assert!(
            JsonPathQuery::First
                .return_type(&[DataType::Binary, DataType::Int64])
                .is_err()
        );
    }

    #[test]
    fn test_query_batch() {
        let doc = r#"{"a":null,"b":2}"#.parse::<OwnedJsonb>().unwrap();
        let docs = BinaryArray::from(vec![
            Some(doc.as_ref()),
            Some(doc.as_ref()),
            None,
            Some(doc.as_ref()),
            Some(doc.as_ref()),
        ]);
        let run = |paths| {
            let args = ScalarFunctionArgs {
                args: vec![ColumnarValue::Array(Arc::new(docs.clone())), paths],
                arg_fields: vec![],
                number_rows: docs.len(),
                return_field: Arc::new(Field::new("result", DataType::BinaryView, true)),
                config_options: Arc::default(),
            };
            let result = JsonPathQuery::First
                .invoke_with_args(args)
                .unwrap()
                .to_array(docs.len())
                .unwrap();
            result
                .as_binary_view()
                .iter()
                .map(|v| v.map(|v| RawJsonb::new(v).to_string()))
                .collect::<Vec<_>>()
        };
        let paths = StringArray::from(vec![
            Some("$.a"),
            Some("$.b"),
            Some("$.b"),
            None,
            Some("$.z"),
        ]);
        assert_eq!(
            run(ColumnarValue::Array(Arc::new(paths))),
            [Some("null".into()), Some("2".into()), None, None, None]
        );
        let two = Some("2".to_string());
        assert_eq!(
            run(ColumnarValue::Scalar(ScalarValue::from("$.b"))),
            [two.clone(), two.clone(), None, two.clone(), two]
        );
    }
}
