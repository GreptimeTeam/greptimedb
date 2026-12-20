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

use jsonb::core::JsonbItemType;
use jsonb::{OwnedJsonb, RawJsonb};

use crate::scalars::json::json_path_query::{
    Comparison, EvalResult, Evaluation, Expression, PathError, Predicate, Scope,
};

// None is SQL/JSON unknown. Only a top-level predicate materializes it as JSON null.
type Truth = Option<bool>;

impl Evaluation<'_> {
    pub(crate) fn test(&mut self, predicate: &Predicate, scope: Scope<'_>) -> EvalResult<Truth> {
        self.charge(1)?;
        match self.test_inner(predicate, scope) {
            // Strict structural errors inside a predicate are unknown at that predicate,
            // not errors in the enclosing path. Invalid parameters and data still fail.
            Err(PathError::Structural { .. }) => Ok(None),
            result => result,
        }
    }

    fn test_inner(&mut self, predicate: &Predicate, scope: Scope<'_>) -> EvalResult<Truth> {
        match predicate {
            Predicate::And(terms) | Predicate::Or(terms) => {
                let decisive = matches!(predicate, Predicate::Or(_));
                let mut result = Some(!decisive);
                for term in terms {
                    match self.test(term, scope)? {
                        Some(value) if value == decisive => return Ok(Some(value)),
                        None => result = None,
                        _ => (),
                    }
                }
                Ok(result)
            }
            Predicate::Not(inner) => Ok(self.test(inner, scope)?.map(|value| !value)),
            Predicate::IsUnknown(inner) => Ok(Some(self.test(inner, scope)?.is_none())),
            Predicate::Exists(expr) => Ok(Some(!self.evaluate(expr, scope)?.is_empty())),
            Predicate::Regex(expr, pattern) => {
                let values = self.operands(expr, scope)?;
                self.any_match(
                    values
                        .iter()
                        .map(|item| Ok(item.as_raw().as_str()?.map(|s| pattern.is_match(&s)))),
                )
            }
            Predicate::Compare(left, op, right) => {
                let left = self.operands(left, scope)?;
                // The prefix is a single string, not a sequence of alternatives.
                let right = if matches!(op, Comparison::StartsWith) {
                    self.evaluate(right, scope)?
                } else {
                    self.operands(right, scope)?
                };
                self.any_match(left.iter().flat_map(|a| {
                    right
                        .iter()
                        .map(move |b| compare(a.as_raw(), *op, b.as_raw()))
                }))
            }
        }
    }

    fn operands(&mut self, expr: &Expression, scope: Scope<'_>) -> EvalResult<Vec<OwnedJsonb>> {
        let items = self.evaluate(expr, scope)?;
        if self.strict {
            return Ok(items);
        }
        let mut unwrapped = Vec::new();
        for item in items {
            match item.as_raw().array_values()? {
                Some(values) => unwrapped.extend(values),
                None => unwrapped.push(item),
            }
        }
        Ok(unwrapped)
    }

    // Comparisons are existential across pairs. A true pair wins in lax mode,
    // but an incomparable pair takes precedence in strict mode.
    fn any_match(&mut self, results: impl Iterator<Item = EvalResult<Truth>>) -> EvalResult<Truth> {
        let mut result = Some(false);
        for value in results {
            self.charge(1)?;
            match value? {
                Some(false) => (),
                Some(true) if !self.strict => return Ok(Some(true)),
                None if self.strict => return Ok(None),
                other => result = other,
            }
        }
        Ok(result)
    }
}

fn compare(left: RawJsonb<'_>, op: Comparison, right: RawJsonb<'_>) -> EvalResult<Truth> {
    if matches!(op, Comparison::StartsWith) {
        return Ok(match (left.as_str()?, right.as_str()?) {
            (Some(value), Some(prefix)) => Some(value.starts_with(prefix.as_ref())),
            _ => None,
        });
    }
    // JSONB defines a total sort order between types. SQL/JSON does not.
    let order = match (left.jsonb_item_type()?, right.jsonb_item_type()?) {
        (JsonbItemType::Null, JsonbItemType::Null) => std::cmp::Ordering::Equal,
        (JsonbItemType::Null, _) | (_, JsonbItemType::Null) => {
            return Ok(Some(matches!(op, Comparison::Ne)));
        }
        (JsonbItemType::Boolean, JsonbItemType::Boolean)
        | (JsonbItemType::Number, JsonbItemType::Number)
        | (JsonbItemType::String, JsonbItemType::String) => {
            left.partial_cmp(&right).ok_or(jsonb::Error::InvalidJsonb)?
        }
        _ => return Ok(None),
    };
    Ok(Some(match op {
        Comparison::Eq => order.is_eq(),
        Comparison::Ne => !order.is_eq(),
        Comparison::Lt => order.is_lt(),
        Comparison::Le => order.is_le(),
        Comparison::Gt => order.is_gt(),
        Comparison::Ge => order.is_ge(),
        Comparison::StartsWith => return Err(jsonb::Error::InvalidJsonPath.into()),
    }))
}
