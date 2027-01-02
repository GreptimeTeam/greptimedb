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
    Accessor, Comparison, EvalResult, Evaluation, Expression, PathError, Predicate, Scope, Source,
    item,
};

// None is SQL/JSON unknown. Only a top-level predicate materializes it as JSON null.
type Truth = Option<bool>;

impl Evaluation<'_> {
    pub(crate) fn test(&mut self, predicate: &Predicate, scope: Scope<'_>) -> EvalResult<Truth> {
        self.charge(1)?;
        match self.test_inner(predicate, scope) {
            // Structural, arithmetic and conversion errors become unknown here.
            // Invalid parameters, evaluation limits and corrupt data still fail.
            Err(PathError::Structural { .. } | PathError::Item { .. }) => Ok(None),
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
            Predicate::Exists(expr) => self.exists(expr, scope).map(Some),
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

    /// Lax existence stops at the first complete match. A later conversion
    /// failure must not turn a successful probe into unknown. Strict probes,
    /// query_first and ordinary operands still evaluate the whole sequence.
    pub(crate) fn exists(&mut self, expr: &Expression, scope: Scope<'_>) -> EvalResult<bool> {
        if self.strict {
            return Ok(!self.evaluate(expr, scope)?.is_empty());
        }
        let Expression::Path(source, steps) = expr else {
            if let Expression::Unary { operand, .. } = expr {
                // A terminal unary sign only needs to find a numeric item.
                for item in self.operands(operand, scope)? {
                    if item.as_raw().is_number()? {
                        return Ok(true);
                    }
                }
                return Ok(false);
            }
            return Ok(!self.evaluate(expr, scope)?.is_empty());
        };
        match source {
            Source::Root => self.probe(self.root.to_owned(), steps, scope),
            Source::Current => self.probe(scope.current.to_owned(), steps, scope),
            Source::Variable(name) => self.probe(self.variable(name)?, steps, scope),
            Source::Computed(inner) => {
                if let Expression::Unary { negative, operand } = inner.as_ref() {
                    for mut item in self.operands(operand, scope)? {
                        item::sign(&mut item, *negative)?;
                        if self.probe(item, steps, scope)? {
                            return Ok(true);
                        }
                    }
                } else {
                    for item in self.evaluate(inner, scope)? {
                        if self.probe(item, steps, scope)? {
                            return Ok(true);
                        }
                    }
                }
                Ok(false)
            }
        }
    }

    fn probe(
        &mut self,
        root: OwnedJsonb,
        steps: &[Accessor],
        scope: Scope<'_>,
    ) -> EvalResult<bool> {
        self.charge(1 + root.len() / 64)?;
        root.as_raw().jsonb_item_type()?;
        // Each branch follows its remaining steps before visiting siblings. An
        // implicit unwrap retries the same step exactly once, even on nested arrays.
        enum State {
            Start,
            Unwrapped,
            Array(usize),
            Subscript(usize),
        }
        let mut pending = vec![(root, steps, State::Start)];
        let mut next = Vec::new();
        while let Some((item, steps, state)) = pending.pop() {
            let Some((step, rest)) = steps.split_first() else {
                return Ok(true);
            };
            if matches!(state, State::Start | State::Array(_))
                && (step.unwraps_array() || matches!(step, Accessor::Array(None)))
                && let Some(len) = item.as_raw().array_length()?
            {
                let implicit = step.unwraps_array();
                let index = if let State::Array(i) = state { i } else { 0 };
                if index == 0 && !implicit {
                    self.charge(1)?;
                }
                let child = |v| {
                    if implicit {
                        (v, steps, State::Unwrapped)
                    } else {
                        (v, rest, State::Start)
                    }
                };
                // jsonb's indexed lookup scans from the start. Probe a bounded
                // prefix lazily, then switch to one linear pass for long misses.
                const LAZY_PREFIX: usize = 4;
                if index < LAZY_PREFIX {
                    if let Some(value) = item.as_raw().get_by_index(index)? {
                        if index + 1 < len {
                            pending.push((item, steps, State::Array(index + 1)));
                        }
                        pending.push(child(value));
                    }
                } else if let Some(values) = item.as_raw().array_values()? {
                    pending.extend(values.into_iter().skip(index).rev().map(child));
                }
                continue;
            }
            if let Accessor::Array(Some(indices)) = step
                && indices.len() > 1
            {
                // Delay the next bound: it may itself fail (e.g. $[0, 1/0]).
                let i = if let State::Subscript(i) = state {
                    i
                } else {
                    0
                };
                self.charge(1 + item.len() / 64)?;
                self.array(Some(&indices[i..=i]), item.as_raw(), scope, &mut next)?;
                if i + 1 < indices.len() {
                    pending.push((item, steps, State::Subscript(i + 1)));
                }
            } else {
                self.apply_one(step, item.as_raw(), scope, &mut next)?;
            }
            pending.extend(next.drain(..).rev().map(|v| (v, rest, State::Start)));
        }
        Ok(false)
    }

    /// Comparisons and arithmetic both unwrap operands one level in lax mode.
    pub(crate) fn operands(
        &mut self,
        expr: &Expression,
        scope: Scope<'_>,
    ) -> EvalResult<Vec<OwnedJsonb>> {
        let items = self.evaluate(expr, scope)?;
        // Scalar comparisons are common inside filters. Keep the original buffer.
        if self.strict || (items.len() == 1 && !items[0].as_raw().is_array()?) {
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
