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
    Accessor, Comparison, Edge, EvalResult, Evaluation, Expression, Lineage, Predicate, Scope,
    Source, Temporal, item,
};

// None is SQL/JSON unknown. Only a top-level predicate materializes it as JSON null.
type Truth = Option<bool>;

impl Evaluation<'_> {
    pub(crate) fn test(&mut self, predicate: &Predicate, scope: Scope<'_>) -> EvalResult<Truth> {
        self.charge(1)?;
        let scope = Scope {
            suppress_errors: true,
            ..scope
        };
        match self.test_inner(predicate, scope) {
            // Structural, arithmetic and conversion errors become unknown here.
            // Invalid parameters, evaluation limits and corrupt data still fail.
            Err(e) if e.suppressible() => Ok(None),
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
            Predicate::Regex(expr, pattern) if self.needs_temporal => {
                let values = self.typed_operands(expr, scope, true)?;
                self.any_match(values.iter().map(|item| match item {
                    Operand::Json(value) => {
                        Ok(value.as_raw().as_str()?.map(|s| pattern.is_match(&s)))
                    }
                    Operand::Temporal(_) => Ok(None),
                }))
            }
            Predicate::Regex(expr, pattern) => {
                let values = self.operands(expr, scope)?;
                self.any_match(
                    values
                        .iter()
                        .map(|item| Ok(item.as_raw().as_str()?.map(|s| pattern.is_match(&s)))),
                )
            }
            Predicate::Compare(left, op, right) if self.needs_temporal => {
                let left = self.typed_operands(left, scope, true)?;
                let right =
                    self.typed_operands(right, scope, !matches!(op, Comparison::StartsWith))?;
                let session = self.session;
                self.any_match(left.iter().flat_map(|a| {
                    right.iter().map(move |b| match (a, b) {
                        (Operand::Json(a), Operand::Json(b)) => {
                            compare(a.as_raw(), *op, b.as_raw())
                        }
                        _ if matches!(op, Comparison::StartsWith) => Ok(None),
                        (Operand::Temporal(a), Operand::Temporal(b)) => Ok(a
                            .compare(*b, session)?
                            .map(|order| compare_order(*op, order))),
                        (Operand::Json(v), _) | (_, Operand::Json(v)) => Ok(v
                            .as_raw()
                            .is_null()?
                            .then_some(matches!(op, Comparison::Ne))),
                    })
                }))
            }
            Predicate::Compare(left, op, right) => {
                let left = self.operands(left, scope)?;
                // A parsed literal is always a scalar. Borrow it rather than
                // cloning its bytes and allocating a sequence per candidate.
                let values;
                let right = if let Expression::Literal(value) = right {
                    self.charge(1 + value.len() / 64)?;
                    std::slice::from_ref(value)
                } else {
                    // A prefix is one string, not a sequence of alternatives.
                    values = if matches!(op, Comparison::StartsWith) {
                        self.evaluate(right, scope)?
                    } else {
                        self.operands(right, scope)?
                    };
                    &values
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
        if !self.strict
            && let Expression::Unary { operand, .. } = expr
        {
            // A terminal unary sign only needs to find a numeric item.
            for item in self.operands(operand, scope)? {
                if item.as_raw().is_number()? {
                    return Ok(true);
                }
            }
            return Ok(false);
        }
        let mut found = false;
        let stop = !self.strict;
        self.visit(expr, scope, &mut |_, _| {
            found = true;
            stop
        })?;
        Ok(found)
    }

    // A temporal scalar has an ISO spelling for JSON output, but is not a
    // string inside a predicate. Only paths using temporal methods need this.
    fn typed_operands(
        &mut self,
        expr: &Expression,
        scope: Scope<'_>,
        unwrap: bool,
    ) -> EvalResult<Vec<Operand>> {
        let mut items = Vec::new();
        self.visit(expr, scope, &mut |value, temporal| {
            items.push(match temporal {
                Some(time) => Operand::Temporal(time),
                None => Operand::Json(value),
            });
            false
        })?;
        if self.strict || !unwrap {
            return Ok(items);
        }
        let mut result = Vec::with_capacity(items.len());
        for item in items {
            if let Operand::Json(value) = &item
                && let Some(values) = value.as_raw().array_values()?
            {
                result.extend(values.into_iter().map(Operand::Json));
            } else {
                result.push(item);
            }
        }
        Ok(result)
    }

    /// Visit complete results in path order. Returning true from `emit` stops
    /// traversal (lax existence); otherwise even later errors are observable.
    pub(super) fn visit(
        &mut self,
        expr: &Expression,
        scope: Scope<'_>,
        emit: &mut impl FnMut(OwnedJsonb, Option<Temporal>) -> bool,
    ) -> EvalResult<()> {
        let Expression::Path(source, steps) = expr else {
            return self.visit_computed(expr, &[], scope, emit);
        };
        let (root, id) = match source {
            Source::Root => (self.root.to_owned(), 0),
            Source::Current => (scope.current.to_owned(), scope.current_id),
            Source::Variable(name) => {
                let value = self.variable(name)?;
                let id = self
                    .identities
                    .as_mut()
                    .map_or(0, |ids| ids.child(Edge::Variable(name.clone())));
                (value, id)
            }
            Source::Computed(inner) => return self.visit_computed(inner, steps, scope, emit),
        };
        let temporal = if matches!(source, Source::Current) {
            scope.current_time
        } else {
            None
        };
        self.visit_path(root, (id, temporal), steps, scope, emit)?;
        Ok(())
    }

    fn visit_computed(
        &mut self,
        base: &Expression,
        steps: &[Accessor],
        scope: Scope<'_>,
        emit: &mut impl FnMut(OwnedJsonb, Option<Temporal>) -> bool,
    ) -> EvalResult<()> {
        // Finish the operand before applying a unary sign, but emit each
        // signed value through its remaining accessors before signing the next.
        let (items, sign) = match base {
            Expression::Unary { negative, operand } => {
                let items = self.operands(operand, scope)?;
                self.charge(items.len())?;
                (items, Some(*negative))
            }
            _ => (self.evaluate(base, scope)?, None),
        };
        for mut item in items {
            if let Some(negative) = sign {
                item::sign(&mut item, negative)?;
            }
            let stop = if steps.is_empty() {
                emit(item, None)
            } else {
                self.visit_path(item, (0, None), steps, scope, emit)?
            };
            if stop {
                break;
            }
        }
        Ok(())
    }

    fn visit_path(
        &mut self,
        root: OwnedJsonb,
        (id, temporal): (u64, Option<Temporal>),
        steps: &[Accessor],
        scope: Scope<'_>,
        emit: &mut impl FnMut(OwnedJsonb, Option<Temporal>) -> bool,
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
        #[derive(Clone, Copy)]
        struct Branch {
            id: u64,
            temporal: Option<Temporal>,
            descended: bool,
            /// Pending siblings to retain if the level-zero attempt of `.**` fails.
            resume_at: Option<usize>,
        }
        let branch = Branch {
            id,
            temporal,
            descended: scope.descended,
            resume_at: None,
        };
        let mut pending = vec![(root, steps, State::Start, branch)];
        let mut next = Vec::new();
        let mut lineage = Lineage::default();
        while let Some((item, steps, state, mut branch)) = pending.pop() {
            let Some((step, rest)) = steps.split_first() else {
                if emit(item, branch.temporal) {
                    return Ok(true);
                }
                continue;
            };
            let scope = Scope {
                descended: branch.descended,
                ..scope
            };
            if !self.strict
                && matches!(state, State::Start | State::Array(_))
                && (step.unwraps_array() || matches!(step, Accessor::Array(None)))
                && let Some(len) = item.as_raw().array_length()?
            {
                let implicit = step.unwraps_array();
                let index = if let State::Array(i) = state { i } else { 0 };
                if index == 0 && !implicit {
                    self.charge(1)?;
                }
                // Indexed lookup rescans the prefix. After four probes,
                // switch to one linear pass for the rest of the array.
                const LAZY_PREFIX: usize = 4;
                let count = if index < LAZY_PREFIX { 1 } else { len - index };
                let mut tracking = self.track_children(count)?;
                let mut child = |(i, v)| {
                    let mut branch = branch;
                    if let Some(ids) = &mut tracking {
                        branch.id = ids.child(Edge::Index(branch.id, i));
                    }
                    if implicit {
                        (v, steps, State::Unwrapped, branch)
                    } else {
                        (v, rest, State::Start, branch)
                    }
                };
                if index < LAZY_PREFIX {
                    if let Some(value) = item.as_raw().get_by_index(index)? {
                        if index + 1 < len {
                            pending.push((item, steps, State::Array(index + 1), branch));
                        }
                        pending.push(child((index, value)));
                    }
                } else if let Some(values) = item.as_raw().array_values()? {
                    pending.extend(values.into_iter().enumerate().skip(index).rev().map(child));
                }
                continue;
            }
            // PostgreSQL tries level zero separately. In a non-throwing context
            // a container still searches its children if that attempt fails.
            let try_self = scope.suppress_errors
                && step.includes_self()
                && (item.as_raw().is_array()? || item.as_raw().is_object()?);
            lineage.parent = branch.id;
            lineage.temporal = branch.temporal;
            lineage.children.clear();
            let result = if let Accessor::Array(Some(indices)) = step
                && indices.len() > 1
            {
                // Delay the next bound: it may itself fail (e.g. $[0, 1/0]).
                let i = if let State::Subscript(i) = state {
                    i
                } else {
                    0
                };
                self.charge(1 + item.len() / 64)?;
                let result = self.array(
                    Some(&indices[i..=i]),
                    item.as_raw(),
                    scope,
                    &mut next,
                    &mut lineage,
                );
                if i + 1 < indices.len() {
                    pending.push((item, steps, State::Subscript(i + 1), branch));
                }
                result
            } else {
                self.apply_one(step, item.as_raw(), scope, &mut next, &mut lineage)
            };
            if let Err(error) = result {
                if let Some(mark) = branch.resume_at
                    && error.suppressible()
                {
                    pending.truncate(mark);
                    next.clear();
                    continue;
                }
                return Err(error);
            }
            branch.descended |= matches!(step, Accessor::Descendants(_));
            branch.temporal = lineage.temporal;
            debug_assert!(lineage.children.is_empty() || lineage.children.len() == next.len());
            for (i, value) in next.drain(..).enumerate().rev() {
                branch.id = lineage.children.get(i).copied().unwrap_or(lineage.parent);
                if try_self && i == 0 {
                    branch.resume_at = Some(pending.len());
                }
                pending.push((value, rest, State::Start, branch));
            }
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

enum Operand {
    Json(OwnedJsonb),
    Temporal(Temporal),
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
    Ok(Some(compare_order(op, order)))
}

fn compare_order(op: Comparison, order: std::cmp::Ordering) -> bool {
    match op {
        Comparison::Eq => order.is_eq(),
        Comparison::Ne => !order.is_eq(),
        Comparison::Lt => order.is_lt(),
        Comparison::Le => order.is_le(),
        Comparison::Gt => order.is_gt(),
        Comparison::Ge => order.is_ge(),
        Comparison::StartsWith => unreachable!("prefix matching does not use ordering"),
    }
}
