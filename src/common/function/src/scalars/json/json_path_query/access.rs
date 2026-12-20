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
use jsonb::{Number, OwnedJsonb, RawJsonb};

use crate::scalars::json::json_path_query::{
    EvalResult, Evaluation, Index, Levels, Scope, StructuralSnafu, Subscript,
};

impl Index {
    /// SQL/JSON truncates toward zero. Correct jsonb's nearest-integer rounding
    /// without converting an exact decimal just below an integer to a float.
    pub(crate) fn position(number: Number) -> Option<i32> {
        let mut n = number.to_i64()?;
        if (n > 0 && number < Number::Int64(n)) || (n < 0 && number > Number::Int64(n)) {
            n -= n.signum();
        }
        i32::try_from(n).ok()
    }
}

impl Evaluation<'_> {
    /// Evaluates an ordered list of positions and inclusive ranges or `[*]`.
    pub(crate) fn array(
        &mut self,
        indices: Option<&[Subscript]>,
        item: RawJsonb<'_>,
        scope: Scope<'_>,
        out: &mut Vec<OwnedJsonb>,
    ) -> EvalResult<()> {
        let len = item.array_length()?;
        if self.strict && len.is_none() {
            if scope.descended {
                return Ok(());
            }
            return StructuralSnafu {
                reason: "expected an array",
            }
            .fail();
        }
        let Some(indices) = indices else {
            match item.array_values()? {
                Some(values) => out.extend(values),
                None => out.push(item.to_owned()),
            }
            return Ok(());
        };

        // Resolve last against each input array. Keep offsets signed until clipping,
        // including last = -1 on empty arrays. Lax mode wraps non-arrays once.
        let size = len.unwrap_or(1) as i64;
        let mut values = None;
        for subscript in indices {
            self.charge(1)?;
            let start = self.resolve(&subscript.start, size, scope)?;
            let end = match &subscript.end {
                Some(end) => self.resolve(end, size, scope)?,
                None => start,
            };
            if self.strict && !scope.descended && (start < 0 || end >= size || start > end) {
                return StructuralSnafu {
                    reason: "array subscript is out of bounds",
                }
                .fail();
            }
            let (start, end) = (start.max(0), end.min(size - 1));
            if start > end {
                continue;
            }
            if len.is_none() {
                self.charge(1 + item.len() / 64)?;
                out.push(item.to_owned());
            } else if indices.len() == 1 && start == end {
                out.extend(item.get_by_index(start as usize)?);
            } else {
                // Materialize once, not once per subscript. Input order and duplicate
                // positions in a list are both observable in the result sequence.
                if values.is_none() {
                    values = item.array_values()?;
                }
                let range = start as usize..=end as usize;
                let selected = values
                    .as_ref()
                    .and_then(|v| v.get(range))
                    .ok_or(jsonb::Error::InvalidJsonb)?;
                for value in selected {
                    self.charge(1 + value.len() / 64)?;
                    out.push(value.clone());
                }
            }
        }
        Ok(())
    }

    fn resolve(&mut self, index: &Index, size: i64, scope: Scope<'_>) -> EvalResult<i64> {
        match index {
            Index::Position(i) => Ok(i64::from(*i)),
            Index::Last(offset) => match i32::try_from(size - 1 + offset) {
                Ok(i) => Ok(i64::from(i)),
                Err(_) => StructuralSnafu {
                    reason: "array subscript is out of integer range",
                }
                .fail(),
            },
            Index::Path(expr) => {
                let values = self.evaluate(expr, scope)?;
                if let [value] = values.as_slice()
                    && let Some(n) = value.as_raw().as_number()?.and_then(Index::position)
                {
                    return Ok(i64::from(n));
                }
                StructuralSnafu {
                    reason: "array subscript must be a single numeric value",
                }
                .fail()
            }
        }
    }

    /// Selects `.**` matches from the specified levels in preorder.
    pub(crate) fn descendants(
        &mut self,
        levels: &Levels,
        item: RawJsonb<'_>,
        out: &mut Vec<OwnedJsonb>,
    ) -> EvalResult<()> {
        // A reversed stack gives depth-first document order without recursive calls
        // on arbitrarily nested input. Level zero is the input itself.
        let mut stack = vec![(item.to_owned(), 0)];
        while let Some((value, depth)) = stack.pop() {
            self.charge(1 + value.len() / 64)?;
            let raw = value.as_raw();
            let kind = raw.jsonb_item_type()?;
            let (select, visit_children) = match levels {
                Levels::Range(range) => (range.contains(&depth), depth < *range.end()),
                Levels::Leaves => (
                    depth > 0
                        && !matches!(kind, JsonbItemType::Array(_) | JsonbItemType::Object(_)),
                    true,
                ),
            };
            if visit_children {
                if let Some(children) = raw.array_values()? {
                    stack.extend(children.into_iter().rev().map(|v| (v, depth + 1)));
                } else if let Some(entries) = raw.object_each()? {
                    stack.extend(entries.into_iter().rev().map(|(_, v)| (v, depth + 1)));
                }
            }
            if select {
                out.push(value);
            }
        }
        Ok(())
    }
}
