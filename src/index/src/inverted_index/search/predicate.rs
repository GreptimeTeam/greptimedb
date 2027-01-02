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

use std::collections::BTreeSet;

use crate::Bytes;

/// Enumerates types of predicates for value filtering.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum Predicate {
    /// Predicate for matching values in a list.
    InList(InListPredicate),

    /// Predicate for matching values within a range.
    Range(RangePredicate),

    /// Predicate for matching values against a regex pattern.
    RegexMatch(RegexMatchPredicate),
}

/// `InListPredicate` contains a list of acceptable values. A value needs to match at least
/// one of the elements (logical OR semantic) for the predicate to be satisfied.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct InListPredicate {
    /// List of acceptable values.
    pub list: BTreeSet<Bytes>,
}

/// `Bound` is a sub-component of a range, representing a single-sided limit that could be inclusive or exclusive.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct Bound {
    /// Whether the bound is inclusive or exclusive.
    pub inclusive: bool,
    /// The value of the bound.
    pub value: Bytes,
}

/// `Range` defines a single continuous range which can optionally have a lower and/or upper limit.
/// Both the lower and upper bounds must be satisfied for the range condition to be true.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct Range {
    /// The lower bound of the range.
    pub lower: Option<Bound>,
    /// The upper bound of the range.
    pub upper: Option<Bound>,
}

impl Range {
    /// Returns true if `key` is within the range.
    pub fn contains(&self, key: &[u8]) -> bool {
        let above_lower = self.lower.as_ref().is_none_or(|lower| {
            let value = lower.value.as_slice();
            value < key || (lower.inclusive && value == key)
        });
        let below_upper = self.upper.as_ref().is_none_or(|upper| {
            let value = upper.value.as_slice();
            key < value || (upper.inclusive && key == value)
        });
        above_lower && below_upper
    }
}

/// `RangePredicate` encapsulates a range condition. A value must be within the range
/// or equal to the extra key for the predicate to be satisfied.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct RangePredicate {
    /// The range condition.
    pub range: Range,
    /// A key that satisfies the predicate even if it is outside the range.
    pub extra_key: Option<Bytes>,
}

impl RangePredicate {
    /// Returns true if `key` satisfies the predicate.
    pub fn matches(&self, key: &[u8]) -> bool {
        self.range.contains(key) || self.extra_key.as_deref() == Some(key)
    }
}

/// `RegexMatchPredicate` encapsulates a single regex pattern. A value must match
/// the pattern for the predicate to be satisfied.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct RegexMatchPredicate {
    /// The regex pattern.
    pub pattern: String,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_range_predicate_matches() {
        let bound = |value: &str, inclusive| {
            Some(Bound {
                inclusive,
                value: value.into(),
            })
        };
        let keys = ["a", "b", "c", "d", "z"];
        let cases = [
            (None, None, None, vec!["a", "b", "c", "d", "z"]),
            (bound("b", true), None, None, vec!["b", "c", "d", "z"]),
            (bound("b", false), None, None, vec!["c", "d", "z"]),
            (None, bound("c", true), None, vec!["a", "b", "c"]),
            (None, bound("c", false), None, vec!["a", "b"]),
            (bound("b", true), bound("c", true), None, vec!["b", "c"]),
            (bound("b", false), bound("c", false), None, vec![]),
            (bound("c", true), bound("b", true), None, vec![]),
            (None, bound("b", false), Some("z"), vec!["a", "z"]),
            (bound("c", false), None, Some("z"), vec!["d", "z"]),
        ];

        for (lower, upper, extra_key, expected) in cases {
            let predicate = RangePredicate {
                range: Range { lower, upper },
                extra_key: extra_key.map(Bytes::from),
            };
            let matched = keys
                .into_iter()
                .filter(|key| predicate.matches(key.as_bytes()))
                .collect::<Vec<_>>();
            assert_eq!(matched, expected, "{predicate:?}");
        }
    }
}
