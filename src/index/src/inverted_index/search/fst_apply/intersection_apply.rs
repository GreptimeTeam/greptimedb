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
use std::mem::size_of;

use fst::map::OpBuilder;
use fst::{Automaton as _, IntoStreamer, Streamer};
use regex_automata::Anchored;
use regex_automata::dfa::Automaton;
use regex_automata::dfa::dense::DFA;
use regex_automata::util::primitives::StateID;
use regex_automata::util::start::Config;
use snafu::{ResultExt, ensure};

use crate::Bytes;
use crate::inverted_index::FstMap;
use crate::inverted_index::error::{
    EmptyPredicatesSnafu, IntersectionApplierWithInListSnafu, ParseDFASnafu, Result,
};
use crate::inverted_index::search::fst_apply::FstApplier;
use crate::inverted_index::search::predicate::{Predicate, Range, RangePredicate};

/// `IntersectionFstApplier` applies intersection operations on an FstMap using specified ranges and regex patterns.
pub struct IntersectionFstApplier {
    /// A list of `Range` which define inclusive or exclusive ranges for keys to be queried in the FstMap.
    ranges: Vec<Range>,

    /// Keys that satisfy all predicates through a [`RangePredicate::extra_key`], excluding those
    /// already within all `ranges`.
    extra_keys: Vec<Bytes>,

    /// A list of `Dfa` compiled from regular expression patterns.
    dfas: Vec<DfaFstAutomaton>,
}

#[derive(Debug)]
struct DfaFstAutomaton {
    dfa: DFA<Vec<u32>>,
    start: StateID,
    matches_empty: bool,
}

impl DfaFstAutomaton {
    fn new(dfa: DFA<Vec<u32>>) -> Self {
        let config = Config::new().anchored(Anchored::No);
        let start = dfa.start_state(&config).unwrap();
        let matches_empty = dfa.is_match_state(dfa.next_eoi_state(start));
        Self {
            dfa,
            start,
            matches_empty,
        }
    }

    /// Returns true if `key` matches, as if it were found in an FST.
    fn matches(&self, key: &[u8]) -> bool {
        let state = key
            .iter()
            .fold(self.start, |state, byte| self.accept(&state, *byte));
        self.accept_eof(&state)
            .is_some_and(|state| self.is_match(&state))
    }
}

impl fst::Automaton for DfaFstAutomaton {
    type State = StateID;

    #[inline]
    fn start(&self) -> Self::State {
        self.start
    }

    #[inline]
    fn is_match(&self, state: &Self::State) -> bool {
        // fst checks the empty key at the start state without calling accept_eof.
        self.dfa.is_match_state(*state) || (self.matches_empty && *state == self.start)
    }

    #[inline]
    fn can_match(&self, state: &Self::State) -> bool {
        !self.dfa.is_dead_state(*state)
    }

    #[inline]
    fn accept_eof(&self, state: &StateID) -> Option<StateID> {
        if self.dfa.is_match_state(*state) {
            return Some(*state);
        }
        Some(self.dfa.next_eoi_state(*state))
    }

    #[inline]
    fn accept(&self, state: &Self::State, byte: u8) -> Self::State {
        if self.dfa.is_match_state(*state) {
            return *state;
        }
        self.dfa.next_state(*state, byte)
    }
}

impl IntersectionFstApplier {
    fn new(ranges: Vec<RangePredicate>, dfas: Vec<DFA<Vec<u32>>>) -> Self {
        let dfas: Vec<_> = dfas.into_iter().map(DfaFstAutomaton::new).collect();

        // Ranges often share an extra key, so check each distinct one only once.
        let candidates: BTreeSet<_> = ranges
            .iter()
            .filter_map(|range| range.extra_key.as_ref())
            .collect();
        let extra_keys = candidates
            .into_iter()
            // The FST intersection already returns keys within all ranges.
            .filter(|key| !ranges.iter().all(|r| r.range.contains(key)))
            .filter(|key| ranges.iter().all(|r| r.matches(key)))
            .filter(|key| dfas.iter().all(|dfa| dfa.matches(key)))
            .cloned()
            .collect();

        Self {
            ranges: ranges.into_iter().map(|r| r.range).collect(),
            extra_keys,
            dfas,
        }
    }
}

impl FstApplier for IntersectionFstApplier {
    fn apply(&self, fst: &FstMap) -> Vec<u64> {
        let mut op = OpBuilder::new();

        for range in &self.ranges {
            match (range.lower.as_ref(), range.upper.as_ref()) {
                (Some(lower), Some(upper)) => match (lower.inclusive, upper.inclusive) {
                    (true, true) => op.push(fst.range().ge(&lower.value).le(&upper.value)),
                    (true, false) => op.push(fst.range().ge(&lower.value).lt(&upper.value)),
                    (false, true) => op.push(fst.range().gt(&lower.value).le(&upper.value)),
                    (false, false) => op.push(fst.range().gt(&lower.value).lt(&upper.value)),
                },
                (Some(lower), None) => match lower.inclusive {
                    true => op.push(fst.range().ge(&lower.value)),
                    false => op.push(fst.range().gt(&lower.value)),
                },
                (None, Some(upper)) => match upper.inclusive {
                    true => op.push(fst.range().le(&upper.value)),
                    false => op.push(fst.range().lt(&upper.value)),
                },
                (None, None) => op.push(fst),
            }
        }

        for dfa in &self.dfas {
            op.push(fst.search(dfa));
        }

        let mut stream = op.intersection().into_stream();
        let mut values = Vec::new();
        while let Some((_, v)) = stream.next() {
            values.push(v[0].value)
        }
        values.extend(self.extra_keys.iter().filter_map(|key| fst.get(key)));
        values
    }

    fn memory_usage(&self) -> usize {
        let mut size = self.ranges.capacity() * size_of::<Range>();
        for range in &self.ranges {
            size += range
                .lower
                .as_ref()
                .map_or(0, |bound| bound.value.capacity());
            size += range
                .upper
                .as_ref()
                .map_or(0, |bound| bound.value.capacity());
        }

        size += self.extra_keys.capacity() * size_of::<Bytes>();
        size += self.extra_keys.iter().map(|k| k.capacity()).sum::<usize>();

        size += self.dfas.capacity() * size_of::<DfaFstAutomaton>();
        for automaton in &self.dfas {
            size += automaton.dfa.memory_usage();
        }
        size
    }
}

impl IntersectionFstApplier {
    /// Attempts to create an `IntersectionFstApplier` from a list of `Predicate`.
    ///
    /// This function only accepts predicates of the variants `Range` and `RegexMatch`.
    /// It does not accept `InList` predicates and will return an error if any are found.
    /// `InList` predicates are handled by `KeysFstApplier`.
    pub fn try_from(predicates: Vec<Predicate>) -> Result<Self> {
        ensure!(!predicates.is_empty(), EmptyPredicatesSnafu);

        let mut dfas = Vec::with_capacity(predicates.len());
        let mut ranges = Vec::with_capacity(predicates.len());

        for predicate in predicates {
            match predicate {
                Predicate::Range(range) => ranges.push(range),
                Predicate::RegexMatch(regex) => {
                    let dfa = DFA::new(&regex.pattern);
                    let dfa = dfa.map_err(Box::new).context(ParseDFASnafu)?;
                    dfas.push(dfa);
                }
                // Rejection of `InList` predicates is enforced here.
                Predicate::InList(_) => {
                    return IntersectionApplierWithInListSnafu.fail();
                }
            }
        }

        Ok(Self::new(ranges, dfas))
    }
}

impl TryFrom<Vec<Predicate>> for IntersectionFstApplier {
    type Error = crate::inverted_index::error::Error;

    fn try_from(predicates: Vec<Predicate>) -> Result<Self> {
        Self::try_from(predicates)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::inverted_index::error::Error;
    use crate::inverted_index::search::predicate::{Bound, InListPredicate, RegexMatchPredicate};

    fn create_applier_from_range(range: Range) -> Result<IntersectionFstApplier> {
        IntersectionFstApplier::try_from(vec![Predicate::Range(RangePredicate {
            range,
            extra_key: None,
        })])
    }

    fn exclusive_range(
        lower: Option<&str>,
        upper: Option<&str>,
        extra_key: Option<&str>,
    ) -> Predicate {
        let bound = |value: &str| Bound {
            value: value.into(),
            inclusive: false,
        };
        Predicate::Range(RangePredicate {
            range: Range {
                lower: lower.map(bound),
                upper: upper.map(bound),
            },
            extra_key: extra_key.map(Bytes::from),
        })
    }

    fn create_applier_from_pattern(pattern: &str) -> Result<IntersectionFstApplier> {
        IntersectionFstApplier::try_from(vec![Predicate::RegexMatch(RegexMatchPredicate {
            pattern: pattern.to_string(),
        })])
    }

    #[test]
    fn test_intersection_fst_applier_with_ranges() {
        let test_fst = FstMap::from_iter([("aa", 1), ("bb", 2), ("cc", 3)]).unwrap();

        let applier_inclusive_lower = create_applier_from_range(Range {
            lower: Some(Bound {
                value: b"bb".to_vec(),
                inclusive: true,
            }),
            upper: None,
        })
        .unwrap();
        let results = applier_inclusive_lower.apply(&test_fst);
        assert_eq!(results, vec![2, 3]);

        let applier_exclusive_lower = create_applier_from_range(Range {
            lower: Some(Bound {
                value: b"bb".to_vec(),
                inclusive: false,
            }),
            upper: None,
        })
        .unwrap();
        let results = applier_exclusive_lower.apply(&test_fst);
        assert_eq!(results, vec![3]);

        let applier_inclusive_upper = create_applier_from_range(Range {
            lower: None,
            upper: Some(Bound {
                value: b"bb".to_vec(),
                inclusive: true,
            }),
        })
        .unwrap();
        let results = applier_inclusive_upper.apply(&test_fst);
        assert_eq!(results, vec![1, 2]);

        let applier_exclusive_upper = create_applier_from_range(Range {
            lower: None,
            upper: Some(Bound {
                value: b"bb".to_vec(),
                inclusive: false,
            }),
        })
        .unwrap();
        let results = applier_exclusive_upper.apply(&test_fst);
        assert_eq!(results, vec![1]);

        let applier_inclusive_bounds = create_applier_from_range(Range {
            lower: Some(Bound {
                value: b"aa".to_vec(),
                inclusive: true,
            }),
            upper: Some(Bound {
                value: b"cc".to_vec(),
                inclusive: true,
            }),
        })
        .unwrap();
        let results = applier_inclusive_bounds.apply(&test_fst);
        assert_eq!(results, vec![1, 2, 3]);

        let applier_exclusive_bounds = create_applier_from_range(Range {
            lower: Some(Bound {
                value: b"aa".to_vec(),
                inclusive: false,
            }),
            upper: Some(Bound {
                value: b"cc".to_vec(),
                inclusive: false,
            }),
        })
        .unwrap();
        let results = applier_exclusive_bounds.apply(&test_fst);
        assert_eq!(results, vec![2]);
    }

    #[test]
    fn test_intersection_fst_applier_with_valid_pattern() {
        let test_fst = FstMap::from_iter([("123", 1), ("abc", 2)]).unwrap();

        let cases = vec![
            ("1", vec![1]),
            ("2", vec![1]),
            ("3", vec![1]),
            ("^1", vec![1]),
            ("^2", vec![]),
            ("^3", vec![]),
            ("^1.*", vec![1]),
            ("^.*2", vec![1]),
            ("^.*3", vec![1]),
            ("1$", vec![]),
            ("2$", vec![]),
            ("3$", vec![1]),
            ("1.*$", vec![1]),
            ("2.*$", vec![1]),
            ("3.*$", vec![1]),
            ("^1..$", vec![1]),
            ("^.2.$", vec![1]),
            ("^..3$", vec![1]),
            ("^[0-9]", vec![1]),
            ("^[0-9]+$", vec![1]),
            ("^[0-9][0-9]$", vec![]),
            ("^[0-9][0-9][0-9]$", vec![1]),
            ("^123$", vec![1]),
            ("a", vec![2]),
            ("b", vec![2]),
            ("c", vec![2]),
            ("^a", vec![2]),
            ("^b", vec![]),
            ("^c", vec![]),
            ("^a.*", vec![2]),
            ("^.*b", vec![2]),
            ("^.*c", vec![2]),
            ("a$", vec![]),
            ("b$", vec![]),
            ("c$", vec![2]),
            ("a.*$", vec![2]),
            ("b.*$", vec![2]),
            ("c.*$", vec![2]),
            ("^.[a-z]", vec![2]),
            ("^abc$", vec![2]),
            ("^ab$", vec![]),
            ("abc$", vec![2]),
            ("^a.c$", vec![2]),
            ("^..c$", vec![2]),
            ("ab", vec![2]),
            (".*", vec![1, 2]),
            ("", vec![1, 2]),
            ("^$", vec![]),
            ("1|a", vec![1, 2]),
            ("^123$|^abc$", vec![1, 2]),
            ("^123$|d", vec![1]),
        ];

        for (pattern, expected) in cases {
            let applier = create_applier_from_pattern(pattern).unwrap();
            let results = applier.apply(&test_fst);
            assert_eq!(results, expected);
        }
    }

    #[test]
    fn test_regex_matches_empty_keys_and_prefixes() {
        let entries = [("", 1), ("a", 2), ("aa", 3), ("ab", 4), ("北京", 5)];
        let fst = FstMap::from_iter(entries).unwrap();

        for pattern in [
            "",
            "^$",
            ".*",
            "^a*$",
            "^a$",
            "a",
            "^(北京)?$",
            ".+",
            r"(?-u:\b)",
        ] {
            let regex = regex::Regex::new(pattern).unwrap();
            let expected: Vec<_> = entries
                .iter()
                .filter(|(key, _)| regex.is_match(key))
                .map(|(_, value)| *value)
                .collect();
            let applier = create_applier_from_pattern(pattern).unwrap();
            assert_eq!(applier.apply(&fst), expected, "{pattern}");
        }
    }

    #[test]
    fn test_intersection_fst_applier_with_composite_predicates() {
        let test_fst = FstMap::from_iter([("aa", 1), ("bb", 2), ("cc", 3)]).unwrap();

        let applier = IntersectionFstApplier::try_from(vec![
            Predicate::Range(RangePredicate {
                range: Range {
                    lower: Some(Bound {
                        value: b"aa".to_vec(),
                        inclusive: true,
                    }),
                    upper: Some(Bound {
                        value: b"cc".to_vec(),
                        inclusive: true,
                    }),
                },
                extra_key: None,
            }),
            Predicate::RegexMatch(RegexMatchPredicate {
                pattern: "a.?".to_string(),
            }),
        ])
        .unwrap();
        let results = applier.apply(&test_fst);
        assert_eq!(results, vec![1]);

        let applier = IntersectionFstApplier::try_from(vec![
            Predicate::Range(RangePredicate {
                range: Range {
                    lower: Some(Bound {
                        value: b"aa".to_vec(),
                        inclusive: false,
                    }),
                    upper: Some(Bound {
                        value: b"cc".to_vec(),
                        inclusive: true,
                    }),
                },
                extra_key: None,
            }),
            Predicate::RegexMatch(RegexMatchPredicate {
                pattern: "a.?".to_string(),
            }),
        ])
        .unwrap();
        let results = applier.apply(&test_fst);
        assert!(results.is_empty());
    }

    #[test]
    fn test_intersection_fst_applier_with_extra_key() {
        let test_fst = FstMap::from_iter([("a", 1), ("b", 2), ("c", 3), ("z", 4)]).unwrap();
        let above = |lower, extra_key| exclusive_range(Some(lower), None, extra_key);
        let below = |upper, extra_key| exclusive_range(None, Some(upper), extra_key);
        let between = |lower, upper| exclusive_range(Some(lower), Some(upper), None);
        let regex = |pattern: &str| {
            Predicate::RegexMatch(RegexMatchPredicate {
                pattern: pattern.to_string(),
            })
        };

        let z = Some("z");
        let cases = [
            (vec![below("b", z)], vec![1, 4]),
            // The FST doesn't have the extra key.
            (vec![below("b", Some("y"))], vec![1]),
            // The extra key of one range is within the other range.
            (vec![above("a", None), below("c", z)], vec![2, 4]),
            // The other range excludes the extra key.
            (vec![below("c", None), below("b", z)], vec![1]),
            (vec![between("a", "c"), below("c", z)], vec![2]),
            (vec![below("b", Some("y")), below("b", z)], vec![1]),
            // The extra key is returned only once.
            (vec![below("b", z), below("c", z)], vec![1, 4]),
            (vec![above("b", z)], vec![3, 4]),
            (vec![above("b", z), above("a", z)], vec![3, 4]),
            // The extra key must also match the regex.
            (vec![below("c", z), regex("^[az]$")], vec![1, 4]),
            (vec![below("c", z), regex("z")], vec![4]),
            (vec![below("c", z), regex("^a")], vec![1]),
        ];

        for (predicates, expected) in cases {
            let applier = IntersectionFstApplier::try_from(predicates.clone()).unwrap();
            assert_eq!(applier.apply(&test_fst), expected, "{predicates:?}");
        }
    }

    #[test]
    fn test_intersection_fst_applier_with_invalid_pattern() {
        let result = create_applier_from_pattern("a(");
        assert!(matches!(result, Err(Error::ParseDFA { .. })));
    }

    #[test]
    fn test_intersection_fst_applier_with_empty_predicates() {
        let result = IntersectionFstApplier::try_from(vec![]);
        assert!(matches!(result, Err(Error::EmptyPredicates { .. })));
    }

    #[test]
    fn test_intersection_fst_applier_with_in_list_predicate() {
        let result = IntersectionFstApplier::try_from(vec![Predicate::InList(InListPredicate {
            list: BTreeSet::from_iter([b"one".to_vec(), b"two".to_vec()]),
        })]);
        assert!(matches!(
            result,
            Err(Error::IntersectionApplierWithInList { .. })
        ));
    }

    #[test]
    fn test_intersection_fst_applier_memory_usage() {
        let applier = IntersectionFstApplier::new(vec![], vec![]);

        assert_eq!(applier.memory_usage(), 0);

        let dfa = DFA::new("^abc$").unwrap();
        assert_eq!(dfa.memory_usage(), 320);

        let applier = IntersectionFstApplier::new(
            vec![RangePredicate {
                range: Range {
                    lower: Some(Bound {
                        value: b"aa".to_vec(),
                        inclusive: true,
                    }),
                    upper: Some(Bound {
                        value: b"cc".to_vec(),
                        inclusive: true,
                    }),
                },
                extra_key: None,
            }],
            vec![dfa],
        );
        assert_eq!(
            applier.memory_usage(),
            size_of::<Range>() + 4 + size_of::<DfaFstAutomaton>() + 320
        );

        let predicates = vec![exclusive_range(None, Some("b"), Some("zz"))];
        let applier = IntersectionFstApplier::try_from(predicates).unwrap();
        assert_eq!(applier.extra_keys, vec![b"zz".to_vec()]);
        assert_eq!(
            applier.memory_usage(),
            size_of::<Range>() + 1 + applier.extra_keys.capacity() * size_of::<Bytes>() + 2
        );
    }
}
