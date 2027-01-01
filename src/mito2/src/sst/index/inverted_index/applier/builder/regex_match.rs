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

use datafusion_expr::Expr as DfExpr;
use datafusion_expr::expr::Like;
use index::inverted_index::search::predicate::{Predicate, RegexMatchPredicate};

use crate::error::Result;
use crate::sst::index::inverted_index::applier::builder::InvertedIndexApplierBuilder;

impl InvertedIndexApplierBuilder<'_> {
    /// Collects a regex match expression in the form of `column ~ pattern`.
    pub(crate) fn collect_regex_match(&mut self, column: &DfExpr, pattern: &DfExpr) -> Result<()> {
        let Some(pattern) = Self::nonnull_lit(pattern)
            .and_then(|value| value.try_as_str())
            .flatten()
        else {
            return Ok(());
        };
        self.add_regex(column, pattern.to_owned())
    }

    /// Collects `column LIKE pattern` by its literal prefix (see
    /// [`like_regex`]). Negated, case-insensitive and escaped patterns are left
    /// out: the index only prunes, and these don't translate exactly.
    pub(crate) fn collect_like(&mut self, like: &Like) -> Result<()> {
        if like.negated || like.case_insensitive || like.escape_char.is_some() {
            return Ok(());
        }
        let Some(pattern) = Self::nonnull_lit(&like.pattern)
            .and_then(|value| value.try_as_str())
            .flatten()
        else {
            return Ok(());
        };
        match like_regex(pattern) {
            Some(regex) => self.add_regex(&like.expr, regex),
            None => Ok(()),
        }
    }

    /// Collects `starts_with(column, prefix)` as a regex. An empty prefix
    /// matches every key, so it is left out.
    pub(crate) fn collect_starts_with(&mut self, args: &[DfExpr]) -> Result<()> {
        let [column, prefix] = args else {
            return Ok(());
        };
        let Some(prefix) = Self::nonnull_lit(prefix)
            .and_then(|value| value.try_as_str())
            .flatten()
            .filter(|prefix| !prefix.is_empty())
        else {
            return Ok(());
        };
        self.add_regex(column, format!("^{}", regex::escape(prefix)))
    }

    fn add_regex(&mut self, column: &DfExpr, pattern: String) -> Result<()> {
        let Some((target, data_type)) = self.expr_to_index_target(column)? else {
            return Ok(());
        };
        if !data_type.is_string() {
            return Ok(());
        }
        self.add_predicate(
            target,
            Predicate::RegexMatch(RegexMatchPredicate { pattern }),
        );
        Ok(())
    }
}

/// Returns a regex for the values that start with the literal prefix of the
/// LIKE `pattern`, and equal it if the pattern has no wildcard. Returns `None`
/// if there is no such prefix, or the pattern has a backslash, which LIKE
/// treats as an escape even without an escape character.
///
/// Only the prefix is kept: the index compiles a regex into a DFA without a
/// size limit, and wildcards in the middle can make that exponential.
fn like_regex(pattern: &str) -> Option<String> {
    if pattern.contains('\\') {
        return None;
    }
    match pattern.find(['%', '_']) {
        None => Some(format!("^{}$", regex::escape(pattern))),
        Some(0) => None,
        Some(end) => Some(format!("^{}", regex::escape(&pattern[..end]))),
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashSet;

    use store_api::region_request::PathType;

    use super::*;
    use crate::error::Error;
    use crate::sst::index::inverted_index::applier::builder::tests::{
        field_column, int64_lit, nonexistent_column, string_lit, tag_column, test_object_store,
        test_region_metadata,
    };
    use crate::sst::index::puffin_manager::PuffinManagerFactory;

    #[test]
    fn test_regex_match_basic() {
        let (_d, factory) = PuffinManagerFactory::new_for_test_block("test_regex_match_basic_");
        let metadata = test_region_metadata();
        let mut builder = InvertedIndexApplierBuilder::new(
            "test".to_string(),
            PathType::Bare,
            test_object_store(),
            &metadata,
            HashSet::from_iter([1, 2, 3]),
            factory,
        );

        builder
            .collect_regex_match(&tag_column(), &string_lit("abc"))
            .unwrap();

        let predicates = builder
            .output
            .get(&index::target::IndexTarget::ColumnId(1))
            .unwrap();
        assert_eq!(predicates.len(), 1);
        assert_eq!(
            predicates[0],
            Predicate::RegexMatch(RegexMatchPredicate {
                pattern: "abc".to_string()
            })
        );
    }

    #[test]
    fn test_regex_match_field_column() {
        let (_d, factory) =
            PuffinManagerFactory::new_for_test_block("test_regex_match_field_column_");
        let metadata = test_region_metadata();
        let mut builder = InvertedIndexApplierBuilder::new(
            "test".to_string(),
            PathType::Bare,
            test_object_store(),
            &metadata,
            HashSet::from_iter([1, 2, 3]),
            factory,
        );

        builder
            .collect_regex_match(&field_column(), &string_lit("abc"))
            .unwrap();

        let predicates = builder
            .output
            .get(&index::target::IndexTarget::ColumnId(3))
            .unwrap();
        assert_eq!(predicates.len(), 1);
        assert_eq!(
            predicates[0],
            Predicate::RegexMatch(RegexMatchPredicate {
                pattern: "abc".to_string()
            })
        );
    }

    #[test]
    fn test_regex_match_type_mismatch() {
        let (_d, factory) =
            PuffinManagerFactory::new_for_test_block("test_regex_match_type_mismatch_");
        let metadata = test_region_metadata();
        let mut builder = InvertedIndexApplierBuilder::new(
            "test".to_string(),
            PathType::Bare,
            test_object_store(),
            &metadata,
            HashSet::from_iter([1, 2, 3]),
            factory,
        );

        builder
            .collect_regex_match(&tag_column(), &int64_lit(123))
            .unwrap();

        assert!(builder.output.is_empty());
    }

    #[test]
    fn test_regex_match_type_nonexist_column() {
        let (_d, factory) =
            PuffinManagerFactory::new_for_test_block("test_regex_match_type_nonexist_column_");
        let metadata = test_region_metadata();
        let mut builder = InvertedIndexApplierBuilder::new(
            "test".to_string(),
            PathType::Bare,
            test_object_store(),
            &metadata,
            HashSet::from_iter([1, 2, 3]),
            factory,
        );

        let res = builder.collect_regex_match(&nonexistent_column(), &string_lit("abc"));
        assert!(matches!(res, Err(Error::ColumnNotFound { .. })));
        assert!(builder.output.is_empty());
    }

    fn like(expr: DfExpr, pattern: &str, negated: bool, case_insensitive: bool) -> Like {
        Like::new(
            negated,
            Box::new(expr),
            Box::new(string_lit(pattern)),
            None,
            case_insensitive,
        )
    }

    #[test]
    fn test_like_and_starts_with_collect_anchored_regexes() {
        let (_d, factory) = PuffinManagerFactory::new_for_test_block("test_like_regex_");
        let metadata = test_region_metadata();
        // Column `c` (id 3) is a string without the index.
        let mut builder = InvertedIndexApplierBuilder::new(
            "test".to_string(),
            PathType::Bare,
            test_object_store(),
            &metadata,
            HashSet::from_iter([1, 2]),
            factory,
        );
        for pattern in ["a.b_%", "host-1", "a%b_c"] {
            builder
                .collect_like(&like(tag_column(), pattern, false, false))
                .unwrap();
        }
        for prefix in ["host-1*", ""] {
            builder
                .collect_starts_with(&[tag_column(), string_lit(prefix)])
                .unwrap();
        }
        // Left out: negated, case-insensitive, with a backslash, without a
        // literal prefix, and on a column without the index.
        for like in [
            like(tag_column(), "a%", true, false),
            like(tag_column(), "a%", false, true),
            like(tag_column(), "a\\%%", false, false),
            like(tag_column(), "%a", false, false),
            like(tag_column(), "_a", false, false),
            like(field_column(), "a%", false, false),
        ] {
            builder.collect_like(&like).unwrap();
        }
        assert_eq!(builder.output.len(), 1);
        let patterns: Vec<_> = builder.output[&index::target::IndexTarget::ColumnId(1)]
            .iter()
            .map(|predicate| match predicate {
                Predicate::RegexMatch(regex) => regex.pattern.as_str(),
                other => panic!("{other:?}"),
            })
            .collect();
        assert_eq!(patterns, [r"^a\.b", r"^host\-1$", r"^a", r"^host\-1\*"]);
    }

    /// The index searches its keys for the regex unanchored, like
    /// `Regex::is_match`. The regex must keep every value LIKE matches, and
    /// select exactly those of a pattern without wildcards.
    #[test]
    fn test_like_regex_keeps_the_values_like_matches() {
        use datatypes::arrow::array::{Scalar, StringArray};
        use datatypes::arrow::compute::kernels::comparison::like;

        let values = StringArray::from(vec![
            "", "a", "ab", "abc", "a.c", "axc", "a\nc", "Abc", "ba", "a%c", "a_c", "中文b", "中",
            "aé", "(a)x", "[a]", "a+b",
        ]);
        for pattern in [
            "a", "a%", "a_c", "a.c", "a%c", "中%", "a_", "(a)%", "[a]", "a+%", "ab", "",
        ] {
            let regex = regex::Regex::new(&like_regex(pattern).unwrap()).unwrap();
            let expected = like(&values, &Scalar::new(StringArray::from(vec![pattern]))).unwrap();
            let exact = !pattern.contains(['%', '_']);
            for (i, value) in values.iter().enumerate() {
                let kept = regex.is_match(value.unwrap());
                if exact {
                    assert_eq!(kept, expected.value(i), "{pattern:?} on {value:?}");
                } else {
                    assert!(kept || !expected.value(i), "{pattern:?} drops {value:?}");
                }
            }
        }
    }
}
