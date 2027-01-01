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

//! Tokenizers that plugins register for the native full-text index.
//!
//! A column with `tokenizer = '<name>'` is indexed with the registered
//! tokenizer, and a phrase function registered for that name is decided from
//! the index. The index, the query-side tokenization of the phrase, and the
//! row-by-row evaluation must all see the same tokens, so a registered name
//! must keep its tokenization forever: a change needs a new name, which also
//! gives the index a new blob key.
//!
//! Tokenizers are registered at startup, before the query engine is built, on
//! every node that plans, indexes, or evaluates queries.

use std::borrow::Cow;
use std::collections::HashMap;
use std::sync::{Arc, LazyLock, RwLock};

pub trait Tokenizer: Send + Sync {
    /// Returns the terms of `text` in text order. Must return none for an
    /// empty `text`: the index stores NULL as an empty string, and NULL
    /// matches no phrase. A term longer than the index's term limit, 1024
    /// bytes, can't be indexed, so a file with one has no index of the column.
    fn tokens<'a>(&self, text: &'a str) -> Vec<Cow<'a, str>>;
}

pub type TokenizerRef = Arc<dyn Tokenizer>;

#[derive(Default)]
struct Registry {
    tokenizers: HashMap<String, TokenizerRef>,
    /// Phrase function name to the name of its tokenizer.
    phrase_functions: HashMap<String, String>,
}

static REGISTRY: LazyLock<RwLock<Registry>> = LazyLock::new(Default::default);

/// Registers `tokenizer` under `name`, which must be non-empty lowercase ASCII
/// letters, digits and `_`, as it is part of index blob keys. Returns false,
/// leaving the registry unchanged, if the name is invalid or taken, or the
/// tokenizer has terms for an empty string.
pub fn register_tokenizer(name: &str, tokenizer: TokenizerRef) -> bool {
    let valid = !name.is_empty()
        && name
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_')
        && tokenizer.tokens("").is_empty();
    let mut registry = REGISTRY.write().unwrap();
    if !valid || registry.tokenizers.contains_key(name) {
        return false;
    }
    registry.tokenizers.insert(name.to_string(), tokenizer);
    true
}

pub fn tokenizer(name: &str) -> Option<TokenizerRef> {
    REGISTRY.read().unwrap().tokenizers.get(name).cloned()
}

/// Records that the function `function` matches phrases with the tokenizer
/// `tokenizer`, so the planner and the index can decide its calls. Returns
/// false, leaving the registry unchanged, if the function is taken or the
/// tokenizer is not registered. Plugins register phrase functions through
/// `common_function::scalars::token_phrase::register_phrase_function`, which
/// also registers the function that evaluates the calls.
pub fn register_phrase_function(function: &str, tokenizer: &str) -> bool {
    let mut registry = REGISTRY.write().unwrap();
    if registry.phrase_functions.contains_key(function)
        || !registry.tokenizers.contains_key(tokenizer)
    {
        return false;
    }
    registry
        .phrase_functions
        .insert(function.to_string(), tokenizer.to_string());
    true
}

/// Returns the tokenizer name of the phrase function `function`.
pub fn phrase_function_tokenizer(function: &str) -> Option<String> {
    REGISTRY
        .read()
        .unwrap()
        .phrase_functions
        .get(function)
        .cloned()
}

/// Whether a phrase matches within `slop`, the way a Lucene sloppy phrase
/// query does: some assignment of the phrase's terms to distinct occurrences
/// puts every term `i` at an ordinal `p_i` with
/// `max(p_i - i) - min(p_i - i) <= slop`. A gap costs its length and
/// swapping two adjacent terms costs 2.
///
/// `occurrences[t]` holds the ordinals of distinct term `t` in ascending
/// order and `slots[i]` the distinct term of the phrase's `i`-th term. Takes
/// time quadratic in the number of occurrences.
pub fn sloppy_phrase_matches(occurrences: &[&[u32]], slots: &[usize], slop: u32) -> bool {
    if slots.is_empty() {
        return false;
    }
    // A match's smallest `p_i - i` is one of these.
    let mut starts: Vec<i64> = slots
        .iter()
        .enumerate()
        .flat_map(|(i, &slot)| occurrences[slot].iter().map(move |&p| p as i64 - i as i64))
        .collect();
    starts.sort_unstable();
    starts.dedup();
    let mut next = vec![0; occurrences.len()];
    for start in starts {
        next.fill(0);
        // The windows of a repeated term shift right with `i`, so taking the
        // first free occurrence in each window is an assignment if one exists.
        let fits = slots.iter().enumerate().all(|(i, &slot)| {
            let lower = start + i as i64;
            let ordinals = occurrences[slot];
            let mut k = next[slot];
            while k < ordinals.len() && (ordinals[k] as i64) < lower {
                k += 1;
            }
            next[slot] = k + 1;
            k < ordinals.len() && ordinals[k] as i64 <= lower + slop as i64
        });
        if fits {
            return true;
        }
    }
    false
}

#[cfg(any(test, feature = "testing"))]
pub mod testing {
    use std::borrow::Cow;

    use super::Tokenizer;

    /// Terms are runs of alphanumeric chars, lowercased.
    pub struct LowercaseAlnum;

    impl Tokenizer for LowercaseAlnum {
        fn tokens<'a>(&self, text: &'a str) -> Vec<Cow<'a, str>> {
            text.split(|c: char| !c.is_alphanumeric())
                .filter(|raw| !raw.is_empty())
                .map(|raw| Cow::Owned(raw.to_lowercase()))
                .collect()
        }
    }
}

#[cfg(test)]
mod tests {
    use super::testing::LowercaseAlnum;
    use super::*;

    /// Maps every text, the empty one included, to one term.
    struct EmptyTerm;

    impl Tokenizer for EmptyTerm {
        fn tokens<'a>(&self, _: &'a str) -> Vec<Cow<'a, str>> {
            vec![Cow::Borrowed("empty")]
        }
    }

    /// Expected results are those of a Lucene sloppy phrase query.
    #[test]
    fn test_sloppy_phrase_matches_like_lucene() {
        let matches = |text: &str, phrase: &str, slop: u32| {
            let tokens = LowercaseAlnum.tokens(text);
            let terms = LowercaseAlnum.tokens(phrase);
            let mut distinct: Vec<&str> = Vec::new();
            let slots: Vec<usize> = terms
                .iter()
                .map(|term| match distinct.iter().position(|d| d == term) {
                    Some(slot) => slot,
                    None => {
                        distinct.push(term);
                        distinct.len() - 1
                    }
                })
                .collect();
            let occurrences: Vec<Vec<u32>> = distinct
                .iter()
                .map(|term| {
                    (0..tokens.len() as u32)
                        .filter(|&i| tokens[i as usize] == *term)
                        .collect()
                })
                .collect();
            let occurrences: Vec<&[u32]> = occurrences.iter().map(Vec::as_slice).collect();
            sloppy_phrase_matches(&occurrences, &slots, slop)
        };
        for (text, phrase, slop, expected) in [
            ("quick brown fox", "quick fox", 0, false),
            ("quick brown fox", "quick fox", 1, true),
            ("a b c d e f g h i j", "a j", 7, false),
            ("a b c d e f g h i j", "a j", 8, true),
            ("fox quick", "quick fox", 1, false),
            ("fox quick", "quick fox", 2, true),
            ("fox brown quick", "quick fox", 2, false),
            ("fox brown quick", "quick fox", 3, true),
            ("c b a", "a b c", 3, false),
            ("c b a", "a b c", 4, true),
            ("b c a", "a b c", 2, false),
            ("b c a", "a b c", 3, true),
            ("quick x x fox quick", "quick fox", 1, false),
            ("a", "a a", 1, false),
            ("a b a", "a a", 0, false),
            ("a b a", "a a", 1, true),
            ("b a a", "a b a", 1, false),
            ("b a a", "a b a", 2, true),
            ("a x a x a", "a a a", 1, false),
            ("a x a x a", "a a a", 2, true),
            ("quick", "quick fox", 5, false),
            ("Quick, BROWN; fox!", "quick fox", 1, true),
        ] {
            assert_eq!(
                matches(text, phrase, slop),
                expected,
                "{text:?} {phrase:?} {slop}"
            );
        }
    }

    #[test]
    fn test_registry_rejects_names_unfit_for_blob_keys() {
        for name in ["", "Std", "std-v1", "std v1", "std.v1"] {
            assert!(
                !register_tokenizer(name, Arc::new(LowercaseAlnum)),
                "{name}"
            );
        }
        assert!(register_tokenizer(
            "registry_test_v1",
            Arc::new(LowercaseAlnum)
        ));
        assert!(!register_tokenizer(
            "registry_test_v1",
            Arc::new(LowercaseAlnum)
        ));
        assert!(!register_tokenizer(
            "registry_test_empty",
            Arc::new(EmptyTerm)
        ));

        assert!(!register_phrase_function(
            "registry_test_phrase",
            "registry_test_missing"
        ));
        assert!(phrase_function_tokenizer("registry_test_phrase").is_none());
        assert!(register_phrase_function(
            "registry_test_phrase",
            "registry_test_v1"
        ));
        assert!(!register_phrase_function(
            "registry_test_phrase",
            "registry_test_v1"
        ));
        assert_eq!(
            phrase_function_tokenizer("registry_test_phrase").as_deref(),
            Some("registry_test_v1")
        );
    }
}
