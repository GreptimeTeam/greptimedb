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
