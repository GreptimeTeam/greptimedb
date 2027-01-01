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
//! tokenizer, and a token function (phrase or prefix) registered for that name
//! is decided from the index. The index, the query-side tokenization of the
//! literal, and the row-by-row evaluation must all see the same tokens, so a
//! registered name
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

/// How a token function matches its literal against the tokens of a text.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum TokenMatch {
    /// The tokens of the literal occur in the text as consecutive tokens.
    Phrase,
    /// A token of the text starts with the literal, compared as given.
    Prefix,
}

/// A function decided from the postings of a registered tokenizer.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct TokenFunction {
    pub tokenizer: String,
    pub kind: TokenMatch,
}

#[derive(Default)]
struct Registry {
    tokenizers: HashMap<String, TokenizerRef>,
    token_functions: HashMap<String, TokenFunction>,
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

/// Records that the function `function` matches the tokens of `tokenizer` as
/// `kind` says, so the planner and the index can decide its calls. Returns
/// false, leaving the registry unchanged, if the function is taken or the
/// tokenizer is not registered. Plugins register token functions through
/// `common_function::scalars::token_phrase`, which also registers the function
/// that evaluates the calls.
pub fn register_token_function(function: &str, tokenizer: &str, kind: TokenMatch) -> bool {
    let mut registry = REGISTRY.write().unwrap();
    if registry.token_functions.contains_key(function)
        || !registry.tokenizers.contains_key(tokenizer)
    {
        return false;
    }
    registry.token_functions.insert(
        function.to_string(),
        TokenFunction {
            tokenizer: tokenizer.to_string(),
            kind,
        },
    );
    true
}

pub fn token_function(function: &str) -> Option<TokenFunction> {
    REGISTRY
        .read()
        .unwrap()
        .token_functions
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

        assert!(!register_token_function(
            "registry_test_phrase",
            "registry_test_missing",
            TokenMatch::Phrase
        ));
        assert!(token_function("registry_test_phrase").is_none());
        assert!(register_token_function(
            "registry_test_phrase",
            "registry_test_v1",
            TokenMatch::Phrase
        ));
        assert!(!register_token_function(
            "registry_test_phrase",
            "registry_test_v1",
            TokenMatch::Prefix
        ));
        assert_eq!(
            token_function("registry_test_phrase"),
            Some(TokenFunction {
                tokenizer: "registry_test_v1".to_string(),
                kind: TokenMatch::Phrase,
            })
        );
    }
}
