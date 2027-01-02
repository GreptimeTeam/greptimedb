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

//! Functions over the tokens of a registered tokenizer.
//!
//! A phrase function `<name>(text, phrase)` is true when the terms of `phrase`
//! occur in `text` as consecutive tokens. `<name>(text, phrase, slop)` also
//! accepts terms that are at most `slop` moves away, as a Lucene sloppy phrase
//! query does (see [`sloppy_phrase_matches`]). A phrase without tokens matches
//! nothing. A prefix function `<name>(text, prefix)` is true when a token of
//! `text` starts with `prefix`, compared as given. The native index of a column
//! with the same tokenizer decides these calls, so this evaluation and the
//! index must agree on every input.

use std::collections::HashMap;
use std::fmt;
use std::sync::Arc;

use common_base::tokenizer::{self, TokenMatch, Tokenizer, TokenizerRef, sloppy_phrase_matches};
use common_query::token_phrase::phrase_slop;
use datafusion::execution::SessionStateBuilder;
use datafusion_common::arrow::array::{Array, AsArray, BooleanArray, BooleanBuilder};
use datafusion_common::arrow::compute;
use datafusion_common::arrow::datatypes::DataType;
use datafusion_common::{ScalarValue, exec_err, types};
use datafusion_expr::{
    Coercion, ColumnarValue, ScalarFunctionArgs, Signature, TypeSignature, TypeSignatureClass,
    Volatility,
};

use crate::function::{Function, FunctionRef};
use crate::function_registry::{
    AGGREGATE_FUNCTION_ALIASES, FUNCTION_REGISTRY, FunctionRegistrationResult,
    SCALAR_FUNCTION_ALIASES,
};

/// Registers `function` as the phrase function of the registered tokenizer
/// `tokenizer`. Returns false, registering nothing, if the tokenizer is not
/// registered or the function name is taken, by a builtin function or alias
/// included.
///
/// Call it at startup, before the query engine is built, on every node.
pub fn register_phrase_function(function: &str, tokenizer: &str) -> bool {
    register_token_function(function, tokenizer, TokenMatch::Phrase)
}

/// Like [`register_phrase_function`], for a prefix function.
pub fn register_prefix_function(function: &str, tokenizer: &str) -> bool {
    register_token_function(function, tokenizer, TokenMatch::Prefix)
}

fn register_token_function(function: &str, tokenizer: &str, kind: TokenMatch) -> bool {
    let Some(tokens_of) = tokenizer::tokenizer(tokenizer) else {
        return false;
    };
    if is_builtin_function(function) {
        return false;
    }
    let udf = Arc::new(TokenFunction {
        name: function.to_string(),
        tokenizer: tokens_of,
        kind,
        signature: match kind {
            TokenMatch::Phrase => Signature::one_of(
                vec![
                    TypeSignature::String(2),
                    TypeSignature::Coercible(vec![
                        Coercion::new_exact(TypeSignatureClass::Native(types::logical_string())),
                        Coercion::new_exact(TypeSignatureClass::Native(types::logical_string())),
                        Coercion::new_exact(TypeSignatureClass::Integer),
                    ]),
                ],
                Volatility::Immutable,
            ),
            TokenMatch::Prefix => Signature::string(2, Volatility::Immutable),
        },
    }) as FunctionRef;
    if FUNCTION_REGISTRY.register_if_absent(udf) == FunctionRegistrationResult::AlreadyExists {
        return false;
    }
    // A token function name is only recorded after its function, so the name
    // is free here.
    tokenizer::register_token_function(function, tokenizer, kind)
}

/// Whether `name` is a function or alias the planner finds outside the
/// Greptime scalar registry. The planner looks that registry up first, so a
/// token function of such a name would change the meaning of existing SQL.
fn is_builtin_function(name: &str) -> bool {
    let state = SessionStateBuilder::new().with_default_features().build();
    state.scalar_functions().contains_key(name)
        || state.aggregate_functions().contains_key(name)
        || state.window_functions().contains_key(name)
        || state.higher_order_functions().contains_key(name)
        || SCALAR_FUNCTION_ALIASES
            .iter()
            .chain(AGGREGATE_FUNCTION_ALIASES)
            .any(|(_, alias)| *alias == name)
        || FUNCTION_REGISTRY.is_aggr_func_exist(name)
        || FUNCTION_REGISTRY
            .window_functions()
            .iter()
            .any(|f| f.name() == name || f.aliases().iter().any(|alias| alias == name))
}

struct TokenFunction {
    name: String,
    tokenizer: TokenizerRef,
    kind: TokenMatch,
    signature: Signature,
}

impl fmt::Display for TokenFunction {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "{}", self.name.to_ascii_uppercase())
    }
}

enum Matcher<'a> {
    Phrase {
        tokenizer: &'a dyn Tokenizer,
        terms: Vec<String>,
        /// With a positive slop, the distinct terms and the index into them
        /// of each term.
        sloppy: Option<(u32, Vec<String>, Vec<usize>)>,
    },
    Prefix {
        tokenizer: &'a dyn Tokenizer,
        prefix: &'a str,
    },
}

impl<'a> Matcher<'a> {
    fn new(tokenizer: &'a dyn Tokenizer, kind: TokenMatch, literal: &'a str, slop: u32) -> Self {
        match kind {
            TokenMatch::Phrase => {
                let terms: Vec<String> = tokenizer
                    .tokens(literal)
                    .into_iter()
                    .map(|term| term.into_owned())
                    .collect();
                let sloppy = (slop > 0 && terms.len() > 1).then(|| {
                    let mut distinct: Vec<String> = Vec::new();
                    let mut slot_of = HashMap::new();
                    let slots = terms
                        .iter()
                        .map(|term| {
                            *slot_of.entry(term.as_str()).or_insert_with(|| {
                                distinct.push(term.clone());
                                distinct.len() - 1
                            })
                        })
                        .collect();
                    (slop, distinct, slots)
                });
                Self::Phrase {
                    tokenizer,
                    terms,
                    sloppy,
                }
            }
            TokenMatch::Prefix => Self::Prefix {
                tokenizer,
                prefix: literal,
            },
        }
    }

    fn matches(&self, text: &str) -> bool {
        match self {
            Self::Phrase {
                tokenizer,
                terms,
                sloppy,
            } => {
                if terms.is_empty() {
                    return false;
                }
                let tokens = tokenizer.tokens(text);
                let Some((slop, distinct, slots)) = sloppy else {
                    return tokens
                        .windows(terms.len())
                        .any(|window| window.iter().zip(terms).all(|(a, b)| a == b));
                };
                let mut occurrences = vec![Vec::new(); distinct.len()];
                for (ordinal, token) in tokens.iter().enumerate() {
                    if let Some(slot) = distinct.iter().position(|d| d == token) {
                        occurrences[slot].push(ordinal as u32);
                    }
                }
                let occurrences: Vec<&[u32]> = occurrences.iter().map(Vec::as_slice).collect();
                let mut work_left = usize::MAX;
                sloppy_phrase_matches(&occurrences, slots, *slop, &mut work_left)
                    .expect("row evaluation has no work limit")
            }
            Self::Prefix { tokenizer, prefix } => tokenizer
                .tokens(text)
                .iter()
                .any(|token| token.starts_with(prefix)),
        }
    }
}

fn slop_arg(name: &str, slop: Option<&ColumnarValue>) -> datafusion_common::Result<Option<u32>> {
    let Some(slop) = slop else {
        return Ok(Some(0));
    };
    let ColumnarValue::Scalar(slop) = slop else {
        return exec_err!("{name}: slop must be a constant");
    };
    phrase_slop(slop).or_else(|reason| exec_err!("{name}: {reason}"))
}

fn as_str(v: &ScalarValue) -> Option<&str> {
    match v {
        ScalarValue::Utf8View(Some(x))
        | ScalarValue::Utf8(Some(x))
        | ScalarValue::LargeUtf8(Some(x)) => Some(x.as_str()),
        _ => None,
    }
}

impl Function for TokenFunction {
    fn name(&self) -> &str {
        &self.name
    }

    fn return_type(&self, _: &[DataType]) -> datafusion_common::Result<DataType> {
        Ok(DataType::Boolean)
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn invoke_with_args(
        &self,
        args: ScalarFunctionArgs,
    ) -> datafusion_common::Result<ColumnarValue> {
        let tokenizer = self.tokenizer.as_ref();
        let kind = self.kind;
        let (text, phrase, slop) = match args.args.as_slice() {
            [text, phrase] => (text, phrase, None),
            [text, phrase, slop] => (text, phrase, Some(slop)),
            _ => return exec_err!("{} expects 2 or 3 arguments", self.name()),
        };
        let Some(slop) = slop_arg(self.name(), slop)? else {
            return Ok(ColumnarValue::Scalar(ScalarValue::Boolean(None)));
        };
        match (text, phrase) {
            (ColumnarValue::Scalar(text), ColumnarValue::Scalar(phrase)) => {
                let result = match (as_str(text), as_str(phrase)) {
                    (Some(text), Some(phrase)) => {
                        Some(Matcher::new(tokenizer, kind, phrase, slop).matches(text))
                    }
                    _ => None,
                };
                Ok(ColumnarValue::Scalar(ScalarValue::Boolean(result)))
            }
            (ColumnarValue::Array(texts), ColumnarValue::Scalar(phrase)) => {
                let Some(phrase) = as_str(phrase) else {
                    return Ok(ColumnarValue::Array(Arc::new(BooleanArray::new_null(
                        texts.len(),
                    ))));
                };
                let matcher = Matcher::new(tokenizer, kind, phrase, slop);
                let texts = compute::cast(texts, &DataType::Utf8View)?;
                let texts = texts.as_string_view();
                let mut builder = BooleanBuilder::with_capacity(texts.len());
                for text in texts.iter() {
                    builder.append_option(text.map(|text| matcher.matches(text)));
                }
                Ok(ColumnarValue::Array(Arc::new(builder.finish())))
            }
            _ => {
                let len = args.number_rows;
                let texts = text.to_array(len)?;
                let phrases = phrase.to_array(len)?;
                let texts = compute::cast(&texts, &DataType::Utf8View)?;
                let phrases = compute::cast(&phrases, &DataType::Utf8View)?;
                let (texts, phrases) = (texts.as_string_view(), phrases.as_string_view());
                let mut builder = BooleanBuilder::with_capacity(len);
                for (text, phrase) in texts.iter().zip(phrases.iter()) {
                    builder.append_option(match (text, phrase) {
                        (Some(text), Some(phrase)) => {
                            Some(Matcher::new(tokenizer, kind, phrase, slop).matches(text))
                        }
                        _ => None,
                    });
                }
                Ok(ColumnarValue::Array(Arc::new(builder.finish())))
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use common_base::tokenizer::testing::LowercaseAlnum;

    use super::*;

    #[test]
    fn test_phrase_function_rejects_builtin_names() {
        tokenizer::register_tokenizer("phrase_test_alnum", Arc::new(LowercaseAlnum));
        // A DataFusion function, its alias, a window function, and a MySQL
        // alias the query engine adds.
        for name in ["contains", "instr", "row_number", "ucase", "std"] {
            assert!(
                !register_phrase_function(name, "phrase_test_alnum"),
                "{name}"
            );
            assert!(tokenizer::token_function(name).is_none());
        }
        assert!(register_phrase_function(
            "phrase_test_match",
            "phrase_test_alnum"
        ));
    }

    #[test]
    fn test_phrase_matches_consecutive_terms() {
        let text = "Connection RESET by peer: 10.0.0.1";
        for (phrase, expected) in [
            ("connection reset", true),
            ("Connection, reset!", true),
            ("reset connection", false),
            ("connection by", false),
            ("0 0 1", true),
            ("", false),
            ("...", false),
        ] {
            assert_eq!(
                Matcher::new(&LowercaseAlnum, TokenMatch::Phrase, phrase, 0).matches(text),
                expected,
                "{phrase}"
            );
        }
    }

    #[test]
    fn test_prefix_matches_a_token_start() {
        let text = "Connection RESET by peer: 10.0.0.1";
        for (prefix, expected) in [
            ("conn", true),
            ("connection", true),
            ("connections", false),
            ("Conn", false),
            ("onn", false),
            ("by p", false),
            ("10", true),
            ("", true),
        ] {
            assert_eq!(
                Matcher::new(&LowercaseAlnum, TokenMatch::Prefix, prefix, 0).matches(text),
                expected,
                "{prefix}"
            );
        }
        // A text without tokens has none that starts with the empty prefix.
        assert!(!Matcher::new(&LowercaseAlnum, TokenMatch::Prefix, "", 0).matches("..."));
    }

    /// Expected results are those of a Lucene sloppy phrase query.
    #[test]
    fn test_sloppy_phrase_matches_like_lucene() {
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
                Matcher::new(&LowercaseAlnum, TokenMatch::Phrase, phrase, slop).matches(text),
                expected,
                "{text:?} {phrase:?} {slop}"
            );
        }
        let run = "a ".repeat(4096);
        assert!(Matcher::new(&LowercaseAlnum, TokenMatch::Phrase, &run, 1).matches(&run));
        assert!(!Matcher::new(&LowercaseAlnum, TokenMatch::Phrase, "a b", 1).matches(&run));
    }
}
