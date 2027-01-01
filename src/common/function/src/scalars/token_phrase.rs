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

//! Phrase functions over the tokens of a registered tokenizer.
//!
//! `<name>(text, phrase)` is true when the terms of `phrase` occur in `text` as
//! consecutive tokens. `<name>(text, phrase, slop)` also accepts terms that
//! are at most `slop` moves away, as a Lucene sloppy phrase query does (see
//! [`sloppy_phrase_matches`]). A phrase without tokens matches nothing. The
//! native index of a column with the same tokenizer decides these calls, so
//! this evaluation and the index must agree on every input.

use std::fmt;
use std::sync::Arc;

use common_base::tokenizer::{self, Tokenizer, TokenizerRef, sloppy_phrase_matches};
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
    let Some(tokens_of) = tokenizer::tokenizer(tokenizer) else {
        return false;
    };
    if is_builtin_function(function) {
        return false;
    }
    let udf = Arc::new(TokenPhraseFunction {
        name: function.to_string(),
        tokenizer: tokens_of,
        signature: Signature::one_of(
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
    }) as FunctionRef;
    if FUNCTION_REGISTRY.register_if_absent(udf) == FunctionRegistrationResult::AlreadyExists {
        return false;
    }
    // A phrase function name is only recorded after its function, so the name
    // is free here.
    tokenizer::register_phrase_function(function, tokenizer)
}

/// Whether `name` is a function or alias the planner finds outside the
/// Greptime scalar registry. The planner looks that registry up first, so a
/// phrase function of such a name would change the meaning of existing SQL.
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

struct TokenPhraseFunction {
    name: String,
    tokenizer: TokenizerRef,
    signature: Signature,
}

impl fmt::Display for TokenPhraseFunction {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "{}", self.name.to_ascii_uppercase())
    }
}

struct PhraseMatcher<'a> {
    tokenizer: &'a dyn Tokenizer,
    terms: Vec<String>,
    slop: u32,
    /// The distinct terms, and for each term the index of its distinct term.
    distinct: Vec<String>,
    slots: Vec<usize>,
}

impl<'a> PhraseMatcher<'a> {
    fn new(tokenizer: &'a dyn Tokenizer, phrase: &str, slop: u32) -> Self {
        let terms: Vec<String> = tokenizer
            .tokens(phrase)
            .into_iter()
            .map(|term| term.into_owned())
            .collect();
        let mut distinct: Vec<String> = Vec::new();
        let slots = terms
            .iter()
            .map(|term| match distinct.iter().position(|d| d == term) {
                Some(slot) => slot,
                None => {
                    distinct.push(term.clone());
                    distinct.len() - 1
                }
            })
            .collect();
        Self {
            tokenizer,
            terms,
            slop,
            distinct,
            slots,
        }
    }

    fn matches(&self, text: &str) -> bool {
        if self.terms.is_empty() {
            return false;
        }
        let tokens = self.tokenizer.tokens(text);
        if self.slop == 0 {
            return tokens
                .windows(self.terms.len())
                .any(|window| window.iter().zip(&self.terms).all(|(a, b)| a == b));
        }
        let mut occurrences = vec![Vec::new(); self.distinct.len()];
        for (ordinal, token) in tokens.iter().enumerate() {
            if let Some(slot) = self.distinct.iter().position(|d| d == token) {
                occurrences[slot].push(ordinal as u32);
            }
        }
        let occurrences: Vec<&[u32]> = occurrences.iter().map(Vec::as_slice).collect();
        sloppy_phrase_matches(&occurrences, &self.slots, self.slop)
    }
}

/// Returns the slop of a call, `Some(0)` without one, or `None` for a NULL
/// slop, which matches nothing.
fn slop_arg(name: &str, slop: Option<&ColumnarValue>) -> datafusion_common::Result<Option<u32>> {
    let Some(slop) = slop else {
        return Ok(Some(0));
    };
    let ColumnarValue::Scalar(slop) = slop else {
        return exec_err!("{name}: slop must be a constant");
    };
    if slop.is_null() {
        return Ok(None);
    }
    let ScalarValue::Int64(Some(slop)) = slop.cast_to(&DataType::Int64)? else {
        return exec_err!("{name}: slop must be an integer");
    };
    if slop < 0 {
        return exec_err!("{name}: slop must not be negative, got {slop}");
    }
    Ok(Some(u32::try_from(slop).unwrap_or(u32::MAX)))
}

fn as_str(v: &ScalarValue) -> Option<&str> {
    match v {
        ScalarValue::Utf8View(Some(x))
        | ScalarValue::Utf8(Some(x))
        | ScalarValue::LargeUtf8(Some(x)) => Some(x.as_str()),
        _ => None,
    }
}

impl Function for TokenPhraseFunction {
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
                        Some(PhraseMatcher::new(tokenizer, phrase, slop).matches(text))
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
                let matcher = PhraseMatcher::new(tokenizer, phrase, slop);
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
                            Some(PhraseMatcher::new(tokenizer, phrase, slop).matches(text))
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
            assert!(tokenizer::phrase_function_tokenizer(name).is_none());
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
                PhraseMatcher::new(&LowercaseAlnum, phrase, 0).matches(text),
                expected,
                "{phrase}"
            );
        }
    }

    #[test]
    fn test_sloppy_phrase_counts_moves_over_text_tokens() {
        let text = "Reset: connection by peer, connection lost";
        for (phrase, slop, expected) in [
            ("connection reset", 1, false),
            ("connection reset", 2, true),
            ("reset peer", 1, false),
            ("reset peer", 2, true),
            ("connection connection", 1, false),
            ("connection connection", 2, true),
            ("connection connection connection", 100, false),
        ] {
            assert_eq!(
                PhraseMatcher::new(&LowercaseAlnum, phrase, slop).matches(text),
                expected,
                "{phrase} {slop}"
            );
        }
    }
}
