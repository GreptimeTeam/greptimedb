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
//! occur in `text` as consecutive tokens. A phrase without tokens matches
//! nothing. A prefix function `<name>(text, prefix)` is true when a token of
//! `text` starts with `prefix`, compared as given. The native index of a column
//! with the same tokenizer decides these calls, so this evaluation and the
//! index must agree on every input.

use std::fmt;
use std::sync::Arc;

use common_base::tokenizer::{self, TokenMatch, Tokenizer, TokenizerRef};
use datafusion::execution::SessionStateBuilder;
use datafusion_common::ScalarValue;
use datafusion_common::arrow::array::{Array, AsArray, BooleanArray, BooleanBuilder};
use datafusion_common::arrow::compute;
use datafusion_common::arrow::datatypes::DataType;
use datafusion_expr::{ColumnarValue, ScalarFunctionArgs, Signature, Volatility};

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
        signature: Signature::string(2, Volatility::Immutable),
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
    },
    Prefix {
        tokenizer: &'a dyn Tokenizer,
        prefix: &'a str,
    },
}

impl<'a> Matcher<'a> {
    fn new(tokenizer: &'a dyn Tokenizer, kind: TokenMatch, literal: &'a str) -> Self {
        match kind {
            TokenMatch::Phrase => Self::Phrase {
                tokenizer,
                terms: tokenizer
                    .tokens(literal)
                    .into_iter()
                    .map(|term| term.into_owned())
                    .collect(),
            },
            TokenMatch::Prefix => Self::Prefix {
                tokenizer,
                prefix: literal,
            },
        }
    }

    fn matches(&self, text: &str) -> bool {
        match self {
            Self::Phrase { tokenizer, terms } => {
                !terms.is_empty()
                    && tokenizer
                        .tokens(text)
                        .windows(terms.len())
                        .any(|window| window.iter().zip(terms).all(|(a, b)| a == b))
            }
            Self::Prefix { tokenizer, prefix } => tokenizer
                .tokens(text)
                .iter()
                .any(|token| token.starts_with(prefix)),
        }
    }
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
        let [text, phrase] = datafusion_common::utils::take_function_args(self.name(), &args.args)?;
        match (text, phrase) {
            (ColumnarValue::Scalar(text), ColumnarValue::Scalar(phrase)) => {
                let result = match (as_str(text), as_str(phrase)) {
                    (Some(text), Some(phrase)) => {
                        Some(Matcher::new(tokenizer, kind, phrase).matches(text))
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
                let matcher = Matcher::new(tokenizer, kind, phrase);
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
                            Some(Matcher::new(tokenizer, kind, phrase).matches(text))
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
                Matcher::new(&LowercaseAlnum, TokenMatch::Phrase, phrase).matches(text),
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
                Matcher::new(&LowercaseAlnum, TokenMatch::Prefix, prefix).matches(text),
                expected,
                "{prefix}"
            );
        }
        // A text without tokens has none that starts with the empty prefix.
        assert!(!Matcher::new(&LowercaseAlnum, TokenMatch::Prefix, "").matches("..."));
    }
}
