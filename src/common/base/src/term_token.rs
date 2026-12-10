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

//! Word boundaries shared by `matches_term` and the fulltext bloom index.
//!
//! Bloom pruning is only sound if the index splits text exactly where
//! `matches_term` sees word boundaries, so both use [`classify_char`], and the
//! query side derives its probes with [`extract_term_probes`] and [`extract_like_probes`].

use std::ops::Range;

use icu_properties::props::Script;
use icu_properties::{CodePointMapData, CodePointMapDataBorrowed};
use regex_syntax::hir::{Hir, HirKind, Look, LookSet};

/// Classes of characters that decide where `matches_term` sees a word boundary.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CharClass {
    /// `[0-9A-Za-z]`.
    AsciiWord,
    /// Characters of the Han script, alphanumeric or not.
    Han,
    /// Non-ASCII alphanumerics outside the Han script, such as `é` or `д`.
    UnicodeWord,
    /// Everything else, including `_`.
    Other,
}

/// Returns the [`CharClass`] of `c`. [`tokenize`] splits text wherever the class
/// changes and at every [`CharClass::Other`] character.
pub fn classify_char(c: char) -> CharClass {
    if c.is_ascii_alphanumeric() {
        CharClass::AsciiWord
    } else if is_han(c) {
        CharClass::Han
    } else if c.is_alphanumeric() {
        CharClass::UnicodeWord
    } else {
        CharClass::Other
    }
}

static HAN_SCRIPT_DATA: CodePointMapDataBorrowed<'static, Script> =
    CodePointMapData::<Script>::new();

fn is_han(c: char) -> bool {
    HAN_SCRIPT_DATA.get(c) == Script::Han
}

/// Returns whether lowercasing `text` as a whole can produce tokens that lowercasing
/// each token of `text` doesn't, which `matches_term(lower(col), ..)` and
/// `lower(col) LIKE ..` rely on. Every other character lowercases to one character
/// of the same class, but U+0130 and U+212A change length or class, and `Σ`
/// lowercases depending on the characters after it.
pub fn has_irregular_lowercase(text: &str) -> bool {
    !text.is_ascii() && text.contains(['\u{130}', '\u{212A}', 'Σ'])
}

/// Returns the tokens the fulltext bloom index stores for `text`.
///
/// A token is a maximal run of ASCII alphanumerics or of non-Han alphanumerics;
/// `_` and other symbols only separate tokens. A run of Han characters is
/// emitted as its bigrams, or as itself when it has a single character, since
/// `matches_term` matches Han terms as plain substrings.
pub fn tokenize(text: &str) -> Vec<&str> {
    let mut tokens = Vec::new();
    for_each_word_run(text, |class, range| {
        let run = &text[range];
        if class == CharClass::Han {
            push_han_tokens(run, &mut tokens);
        } else {
            tokens.push(run);
        }
    });
    tokens
}

/// Calls `f` on every maximal run of word characters of the same class.
fn for_each_word_run(text: &str, mut f: impl FnMut(CharClass, Range<usize>)) {
    if text.is_ascii() {
        // ASCII text only has `AsciiWord` and `Other` characters, so scan bytes
        // instead of decoding chars. Most log lines take this path.
        let mut start = None;
        for (i, b) in text.bytes().enumerate() {
            match (b.is_ascii_alphanumeric(), start) {
                (true, None) => start = Some(i),
                (false, Some(s)) => {
                    f(CharClass::AsciiWord, s..i);
                    start = None;
                }
                _ => {}
            }
        }
        if let Some(s) = start {
            f(CharClass::AsciiWord, s..text.len());
        }
        return;
    }

    let mut run: Option<(CharClass, usize)> = None;
    for (i, c) in text.char_indices() {
        let class = classify_char(c);
        if let Some((run_class, start)) = run {
            if run_class == class {
                continue;
            }
            f(run_class, start..i);
            run = None;
        }
        if class != CharClass::Other {
            run = Some((class, i));
        }
    }
    if let Some((run_class, start)) = run {
        f(run_class, start..text.len());
    }
}

fn push_han_tokens<'a>(run: &'a str, tokens: &mut Vec<&'a str>) {
    let mut starts = run.char_indices().map(|(i, _)| i).skip(1);
    let Some(mut second) = starts.next() else {
        tokens.push(run);
        return;
    };
    let mut first = 0;
    for next in starts.chain(std::iter::once(run.len())) {
        tokens.push(&run[first..next]);
        first = second;
        second = next;
    }
}

/// Returns tokens that every text satisfying `matches_term(text, term)` contains,
/// as produced by [`tokenize`].
pub fn extract_term_probes(term: &str) -> Vec<String> {
    // Non-Han terms only match between word boundaries that `tokenize` also
    // splits at, so their edge runs are whole tokens. Han-containing terms match
    // as plain substrings and give no such guarantee at their edges.
    let bounded = !term.chars().any(|c| classify_char(c) == CharClass::Han);
    let mut probes = Vec::new();
    push_literal_probes(term, bounded, bounded, &mut probes);
    probes
}

/// Returns tokens that every text satisfying `text LIKE pattern` contains, as
/// produced by [`tokenize`]. `\` escapes the next character, following
/// arrow's `like` kernel; a trailing `\` is a literal backslash.
pub fn extract_like_probes(pattern: &str) -> Vec<String> {
    let mut probes = Vec::new();
    let mut literal = String::new();
    // The pattern start and end are anchors; a wildcard can stand for word
    // characters, so a run touching it may be part of a longer token.
    let mut anchored_left = true;
    let mut chars = pattern.chars();
    while let Some(c) = chars.next() {
        match c {
            '%' | '_' => {
                push_literal_probes(&literal, anchored_left, false, &mut probes);
                literal.clear();
                anchored_left = false;
            }
            '\\' => literal.push(chars.next().unwrap_or('\\')),
            c => literal.push(c),
        }
    }
    push_literal_probes(&literal, anchored_left, true, &mut probes);
    probes
}

/// Returns a string every text matching `pattern` starts with, if the pattern proves one.
///
/// Only a `^`-anchored pattern whose first element is literal yields a prefix, so `^abc.*` gives
/// `abc` and `^a[0-9]` gives `a`. A pattern without that anchor, or one starting with an
/// alternation, a repetition or a class, gives nothing: the texts it matches need not share a
/// prefix. So does a pattern with a multiline or CRLF `^`, which also matches right after a
/// newline, and a case-insensitive literal, which case folding rewrites as a character class. An
/// unparsable pattern gives nothing.
pub fn extract_anchored_prefix(pattern: &str) -> Option<String> {
    let hir = regex_syntax::Parser::new().parse(pattern).ok()?;
    // `^` translates to `Look::Start` unless `(?m)` or `(?R)` widen it to an anchor that also
    // matches after a newline.
    let looks = hir.properties().look_set();
    if looks.contains(Look::StartLF) || looks.contains(Look::StartCRLF) {
        return None;
    }
    // Every match must pass exactly this one anchor before consuming any text.
    if hir.properties().look_set_prefix() != LookSet::singleton(Look::Start) {
        return None;
    }
    let literal = leading_literal(&hir)?;
    let prefix = std::str::from_utf8(literal).ok()?;
    (!prefix.is_empty()).then(|| prefix.to_owned())
}

/// Returns the bytes of the element `hir` matches first, looking through capture groups, or `None`
/// if that element is not a literal.
fn leading_literal(hir: &Hir) -> Option<&[u8]> {
    match hir.kind() {
        HirKind::Literal(literal) => Some(&literal.0),
        HirKind::Capture(capture) => leading_literal(&capture.sub),
        HirKind::Concat(nodes) => {
            let nodes = match nodes.split_first() {
                // The start-of-text anchor `extract_anchored_prefix` already required.
                Some((first, rest)) if matches!(first.kind(), HirKind::Look(Look::Start)) => rest,
                _ => nodes.as_slice(),
            };
            leading_literal(nodes.first()?)
        }
        _ => None,
    }
}

/// Pushes the tokens of `literal` that stay whole tokens wherever `literal`
/// occurs. A side is bounded when the character beyond it can't extend the
/// adjacent run.
fn push_literal_probes(
    literal: &str,
    left_bounded: bool,
    right_bounded: bool,
    probes: &mut Vec<String>,
) {
    for_each_word_run(literal, |class, range| {
        let whole =
            (range.start > 0 || left_bounded) && (range.end < literal.len() || right_bounded);
        let run = &literal[range];
        if class == CharClass::Han && run.chars().nth(1).is_some() {
            // Bigrams inside the run occur in every text containing it.
            let mut tokens = Vec::new();
            push_han_tokens(run, &mut tokens);
            probes.extend(tokens.into_iter().map(str::to_string));
        } else if whole {
            probes.push(run.to_string());
        }
    });
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn han_detection_uses_script_not_all_cjk() {
        assert!(is_han('汉'));
        assert!(is_han('\u{30000}'));
        assert!(!is_han('あ'));
        assert!(!is_han('한'));
    }

    #[test]
    fn test_script_tokenizer() {
        let cases: [(&str, &[&str]); 7] = [
            ("hello_world __x__", &["hello", "world", "x"]),
            ("trace_id=abc", &["trace", "id", "abc"]),
            ("错误error日志", &["错误", "error", "日志"]),
            ("连接timeout.5次", &["连接", "timeout", "5", "次"]),
            ("用户user-123登录", &["用户", "user", "123", "登录"]),
            ("中国农业银行", &["中国", "国农", "农业", "业银", "银行"]),
            ("Größe日x", &["Gr", "öß", "e", "日", "x"]),
        ];
        for (text, expected) in cases {
            assert_eq!(tokenize(text), expected, "text: {text}");
        }
    }

    #[test]
    fn test_irregular_lowercase_chars() {
        for c in (0..=0x10FFFF).filter_map(char::from_u32) {
            let lower = c.to_lowercase().collect::<Vec<_>>();
            let regular = lower.len() == 1 && classify_char(lower[0]) == classify_char(c);
            let expect_regular = !matches!(c, '\u{130}' | '\u{212A}');
            assert_eq!(regular, expect_regular, "U+{:04X}", c as u32);
        }
    }

    #[test]
    fn test_term_probes() {
        let cases: [(&str, &[&str]); 8] = [
            ("world", &["world"]),
            ("hello world", &["hello", "world"]),
            ("/start", &["start"]),
            ("naïve", &["na", "ï", "ve"]),
            // Han terms match as substrings: only bigrams and runs enclosed by
            // other characters of the term are safe.
            ("农业", &["农业"]),
            ("农", &[]),
            ("机号1888", &["机号"]),
            ("x错误y日z", &["错误", "y", "日"]),
        ];
        for (term, expected) in cases {
            assert_eq!(extract_term_probes(term), expected, "term: {term}");
        }
    }

    #[test]
    fn test_anchored_prefix() {
        let cases: [(&str, Option<&str>); 13] = [
            ("^abc.*", Some("abc")),
            ("^abc$", Some("abc")),
            ("^a[0-9]", Some("a")),
            ("^(abc)x", Some("abc")),
            // A flag after the literal cannot reach it.
            ("^abc(?i)def", Some("abc")),
            // `^` alone requires nothing of the text.
            ("^", None),
            ("", None),
            // Unanchored, or anchored only at the end.
            ("abc", None),
            ("(abc)", None),
            ("abc$", None),
            // A multiline `^` matches after a newline inside the text.
            ("(?m)^abc", None),
            ("^(?m)^abc", None),
            // A case-insensitive literal matches text that does not start with `abc`.
            ("(?i)^abc", None),
        ];
        for (pattern, expected) in cases {
            assert_eq!(
                expected.map(str::to_string),
                extract_anchored_prefix(pattern),
                "pattern: {pattern}"
            );
        }

        // The prefix is returned as is, including a scalar the successor has to carry into.
        assert_eq!(
            Some("ab\u{ff}".to_string()),
            extract_anchored_prefix("^ab\u{ff}")
        );

        for pattern in ["^a|^b", "^(abc)?", "^[abc]", "^\\d+abc", "abc(", "*"] {
            assert_eq!(None, extract_anchored_prefix(pattern), "pattern: {pattern}");
        }
    }

    #[test]
    fn test_like_probes() {
        let cases: [(&str, &[&str]); 11] = [
            ("%timeout%", &[]),
            ("% timeout %", &["timeout"]),
            ("timeout%", &[]),
            ("timeout: %", &["timeout"]),
            ("%: timeout", &["timeout"]),
            ("a_b c", &["c"]),
            (r"trace\_id=%", &["trace", "id"]),
            (r"100\% done", &["100", "done"]),
            (r"x\\y", &["x", "y"]),
            ("%错误error日%", &["错误", "error"]),
            ("%错误 x%", &["错误"]),
        ];
        for (pattern, expected) in cases {
            assert_eq!(extract_like_probes(pattern), expected, "pattern: {pattern}");
        }
    }
}
