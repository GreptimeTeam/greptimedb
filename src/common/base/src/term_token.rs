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
//! query side derives its probes with [`extract_term_probes`],
//! [`extract_like_probes`] and [`extract_regex_probes`].

use std::ops::Range;

use icu_properties::props::Script;
use icu_properties::{CodePointMapData, CodePointMapDataBorrowed};
use regex_syntax::ParserBuilder;
use regex_syntax::ast::{self, Flag, FlagsItemKind};
use regex_syntax::hir::{Hir, HirKind, Look, LookSet};

/// Classes of characters that decide where `matches_term` sees a word boundary.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CharClass {
    /// `[0-9A-Za-z]`.
    AsciiWord,
    /// Characters of the Han, Hiragana, Katakana, Hangul and Bopomofo scripts,
    /// alphanumeric or not, and the marks that belong to their words (see
    /// [`is_cjk`]).
    Cjk,
    /// Non-ASCII alphanumerics outside [`CharClass::Cjk`], such as `é` or `д`.
    UnicodeWord,
    /// Everything else, including `_`.
    Other,
}

/// Returns the [`CharClass`] of `c`. [`tokenize`] splits text wherever the class
/// changes and at every [`CharClass::Other`] character.
pub fn classify_char(c: char) -> CharClass {
    if c.is_ascii_alphanumeric() {
        CharClass::AsciiWord
    } else if is_cjk(c) {
        CharClass::Cjk
    } else if c.is_alphanumeric() {
        CharClass::UnicodeWord
    } else {
        CharClass::Other
    }
}

static SCRIPT_DATA: CodePointMapDataBorrowed<'static, Script> = CodePointMapData::<Script>::new();

/// Whether `c` belongs to a CJK script. The prolonged sound marks, voiced sound
/// marks, kana repeat marks, `〆` and `〼` have the Common or Inherited script
/// but are part of CJK words, as in `サーバー`, so they don't split them.
fn is_cjk(c: char) -> bool {
    matches!(
        SCRIPT_DATA.get(c),
        Script::Han | Script::Hiragana | Script::Katakana | Script::Hangul | Script::Bopomofo
    ) || matches!(
        c,
        '\u{3006}' | '\u{3031}'..='\u{3035}' | '\u{303C}' | '\u{3099}'..='\u{309C}' | '\u{30FC}' | '\u{FF70}' | '\u{FF9E}' | '\u{FF9F}'
    )
}

/// Whether a bloom blob written before kana and Hangul were [`CharClass::Cjk`]
/// stores `probe` as a token wherever the current [`tokenize`] does. Those blobs
/// put kana and Hangul in [`CharClass::UnicodeWord`], so a run of them merged
/// with the non-ASCII letters next to it; ASCII and Han runs split the same way.
pub fn is_token_before_cjk_bigrams(probe: &str) -> bool {
    probe
        .chars()
        .all(|c| c.is_ascii() || SCRIPT_DATA.get(c) == Script::Han)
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
/// A token is a maximal run of ASCII alphanumerics or of other non-CJK
/// alphanumerics; `_` and other symbols only separate tokens. A run of CJK
/// characters is emitted as its bigrams, or as itself when it has a single
/// character, since `matches_term` matches CJK terms as plain substrings.
pub fn tokenize(text: &str) -> Vec<&str> {
    let mut tokens = Vec::new();
    for_each_word_run(text, |class, range| {
        let run = &text[range];
        if class == CharClass::Cjk {
            push_cjk_tokens(run, &mut tokens);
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

fn push_cjk_tokens<'a>(run: &'a str, tokens: &mut Vec<&'a str>) {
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

/// Whether the edges of `phrase` are whole tokens of every text `matches_term`
/// finds it in. An ASCII phrase matches between word boundaries, so its edges
/// must be alphanumeric. A phrase with CJK characters matches as a substring,
/// so it must start and end with two CJK characters, whose bigrams are tokens.
pub fn has_whole_edge_tokens(phrase: &str) -> bool {
    if phrase.is_ascii() {
        let alphanumeric = |c: Option<u8>| c.is_some_and(|c| c.is_ascii_alphanumeric());
        return alphanumeric(phrase.bytes().next()) && alphanumeric(phrase.bytes().last());
    }
    let cjk = |c: Option<char>| c.is_some_and(|c| classify_char(c) == CharClass::Cjk);
    let (mut head, mut tail) = (phrase.chars(), phrase.chars().rev());
    cjk(head.next()) && cjk(head.next()) && cjk(tail.next()) && cjk(tail.next())
}

/// Returns tokens that every text satisfying `matches_term(text, term)` contains,
/// as produced by [`tokenize`].
pub fn extract_term_probes(term: &str) -> Vec<String> {
    // Non-CJK terms only match between word boundaries that `tokenize` also
    // splits at, so their edge runs are whole tokens. CJK-containing terms match
    // as plain substrings and give no such guarantee at their edges.
    let bounded = !term.chars().any(|c| classify_char(c) == CharClass::Cjk);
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
/// prefix. A case-insensitive literal gives nothing either, because case folding rewrites it as a
/// character class. An unparsable pattern gives nothing.
pub fn extract_anchored_prefix(pattern: &str) -> Option<String> {
    let hir = regex_syntax::Parser::new().parse(pattern).ok()?;
    // Every match must pass exactly this one anchor before consuming any text. A `(?m)` or `(?R)`
    // anchor is `Look::StartLF` / `Look::StartCRLF`, so a multiline pattern fails this test on its
    // own; no separate flag check is needed.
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

/// Returns tokens that every text satisfying `text ~ pattern` contains, as
/// produced by [`tokenize`].
///
/// A `~` match may begin and end anywhere in the text, so a literal's edge is a
/// token boundary only where the pattern proves it: a run bracketed by the
/// literal's own separators, or one next to `^`/`$`, which only hold at a text
/// edge or beside a line break. Classes, `.`, `\b`, repetitions that can match
/// nothing and every other node contribute no literals of their own.
///
/// Returns no probes when the pattern does not parse or sets the case-insensitive
/// flag: `(?i)abc` matches `ABC`, whose only token is not `abc`, and `(?i)k`
/// matches U+212A KELVIN SIGN. A probe taken from the pattern text would prune
/// row groups that match.
pub fn extract_regex_probes(pattern: &str) -> Vec<String> {
    if sets_case_insensitive_flag(pattern) {
        return Vec::new();
    }
    let Ok(hir) = ParserBuilder::new().utf8(true).build().parse(pattern) else {
        return Vec::new();
    };
    let mut probes = Vec::new();
    collect_regex_probes(&hir, false, false, &mut probes);
    probes.sort_unstable();
    probes.dedup();
    probes
}

/// Returns whether `pattern` sets the case-insensitive flag anywhere, textually or
/// in a group. A pattern that does not parse also returns `true`; it has no probes.
fn sets_case_insensitive_flag(pattern: &str) -> bool {
    struct FlagsFinder {
        found: bool,
    }

    impl ast::Visitor for FlagsFinder {
        type Output = bool;
        type Err = std::convert::Infallible;

        fn finish(self) -> Result<bool, Self::Err> {
            Ok(self.found)
        }

        fn visit_pre(&mut self, ast: &ast::Ast) -> Result<(), Self::Err> {
            let flags = match ast {
                ast::Ast::Flags(set) => Some(&set.flags),
                ast::Ast::Group(group) => group.flags(),
                _ => None,
            };
            if let Some(flags) = flags {
                self.found |= flags
                    .items
                    .iter()
                    .any(|item| matches!(item.kind, FlagsItemKind::Flag(Flag::CaseInsensitive)));
            }
            Ok(())
        }
    }

    let Ok(ast) = ast::parse::Parser::new().parse(pattern) else {
        return true;
    };
    ast::visit(&ast, FlagsFinder { found: false }).unwrap_or(true)
}

/// A side of a position in the text: the character after it starts a token when it
/// is a separator, and the character before it ends a token when it is one.
#[derive(Clone, Copy)]
enum Side {
    Start,
    End,
}

/// Pushes the tokens of every match of `hir` that are whole tokens in the text.
///
/// `left_bounded` and `right_bounded` say that the position at the start and the
/// end of `hir` provably touches a token separator, so a run reaching that side is
/// a token of the text and not only of the match.
fn collect_regex_probes(
    hir: &Hir,
    left_bounded: bool,
    right_bounded: bool,
    probes: &mut Vec<String>,
) {
    match hir.kind() {
        HirKind::Literal(literal) => {
            // Byte-mode patterns can spell a literal that is not UTF-8, which no
            // token of the text can equal.
            if let Ok(text) = std::str::from_utf8(&literal.0) {
                push_literal_probes(text, left_bounded, right_bounded, probes);
            }
        }
        HirKind::Concat(subs) => {
            for (i, sub) in subs.iter().enumerate() {
                let left = match i.checked_sub(1) {
                    Some(prev) => touches_separator(&subs[prev], Side::End),
                    None => left_bounded,
                };
                let right = match subs.get(i + 1) {
                    Some(next) => touches_separator(next, Side::Start),
                    None => right_bounded,
                };
                collect_regex_probes(sub, left, right, probes);
            }
        }
        HirKind::Alternation(subs) => {
            // A match satisfies one branch, so only what all branches require is
            // guaranteed to be in it.
            let mut common = Vec::new();
            for (i, sub) in subs.iter().enumerate() {
                let mut branch = Vec::new();
                collect_regex_probes(sub, left_bounded, right_bounded, &mut branch);
                branch.sort_unstable();
                branch.dedup();
                if i == 0 {
                    common = branch;
                } else {
                    common.retain(|probe| branch.binary_search(probe).is_ok());
                }
                if common.is_empty() {
                    return;
                }
            }
            probes.append(&mut common);
        }
        HirKind::Repetition(rep) => {
            // A match of a repetition with a minimum of zero may skip the body. A
            // repetition also merges its body's edge run with the next copy, so the body
            // has no bound of its own even next to separators: `x (?:alpha)+ y` matches
            // `x alphaalpha y`, whose only token is not `alpha`.
            if rep.min >= 1 {
                collect_regex_probes(&rep.sub, false, false, probes);
            }
        }
        HirKind::Capture(capture) => {
            collect_regex_probes(&capture.sub, left_bounded, right_bounded, probes);
        }
        _ => {}
    }
}

/// Returns whether the position at `side` of `hir` provably touches a token
/// separator in every text it matches: for [`Side::Start`] the character after the
/// position, for [`Side::End`] the character before it.
fn touches_separator(hir: &Hir, side: Side) -> bool {
    match hir.kind() {
        HirKind::Literal(literal) => match std::str::from_utf8(&literal.0) {
            Ok(text) => match side {
                Side::Start => text.chars().next().is_some_and(is_separator),
                Side::End => text.chars().next_back().is_some_and(is_separator),
            },
            Err(_) => false,
        },
        // `^` and `$` hold at a text edge or beside a line break, which are
        // separators of the class the index splits at.
        HirKind::Look(look) => match side {
            Side::Start => matches!(look, Look::End | Look::EndLF | Look::EndCRLF),
            Side::End => matches!(look, Look::Start | Look::StartLF | Look::StartCRLF),
        },
        HirKind::Capture(capture) => touches_separator(&capture.sub, side),
        HirKind::Repetition(rep) => rep.min >= 1 && touches_separator(&rep.sub, side),
        HirKind::Concat(subs) => match side {
            Side::Start => subs.first().is_some_and(|sub| touches_separator(sub, side)),
            Side::End => subs.last().is_some_and(|sub| touches_separator(sub, side)),
        },
        HirKind::Alternation(subs) => {
            !subs.is_empty() && subs.iter().all(|sub| touches_separator(sub, side))
        }
        _ => false,
    }
}

fn is_separator(c: char) -> bool {
    classify_char(c) == CharClass::Other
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
        if class == CharClass::Cjk && run.chars().nth(1).is_some() {
            // Bigrams inside the run occur in every text containing it.
            let mut tokens = Vec::new();
            push_cjk_tokens(run, &mut tokens);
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
    fn cjk_detection_covers_kana_words_but_not_punctuation() {
        for c in [
            '汉',
            '\u{30000}',
            'あ',
            'ア',
            'ｱ',
            'ー',
            'ｰ',
            'ﾞ',
            '\u{3099}',
            '〆',
            '한',
            'ㄱ',
            'ㄅ',
        ] {
            assert!(is_cjk(c), "U+{:04X}", c as u32);
        }
        for c in ['、', '。', '・', '「', '　', 'é', 'д', 'a'] {
            assert!(!is_cjk(c), "U+{:04X}", c as u32);
        }
    }

    #[test]
    fn test_script_tokenizer() {
        let cases: [(&str, &[&str]); 10] = [
            ("hello_world __x__", &["hello", "world", "x"]),
            ("trace_id=abc", &["trace", "id", "abc"]),
            ("错误error日志", &["错误", "error", "日志"]),
            ("连接timeout.5次", &["连接", "timeout", "5", "次"]),
            ("用户user-123登录", &["用户", "user", "123", "登录"]),
            ("中国农业银行", &["中国", "国农", "农业", "业银", "银行"]),
            ("Größe日x", &["Gr", "öß", "e", "日", "x"]),
            (
                "サーバーエラー発生",
                &[
                    "サー", "ーバ", "バー", "ーエ", "エラ", "ラー", "ー発", "発生",
                ],
            ),
            ("오류가 발생", &["오류", "류가", "발생"]),
            ("José・テスト。", &["Jos", "é", "テス", "スト"]),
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
        let cases: [(&str, &[&str]); 9] = [
            ("world", &["world"]),
            ("hello world", &["hello", "world"]),
            ("/start", &["start"]),
            ("naïve", &["na", "ï", "ve"]),
            // CJK terms match as substrings: only bigrams and runs enclosed by
            // other characters of the term are safe.
            ("农业", &["农业"]),
            ("农", &[]),
            ("机号1888", &["机号"]),
            ("x错误y日z", &["错误", "y", "日"]),
            // Kana runs are split like Han runs, across scripts.
            ("発生した", &["発生", "生し", "した"]),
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

    #[test]
    fn test_regex_probes() {
        let cases: [(&str, &[&str]); 23] = [
            // `~` matches anywhere in the text, so only the literal's own separators
            // prove that a run is a whole token.
            ("alpha", &[]),
            ("refuse", &[]),
            ("code=alpha status", &["alpha"]),
            ("timeout while connecting", &["while"]),
            // `^` and `$` hold at a text edge or beside a line break.
            ("^error: disk", &["error"]),
            ("error: disk$", &["disk"]),
            ("(?m)^error: disk", &["error"]),
            ("^error: disk$", &["disk", "error"]),
            // An alternation requires only what every branch requires.
            ("alpha|beta", &[]),
            ("x alpha y|z alpha w", &["alpha"]),
            // A repetition merges the body's edge run with the next copy, so the body
            // is not a token even when its neighbours in the pattern are separators:
            // `x (?:alpha)+ y` matches `x alphaalpha y`, which has no `alpha` token.
            ("x (?:alpha)+ y", &[]),
            ("x (?:alpha){2} y", &[]),
            ("x (?:alpha){2,} y", &[]),
            ("x (?:alpha){1,3} y", &[]),
            // A separator inside the body still brackets the run it repeats.
            ("x (?:=alpha=)+ y", &["alpha"]),
            // A repetition that can match nothing may skip its body.
            ("x (?:alpha)? y", &[]),
            ("a*b", &[]),
            // Classes, `.` and `\b` contribute nothing.
            ("x [0-9]alpha y", &[]),
            ("x .alpha y", &[]),
            (r"\berror\b", &[]),
            // Escapes and the Unicode classes the term and `LIKE` probes cover.
            (r"x \(alpha\) y", &["alpha"]),
            ("错误error日志", &["error", "日志", "错误"]),
            // A case-insensitive flag matches text without the pattern's characters.
            ("(?i)abc", &[]),
        ];
        for (pattern, expected) in cases {
            assert_eq!(
                extract_regex_probes(pattern),
                expected,
                "pattern: {pattern}"
            );
        }
    }

    #[test]
    fn test_regex_probes_reject_case_insensitive_flags() {
        for pattern in [
            "(?i)abc",
            "x (?i)alpha y",
            "(?i:alpha)",
            "x (?i:alpha) y",
            "a(?i)b",
            "(?i)1alpha2",
        ] {
            assert!(
                extract_regex_probes(pattern).is_empty(),
                "pattern: {pattern}"
            );
        }
        // A pattern that does not parse has no probes either.
        assert!(extract_regex_probes("(").is_empty());
        assert!(extract_regex_probes(r"\p{NoSuchProperty}").is_empty());
    }

    /// Pins the one HIR shape the extractor reads: adjacent literal characters merge
    /// into a single `Literal`, so a plain pattern reaches `push_literal_probes` as a
    /// whole and its runs are computed on the full string. How `(?i)` lowers is not
    /// pinned: `extract_regex_probes` rejects those patterns from the AST before it
    /// parses the HIR, so a crate upgrade that changes their shape changes no probe.
    #[test]
    fn test_regex_probes_pin_hir_shape() {
        let hir = ParserBuilder::new()
            .utf8(true)
            .build()
            .parse("abc")
            .unwrap();
        let HirKind::Literal(literal) = hir.kind() else {
            panic!("a plain pattern is a single Literal node");
        };
        assert_eq!(&literal.0[..], b"abc");
    }
}
