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

use std::borrow::Cow;
use std::collections::BTreeMap;
use std::sync::Arc;

use common_base::range_read::RangeReader;
use common_base::term_token::tokenize;
use common_base::tokenizer::Tokenizer;
use roaring::RoaringBitmap;

use super::*;
use crate::fulltext_index::error::Error;

fn assert_invalid<T>(result: Result<T>) {
    assert!(
        matches!(result, Err(Error::InvalidNativeIndex { .. })),
        "expected an invalid index error"
    );
}

#[tokio::test]
async fn roundtrip_across_segments_and_direct_terms() {
    for case_sensitive in [false, true] {
        let mut writer = NativeIndexWriter::new(case_sensitive, MAX_TERM_BUDGET);
        let mut truth = BTreeMap::<String, RoaringBitmap>::new();
        for row in 0..3100u32 {
            let text = match row {
                0 => String::new(),
                1 => "\u{212A}error 中文测试 x.y 東京".to_string(),
                _ => format!("INFO INFO user{row} a{}", row % 7),
            };
            writer.push(&text).unwrap();
            let text = if case_sensitive {
                text
            } else {
                text.to_lowercase()
            };
            for token in tokenize(&text) {
                truth.entry(token.into()).or_default().insert(row);
            }
            // Later segments repeat terms of earlier ones.
            if row == 1025 || row == 1850 {
                writer.encode_segment().unwrap();
            }
        }
        let blob = writer.finish().unwrap();
        assert_invalid(NativeIndexReader::open(&blob, 3099).await);
        let reader = NativeIndexReader::open(&blob, 3100).await.unwrap();
        assert_eq!(reader.directories.len(), 3);
        assert_eq!(reader.case_sensitive(), case_sensitive);
        assert!(!reader.lowercase_keeps_tokens());
        for (term, rows) in truth {
            assert_eq!(reader.find(&term).await.unwrap(), rows, "{term}");
        }
        // U+212A lowercases to an ASCII `k`, joining it to the next word.
        assert_eq!(
            reader.find("error").await.unwrap().contains(1),
            case_sensitive
        );
        assert_eq!(
            reader.find("kerror").await.unwrap().contains(1),
            !case_sensitive
        );
        for missing in ["", "a11", "zzzz", "user3100"] {
            assert!(reader.find(missing).await.unwrap().is_empty(), "{missing}");
        }

        // Corrupt the last segment's frame, so the earlier segments find rows first.
        let frequent = if case_sensitive { "INFO" } else { "info" };
        assert!(reader.directories[0].get(frequent).is_some());
        let address = reader.directories[2].get(frequent).unwrap();
        assert_ne!(address & DIRECT, 0);
        let mut corrupted = blob.clone();
        corrupted[address as u32 as usize] ^= 1;
        let reader = NativeIndexReader::open(&corrupted, 3100).await.unwrap();
        assert_invalid(reader.find(frequent).await);

        let mut corrupted = blob;
        let footer_last_byte = corrupted.len() - FOOTER_ADDRESS_BYTES as usize - 1;
        corrupted[footer_last_byte] ^= 1;
        assert_invalid(NativeIndexReader::open(&corrupted, 3100).await);
    }
}

#[tokio::test]
async fn rejects_postings_past_the_row_count() {
    let mut writer = NativeIndexWriter::new(false, MAX_TERM_BUDGET);
    for _ in 1..DIRECT_MIN_ROWS {
        writer.push("alpha").unwrap();
    }
    writer.push("alpha gamma").unwrap();
    writer.push("alpha beta").unwrap();
    // Valid checksums, but a DIRECT and a packed posting both name the last row,
    // which the footer no longer counts.
    writer.rows -= 1;
    let rows = DIRECT_MIN_ROWS as usize;
    let blob = writer.finish().unwrap();
    let reader = NativeIndexReader::open(&blob, rows).await.unwrap();
    assert_eq!(
        reader.find("gamma").await.unwrap().max(),
        Some(rows as u32 - 1)
    );
    assert!(reader.find("absent").await.unwrap().is_empty());
    for term in ["alpha", "beta"] {
        assert_invalid(reader.find(term).await);
    }
}

#[tokio::test]
async fn rejects_unknown_version() {
    let mut writer = NativeIndexWriter::new(false, MAX_TERM_BUDGET);
    writer.push("alpha").unwrap();
    let mut blob = writer.finish().unwrap();
    let address = u64::from_le_bytes(blob[blob.len() - 8..].try_into().unwrap());
    let footer = frame_range(address, blob.len() as u64 - 8).unwrap();
    let footer = footer.start as usize..footer.end as usize;
    blob[footer.start] = FORMAT_VERSION + 1;
    let crc = crc32fast::hash(&blob[footer.start..footer.end - CRC_BYTES]);
    blob[footer.end - CRC_BYTES..footer.end].copy_from_slice(&crc.to_le_bytes());
    assert_invalid(NativeIndexReader::open(&blob, 1).await);
}

#[tokio::test]
async fn row_budget_counts_distinct_terms() {
    let mut writer = NativeIndexWriter::new(false, MIN_TERM_BUDGET);
    writer.push("x").unwrap();
    // 11,000 copies of one word fit after dedup.
    writer.push(&"a ".repeat(11_000)).unwrap();
    writer.push("x a").unwrap();
    let distinct: String = (0..11_000).map(|i| format!("w{i} ")).collect();
    assert!(matches!(
        writer.push(&distinct),
        Err(Error::RowOverBudget { .. })
    ));
}

#[tokio::test]
async fn row_budget_counts_positions() {
    // Distinct terms that fit the budget alone, but not with their positions.
    let distinct: String = (0..8000).map(|i| format!("w{i:05} ")).collect();
    let mut writer = NativeIndexWriter::new(false, MIN_TERM_BUDGET);
    writer.push(&distinct).unwrap();
    let mut writer = NativeIndexWriter::with_positions(false, MIN_TERM_BUDGET);
    assert!(matches!(
        writer.push(&distinct),
        Err(Error::RowOverBudget { .. })
    ));
    // Repeats of one word fit after dedup and keep their order.
    let mut writer = NativeIndexWriter::with_positions(false, MIN_TERM_BUDGET);
    writer.push(&"b c ".repeat(30_000)).unwrap();
    let blob = writer.finish().unwrap();
    let mut reader = NativeIndexReader::open(&blob, 1).await.unwrap();
    reader.max_walk_per_candidate = u64::MAX;
    assert_eq!(reader.phrase("c b").await.unwrap().unwrap().len(), 1);
    assert!(reader.phrase("b b").await.unwrap().unwrap().is_empty());
    // Repeats of an unindexed token add no positions.
    let mut writer = NativeIndexWriter::with_positions(false, 8192);
    let long = "x".repeat(MAX_TERM_BYTES + 1);
    writer
        .push(&format!(
            "{}{}",
            "a ".repeat(27),
            format!("{long} ").repeat(500)
        ))
        .unwrap();
    let blob = writer.finish().unwrap();
    let reader = NativeIndexReader::open(&blob, 1).await.unwrap();
    assert_eq!(reader.find("a").await.unwrap().len(), 1);
}

#[tokio::test]
async fn mode_records_case_and_irregular_lowercase() {
    for (texts, case_sensitive, regular) in [
        (&["Timeout µs", ""][..], false, true),
        (&["Timeout", "\u{212A}error"][..], false, false),
        (&["Timeout", "İstanbul"][..], false, false),
        (&["Timeout"][..], true, false),
    ] {
        let mut writer = NativeIndexWriter::new(case_sensitive, MAX_TERM_BUDGET);
        for text in texts {
            writer.push(text).unwrap();
        }
        let blob = writer.finish().unwrap();
        let reader = NativeIndexReader::open(&blob, texts.len()).await.unwrap();
        assert_eq!(
            (reader.case_sensitive(), reader.lowercase_keeps_tokens()),
            (case_sensitive, regular),
            "{texts:?}"
        );
    }
}

/// Frames taken between rows, concatenated with the finished tail, form the
/// same blob as a writer that kept everything in memory.
#[tokio::test]
async fn taken_frames_keep_addresses() {
    for positions in [false, true] {
        let new = || {
            if positions {
                NativeIndexWriter::with_positions(false, MIN_TERM_BUDGET)
            } else {
                NativeIndexWriter::new(false, MIN_TERM_BUDGET)
            }
        };
        taken_frames_keep_addresses_with(new(), new()).await;
    }
}

async fn taken_frames_keep_addresses_with(
    mut streaming: NativeIndexWriter,
    mut buffered: NativeIndexWriter,
) {
    let mut streamed = Vec::new();
    for row in 0..60_000 {
        let text = format!("info user{row} k{}", row % 97);
        streaming.push(&text).unwrap();
        buffered.push(&text).unwrap();
        if row % 5000 == 0 {
            streamed.extend(streaming.take_encoded());
        }
    }
    streamed.extend(streaming.finish().unwrap());
    let blob = buffered.finish().unwrap();
    assert_eq!(streamed, blob);
    let reader = NativeIndexReader::open(&blob, 60_000).await.unwrap();
    assert!(reader.directories.len() > 1);
    assert_eq!(
        reader.find("user59999").await.unwrap(),
        RoaringBitmap::from_iter([59_999])
    );
}

#[test]
fn frames_end_within_u32() {
    let max = u64::from(u32::MAX);
    let mut out = vec![0u8; 10];
    // Content plus checksum ends exactly at u32::MAX.
    let address = seal_frame(&mut out, 0, max - 14).unwrap();
    assert_eq!(frame_range(address, max).unwrap(), max - 14..max);
    let mut out = vec![0u8; 10];
    assert!(matches!(
        seal_frame(&mut out, 0, max - 13),
        Err(Error::NativeIndexTooLarge { .. })
    ));
}

/// Bytes written by the v1 writer for `["Error: disk full", "", "disk ok"]`.
/// Compressed frames may differ across zstd versions, so this pins reading,
/// not writing.
const V1_BLOB: &str = "0500000028b52ffd20052900000002000002c84be64800000000160000001b00000028b52ffd201bd9000000046469736b0200056572726f7201000466756c6c0100026f6b019fe6b56a0103000000022f000000030000000000000000000000000000000010a7160000003401158401000000000000001a000000000000006c46979b370632954a0000003d000000";

#[tokio::test]
async fn reads_v1_bytes() {
    let blob: Vec<u8> = (0..V1_BLOB.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&V1_BLOB[i..i + 2], 16).unwrap())
        .collect();
    let reader = NativeIndexReader::open(&blob, 3).await.unwrap();
    assert!(!reader.case_sensitive());
    assert!(reader.lowercase_keeps_tokens());
    for (term, rows) in [
        ("disk", &[0, 2][..]),
        ("error", &[0]),
        ("full", &[0]),
        ("ok", &[2]),
        ("Error", &[]),
    ] {
        assert_eq!(
            reader.find(term).await.unwrap(),
            RoaringBitmap::from_iter(rows.iter().copied()),
            "{term}"
        );
    }
}

/// Rows of `text` where `phrase` occurs with no ASCII alphanumeric right before
/// or after it, which is how `matches_term` matches an ASCII phrase.
fn contains_phrase(text: &str, phrase: &str) -> bool {
    let bytes = text.as_bytes();
    (0..=text.len().saturating_sub(phrase.len())).any(|i| {
        bytes[i..].starts_with(phrase.as_bytes())
            && (i == 0 || !bytes[i - 1].is_ascii_alphanumeric())
            && bytes
                .get(i + phrase.len())
                .is_none_or(|b| !b.is_ascii_alphanumeric())
    })
}

#[tokio::test]
async fn phrase_matches_like_matches_term() {
    let long = "-".repeat(MAX_SEPARATOR_BYTES + 1);
    let separators = [
        " ",
        "  ",
        "-",
        ". ",
        "_",
        "\t",
        "",
        "é",
        "中",
        long.as_str(),
    ];
    let words = ["could", "not", "error", "a", "x9", "中华"];
    // Rows written by hand cover the edge cases; the rest are random.
    let mut texts: Vec<String> = [
        "could not",
        // Split so the typos check accepts it.
        concat!("could", "not"),
        "not could",
        "xcould not",
        "could notx",
        "could  not",
        "could-not",
        "could_not",
        "écould notá",
        "could\u{212A} not",
        "error error error",
        "xerror error",
        "could",
        "not could not",
        "",
    ]
    .iter()
    .map(|s| s.to_string())
    .collect();
    let mut state = 0x9e3779b97f4a7c15u64;
    let mut next = |n: usize| {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        (state % n as u64) as usize
    };
    while texts.len() < 3000 {
        let mut text = String::new();
        for i in 0..1 + next(8) {
            if i > 0 {
                text.push_str(separators[next(separators.len())]);
            }
            text.push_str(words[next(words.len())]);
        }
        texts.push(text);
    }
    for pairs in [false, true] {
        phrase_matches_like_matches_term_with(&texts, &mut next, &long, pairs).await;
    }
}

async fn phrase_matches_like_matches_term_with(
    texts: &[String],
    next: &mut impl FnMut(usize) -> usize,
    long: &str,
    pairs: bool,
) {
    let words = ["could", "not", "error", "a", "x9", "中华"];
    let mut writer = NativeIndexWriter::with_positions(false, MAX_TERM_BUDGET);
    if pairs {
        // Phrases of two words that are not common are checked by positions.
        writer.common_terms = 3;
        writer.pair_min_rows = 2;
        // Rows are rebuilt a few at a time.
        writer.rebuild_tokens = 7;
    } else {
        writer.pair_min_rows = u32::MAX;
    }
    for (row, text) in texts.iter().enumerate() {
        writer.push(text).unwrap();
        // Frequent words become DIRECT in some segments and packed in others.
        if row == 1500 || row == 2900 {
            writer.encode_segment().unwrap();
        }
    }
    let blob = writer.finish().unwrap();
    let mut reader = NativeIndexReader::open(&blob, texts.len()).await.unwrap();
    reader.max_walk_per_candidate = u64::MAX;
    assert!(reader.positions.is_some());
    assert_eq!(reader.directories.len(), 3);
    let mut pair_terms = 0;
    for first in words {
        for second in words {
            if !pair_rows(&reader, pair_key(first, " ", second, false))
                .await
                .is_empty()
            {
                pair_terms += 1;
            }
        }
    }
    assert_eq!(pair_terms > 0, pairs);

    let mut phrases = vec![
        "could not".to_string(),
        "error error".to_string(),
        "not could not".to_string(),
        "a a a".to_string(),
        "could x9".to_string(),
        format!("could{long}not"),
        "absent word".to_string(),
    ];
    for _ in 0..200 {
        let mut phrase = words[next(4)].to_string();
        for _ in 0..1 + next(3) {
            phrase.push_str([" ", "  ", "-", ". ", "_"][next(5)]);
            phrase.push_str(words[next(5)]);
        }
        phrases.push(phrase);
    }
    let mut decided = 0;
    for phrase in &phrases {
        let truth: RoaringBitmap = texts
            .iter()
            .enumerate()
            .filter(|(_, text)| contains_phrase(&text.to_lowercase(), phrase))
            .map(|(row, _)| row as u32)
            .collect();
        match reader.phrase(phrase).await.unwrap() {
            Some(rows) => {
                assert_eq!(rows, truth, "{phrase}");
                decided += 1;
            }
            // Long separators are dropped from the dictionary, so a separator
            // missing from it may still occur.
            None => assert!(phrase.contains(long), "{phrase}"),
        }
    }
    assert_eq!(decided, phrases.len() - 1);
    assert!(
        !reader
            .phrase("error error")
            .await
            .unwrap()
            .unwrap()
            .is_empty()
    );
    assert_eq!(reader.phrase("could;not").await.unwrap(), None);
    // An absent word decides the phrase even next to an unknown separator.
    assert!(
        reader
            .phrase(&format!("absent{long}word"))
            .await
            .unwrap()
            .unwrap()
            .is_empty()
    );

    for undecided in ["中华 error", "could not.", "-could", "Could"] {
        if undecided == "Could" {
            // Uppercase never matches lowercased terms; the caller lowercases.
            assert!(reader.phrase(undecided).await.unwrap().unwrap().is_empty());
        } else {
            assert_eq!(reader.phrase(undecided).await.unwrap(), None, "{undecided}");
        }
    }
}

/// A phrase with CJK characters matches as a plain substring, so one that
/// starts and ends with two CJK characters is the run of tokens between its
/// edge bigrams.
#[tokio::test]
async fn cjk_phrase_matches_like_matches_term() {
    let pieces = [
        "中", "文", "字", "典", "テ", "ー", "한", " ", "，", "a", "b7", "é", "-", "Ab",
    ];
    let mut state = 0x2545f4914f6cdd1du64;
    let mut next = |n: usize| {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        (state % n as u64) as usize
    };
    let texts: Vec<String> = (0..2000)
        .map(|_| (0..next(10)).map(|_| pieces[next(pieces.len())]).collect())
        .collect();
    let mut writer = NativeIndexWriter::with_positions(false, MAX_TERM_BUDGET);
    // Every word with two rows passes the pair bounds, CJK bigrams included,
    // but the writer only builds pairs of ASCII words.
    writer.common_terms = usize::MAX;
    writer.pair_min_rows = 2;
    for text in &texts {
        writer.push(text).unwrap();
    }
    let blob = writer.finish().unwrap();
    let mut reader = NativeIndexReader::open(&blob, texts.len()).await.unwrap();
    reader.max_walk_per_candidate = u64::MAX;

    let cjk = |c: char| "中文字典テー한".contains(c);
    let has_cjk_edges = |phrase: &str| {
        let chars: Vec<char> = phrase.chars().collect();
        chars.len() >= 2
            && cjk(chars[0])
            && cjk(chars[1])
            && cjk(chars[chars.len() - 1])
            && cjk(chars[chars.len() - 2])
    };
    let mut phrases = vec![
        "中文".to_string(),
        "中文字".to_string(),
        "文字典中".to_string(),
        "テー中文".to_string(),
    ];
    for text in &texts {
        let chars: Vec<char> = text.to_lowercase().chars().collect();
        for _ in 0..8 {
            let start = next(chars.len() + 1);
            let end = start + next(chars.len() - start + 1);
            let phrase: String = chars[start..end].iter().collect();
            if has_cjk_edges(&phrase) {
                phrases.push(phrase);
            }
        }
    }
    assert!(phrases.len() > 300, "{}", phrases.len());
    for phrase in &phrases {
        let truth: RoaringBitmap = texts
            .iter()
            .enumerate()
            .filter(|(_, text)| text.to_lowercase().contains(phrase.as_str()))
            .map(|(row, _)| row as u32)
            .collect();
        assert_eq!(
            reader.phrase(phrase).await.unwrap(),
            Some(truth),
            "{phrase}"
        );
    }
    // A single CJK character at an edge may be part of a longer run, and an
    // ASCII edge may be part of a longer word.
    for undecided in ["中", "中a", "a中文", "中文字b7", "é中文"] {
        assert_eq!(reader.phrase(undecided).await.unwrap(), None, "{undecided}");
    }
}

/// The bigrams of a CJK phrase are DIRECT in a segment where every row has
/// them and packed in the next one.
#[tokio::test]
async fn cjk_phrase_spans_direct_and_packed_segments() {
    let mut writer = NativeIndexWriter::with_positions(false, MAX_TERM_BUDGET);
    for _ in 0..DIRECT_MIN_ROWS {
        writer.push("手机号").unwrap();
    }
    writer.encode_segment().unwrap();
    writer.push("手机号").unwrap();
    writer.push("手机 机号").unwrap();
    let rows = DIRECT_MIN_ROWS as u32 + 2;
    let blob = writer.finish().unwrap();
    let mut reader = NativeIndexReader::open(&blob, rows as usize).await.unwrap();
    reader.max_walk_per_candidate = u64::MAX;
    assert_eq!(reader.directories.len(), 2);
    assert_eq!(
        reader.phrase("手机号").await.unwrap(),
        Some((0..rows - 1).collect())
    );
}

#[tokio::test]
async fn phrase_is_undecided_without_positions() {
    let mut writer = NativeIndexWriter::new(false, MAX_TERM_BUDGET);
    writer.push("could not").unwrap();
    let blob = writer.finish().unwrap();
    let reader = NativeIndexReader::open(&blob, 1).await.unwrap();
    assert!(reader.positions.is_none());
    assert_eq!(reader.phrase("could not").await.unwrap(), None);
}

#[tokio::test]
async fn phrase_of_repeated_words_bounds_its_searches() {
    let text = vec!["a"; 1000].join(" ");
    let mut writer = NativeIndexWriter::with_positions(false, MAX_TERM_BUDGET);
    writer.push(&text).unwrap();
    let blob = writer.finish().unwrap();
    let mut reader = NativeIndexReader::open(&blob, 1).await.unwrap();
    reader.max_walk_per_candidate = u64::MAX;
    assert_eq!(
        reader.phrase(&text).await.unwrap(),
        Some(RoaringBitmap::from_iter([0]))
    );
    // Every start matches up to the end of the row before it fails, which
    // would take about half a million searches.
    let longer = format!("{text} a");
    assert_eq!(reader.phrase(&longer).await.unwrap(), None);
}

#[tokio::test]
async fn phrase_walk_counts_occurrences() {
    // One word row per candidate, but each row repeats the word.
    let text = "a ".repeat(100);
    let mut writer = NativeIndexWriter::with_positions(false, MAX_TERM_BUDGET);
    for row in 0..6 {
        if row == 3 {
            writer.encode_segment().unwrap();
        }
        writer.push(&text).unwrap();
    }
    let blob = writer.finish().unwrap();
    let mut reader = NativeIndexReader::open(&blob, 6).await.unwrap();
    assert_eq!(reader.directories.len(), 2);
    assert_eq!(reader.phrase("a a a").await.unwrap(), None);
    reader.max_walk_per_candidate = 100;
    assert_eq!(
        reader.phrase("a a a").await.unwrap(),
        Some(RoaringBitmap::from_iter(0..6))
    );
}

#[tokio::test]
async fn phrase_separator_absent_from_rows() {
    let mut writer = NativeIndexWriter::with_positions(false, MAX_TERM_BUDGET);
    writer.push("could not").unwrap();
    let blob = writer.finish().unwrap();
    let reader = NativeIndexReader::open(&blob, 1).await.unwrap();
    // No row has `-`, and no separator was dropped, so no row can match.
    assert!(
        reader
            .phrase("could-not")
            .await
            .unwrap()
            .unwrap()
            .is_empty()
    );
}

#[tokio::test]
async fn phrase_counts_unindexed_tokens() {
    let long = "x".repeat(MAX_TERM_BYTES + 1);
    let mut writer = NativeIndexWriter::with_positions(false, MAX_TERM_BUDGET);
    for text in [
        format!("a {long} b"),
        "a b".to_string(),
        format!("{long};c"),
    ] {
        writer.push(&text).unwrap();
    }
    let blob = writer.finish().unwrap();
    let reader = NativeIndexReader::open(&blob, 3).await.unwrap();
    assert_eq!(
        reader.phrase("a b").await.unwrap(),
        Some(RoaringBitmap::from_iter([1]))
    );
    assert_eq!(reader.phrase(&format!("{long};c")).await.unwrap(), None);
}

#[tokio::test]
async fn separators_tell_han_overlap_from_text() {
    let mut writer = NativeIndexWriter::with_positions(false, MAX_TERM_BUDGET);
    for text in ["中华。华人", "中华人", "abc中文"] {
        writer.push(text).unwrap();
    }
    let blob = writer.finish().unwrap();
    let reader = NativeIndexReader::open(&blob, 3).await.unwrap();
    let ids = reader.positions.as_ref().unwrap().separator_ids().unwrap();
    let id = |s: &str| ids[s.as_bytes()];
    let expected = [
        // `中华` ends row 1 followed by `。`, and overlaps `华人` in row 2.
        (
            "中华",
            vec![(0, vec![(0, id("。"))]), (1, vec![(0, SEPARATOR_OVERLAP)])],
        ),
        ("abc", vec![(2, vec![(0, id(""))])]),
        ("中文", vec![(2, vec![(1, SEPARATOR_UNKNOWN)])]),
    ];
    for (term, rows) in expected {
        let postings = reader.lookup(term.as_bytes(), true).await.unwrap();
        let mut cursor = reader::OccurrenceCursor::new(&postings[0], u32::MAX).unwrap();
        let mut walk_left = u64::MAX;
        for (row, occurrences) in rows {
            assert!(cursor.advance_to(row, &mut walk_left).unwrap());
            assert_eq!(cursor.occurrences, occurrences, "{term} {row}");
        }
    }
}

#[tokio::test]
async fn find_skips_positions_and_phrase_checks_them() {
    let mut writer = NativeIndexWriter::with_positions(false, MAX_TERM_BUDGET);
    writer.pair_min_rows = u32::MAX;
    for _ in 0..DIRECT_MIN_ROWS {
        writer.push("could not").unwrap();
    }
    let blob = writer.finish().unwrap();
    let rows = DIRECT_MIN_ROWS as usize;
    let reader = NativeIndexReader::open(&blob, rows).await.unwrap();
    let address = reader.positions.as_ref().unwrap().directories[0]
        .get("could")
        .unwrap();
    let mut corrupted = blob.clone();
    corrupted[address as u32 as usize] ^= 1;
    let reader = NativeIndexReader::open(&corrupted, rows).await.unwrap();
    assert_eq!(reader.find("could").await.unwrap().len(), DIRECT_MIN_ROWS);
    assert_invalid(reader.phrase("could not").await);
}

#[tokio::test]
async fn pairs_decide_two_word_phrases() {
    let texts = [
        "error code",
        "error: code",
        "code error",
        "disk full",
        "disk full",
        "disk full error",
        "code error",
        "code error",
        // `rare` has too few rows for pairs, so this row is checked by
        // positions.
        "error rare",
    ];
    let mut writer = NativeIndexWriter::with_positions(false, MAX_TERM_BUDGET);
    // `error` is the only common word; every word has enough rows for a pair.
    writer.common_terms = 1;
    writer.pair_min_rows = 3;
    for text in texts {
        writer.push(text).unwrap();
    }
    let blob = writer.finish().unwrap();
    let mut reader = NativeIndexReader::open(&blob, texts.len()).await.unwrap();
    assert_eq!(
        pair_rows(&reader, pair_key("error", " ", "code", false)).await,
        RoaringBitmap::from_iter([0])
    );
    // `code error` is in most rows with both words, so its complement is kept.
    assert_eq!(
        pair_rows(&reader, pair_key("code", " ", "error", true)).await,
        RoaringBitmap::from_iter([0, 1])
    );
    // Pair keys are not tokens.
    assert!(
        reader
            .find(pair_key("code", " ", "error", true))
            .await
            .unwrap()
            .is_empty()
    );
    // `full error` is in every row with both words: an empty complement,
    // unlike a pair that no row has.
    let complement = pair_key("full", " ", "error", true);
    let postings = reader.lookup(complement.as_bytes(), false).await.unwrap();
    assert!(postings.len() == 1 && postings[0].rows.is_empty());
    assert!(
        pair_rows(&reader, pair_key("disk", " ", "full", false))
            .await
            .is_empty()
    );
    // Without checking any positions.
    reader.max_walk_per_candidate = 0;
    for (phrase, rows) in [
        ("error code", vec![0]),
        ("error: code", vec![1]),
        ("code error", vec![2, 6, 7]),
        ("full error", vec![5]),
        ("error disk", vec![]),
    ] {
        assert_eq!(
            reader.phrase(phrase).await.unwrap(),
            Some(RoaringBitmap::from_iter(rows)),
            "{phrase}"
        );
    }
    // Longer phrases and segments without the pair need positions.
    assert_eq!(reader.phrase("disk full").await.unwrap(), None);
    assert_eq!(reader.phrase("error code error").await.unwrap(), None);
    reader.max_walk_per_candidate = u64::MAX;
    assert_eq!(
        reader.phrase("disk full").await.unwrap(),
        Some(RoaringBitmap::from_iter([3, 4, 5]))
    );
    assert_eq!(
        reader.phrase("error rare").await.unwrap(),
        Some(RoaringBitmap::from_iter([8]))
    );
    // Rows with both pairs have them apart.
    assert_eq!(
        reader.phrase("error code error").await.unwrap(),
        Some(RoaringBitmap::new())
    );

    // A segment whose words are too rare has no pairs, so its rows are
    // checked by positions.
    let mut writer = NativeIndexWriter::with_positions(false, MAX_TERM_BUDGET);
    writer.common_terms = 1;
    writer.pair_min_rows = 3;
    for text in texts {
        writer.push(text).unwrap();
    }
    writer.encode_segment().unwrap();
    writer.push("error code").unwrap();
    let blob = writer.finish().unwrap();
    let mut reader = NativeIndexReader::open(&blob, texts.len() + 1)
        .await
        .unwrap();
    assert_eq!(
        reader.phrase("error code").await.unwrap(),
        Some(RoaringBitmap::from_iter([0, 9]))
    );
    reader.max_walk_per_candidate = 0;
    assert_eq!(reader.phrase("error code").await.unwrap(), None);

    // A segment whose pairs exceed their budget has none.
    let mut writer = NativeIndexWriter::with_positions(false, MAX_TERM_BUDGET);
    writer.common_terms = 1;
    writer.pair_min_rows = 3;
    writer.pair_budget = 0;
    for text in texts {
        writer.push(text).unwrap();
    }
    let blob = writer.finish().unwrap();
    let mut reader = NativeIndexReader::open(&blob, texts.len()).await.unwrap();
    assert!(
        pair_rows(&reader, pair_key("error", " ", "code", false))
            .await
            .is_empty()
    );
    assert_eq!(
        reader.phrase("error code").await.unwrap(),
        Some(RoaringBitmap::from_iter([0]))
    );
    reader.max_walk_per_candidate = 0;
    assert_eq!(reader.phrase("error code").await.unwrap(), None);
}

async fn pair_rows<R: RangeReader>(
    reader: &NativeIndexReader<'_, R>,
    key: String,
) -> RoaringBitmap {
    let mut rows = RoaringBitmap::new();
    for posting in reader.lookup(key.as_bytes(), false).await.unwrap() {
        rows |= posting.rows;
    }
    rows
}

/// Splits on whitespace.
struct Whitespace;

impl Tokenizer for Whitespace {
    fn tokens<'a>(&self, text: &'a str) -> Vec<Cow<'a, str>> {
        text.split_whitespace().map(Cow::Borrowed).collect()
    }
}

#[tokio::test]
async fn token_phrase_leaves_nul_tokens_undecided() {
    let mut writer = NativeIndexWriter::with_tokenizer(Arc::new(Whitespace), MAX_TERM_BUDGET);
    writer.push("a \0 b").unwrap();
    let blob = writer.finish().unwrap();
    let reader = NativeIndexReader::open(&blob, 1).await.unwrap();
    assert!(reader.token_phrase(&["\0"], 0).await.unwrap().is_none());
    assert!(
        reader
            .token_phrase(&["a", "\0"], 0)
            .await
            .unwrap()
            .is_none()
    );
}

#[tokio::test]
async fn token_phrase_over_walk_budget_returns_rows_with_every_token() {
    async fn phrase_rows(texts: &[String]) -> PhraseRows {
        let mut writer = NativeIndexWriter::with_tokenizer(Arc::new(Whitespace), MAX_TERM_BUDGET);
        for text in texts {
            writer.push(text).unwrap();
        }
        let blob = writer.finish().unwrap();
        let reader = NativeIndexReader::open(&blob, texts.len()).await.unwrap();
        reader.token_phrase(&["a", "b"], 0).await.unwrap().unwrap()
    }

    let mut texts = vec!["a b".to_string(), "b a".to_string()];
    assert_eq!(
        phrase_rows(&texts).await,
        PhraseRows::Exact(RoaringBitmap::from_iter([0]))
    );
    // Frequent tokens around few candidates make the position walk too long.
    texts.extend((0..300).map(|i| format!("a x{i}")));
    texts.extend((0..300).map(|i| format!("b y{i}")));
    assert_eq!(
        phrase_rows(&texts).await,
        PhraseRows::Superset(RoaringBitmap::from_iter([0, 1]))
    );
}

#[tokio::test]
async fn prefix_finds_rows_of_every_term_with_it() {
    // Frequent words get direct postings, the others share blocks, and the
    // second segment repeats some words of the first.
    let mut texts: Vec<String> = (0..DIRECT_MIN_ROWS as usize)
        .map(|i| format!("conn{} common", i % 7))
        .collect();
    texts.extend((0..600).map(|i| format!("w{i:03} conn{} z{}", i % 11, i % 3)));
    let mut writer = NativeIndexWriter::with_tokenizer(Arc::new(Whitespace), MAX_TERM_BUDGET);
    for (row, text) in texts.iter().enumerate() {
        if row == DIRECT_MIN_ROWS as usize {
            writer.encode_segment().unwrap();
        }
        writer.push(text).unwrap();
    }
    let blob = writer.finish().unwrap();
    let reader = NativeIndexReader::open(&blob, texts.len()).await.unwrap();
    assert_eq!(reader.directories.len(), 2);

    let truth = |prefix: &str| -> RoaringBitmap {
        texts
            .iter()
            .enumerate()
            .filter(|(_, text)| text.split_whitespace().any(|t| t.starts_with(prefix)))
            .map(|(row, _)| row as u32)
            .collect()
    };
    let mut prefixes: Vec<String> = [
        "", "c", "co", "con", "conn1", "w", "w05", "w599", "w6", "z", "a", "zz", "~",
    ]
    .into_iter()
    .map(str::to_string)
    .collect();
    for text in texts.iter().step_by(37) {
        for token in text.split_whitespace() {
            prefixes.extend((1..=token.len()).map(|len| token[..len].to_string()));
        }
    }
    for prefix in &prefixes {
        assert_eq!(
            reader.prefix(prefix.as_bytes(), usize::MAX).await.unwrap(),
            Some(truth(prefix)),
            "{prefix}"
        );
    }
    // The limit counts the terms of each segment: `w` has 600 in the second,
    // `conn` 7 in the first and 11 in the second.
    assert_eq!(reader.prefix(b"w", 599).await.unwrap(), None);
    assert!(reader.prefix(b"conn", 18).await.unwrap().is_some());
    assert_eq!(reader.prefix(b"conn", 17).await.unwrap(), None);
}

#[tokio::test]
async fn prefix_leaves_nul_terms_undecided() {
    let mut writer = NativeIndexWriter::with_tokenizer(Arc::new(Whitespace), MAX_TERM_BUDGET);
    writer.push("a\0b ab").unwrap();
    let blob = writer.finish().unwrap();
    let reader = NativeIndexReader::open(&blob, 1).await.unwrap();
    assert_eq!(reader.prefix(b"a", usize::MAX).await.unwrap(), None);
    assert_eq!(
        reader.prefix(b"ab", usize::MAX).await.unwrap(),
        Some(RoaringBitmap::from_iter([0]))
    );
}

#[tokio::test]
async fn sloppy_token_phrase_over_search_budget_returns_rows_with_every_token() {
    let mut writer = NativeIndexWriter::with_tokenizer(Arc::new(Whitespace), MAX_TERM_BUDGET);
    // The first row leaves 4 searches; the second earns 8 and needs 13.
    for text in ["a a a a", "a x a x a x a x", "a a a a"] {
        writer.push(text).unwrap();
        writer.encode_segment().unwrap();
    }
    let blob = writer.finish().unwrap();
    let reader = NativeIndexReader::open(&blob, 3).await.unwrap();
    assert_eq!(
        reader.token_phrase(&["a", "a", "a", "a"], 3).await.unwrap(),
        Some(PhraseRows::Superset(RoaringBitmap::from_iter([0, 1, 2])))
    );
}

#[test]
fn tokenizer_rejects_tokens_too_long_to_index() {
    let mut writer = NativeIndexWriter::with_tokenizer(Arc::new(Whitespace), MAX_TERM_BUDGET);
    writer.push(&"x".repeat(MAX_TERM_BYTES)).unwrap();
    assert!(writer.push(&"x".repeat(MAX_TERM_BYTES + 1)).is_err());
}

#[tokio::test]
async fn sloppy_token_phrase_rows_are_the_rows_within_slop() {
    /// Every sequence of `len` words over `words`.
    fn sequences(words: &[&str], len: usize) -> Vec<Vec<String>> {
        (0..words.len().pow(len as u32))
            .map(|mut n| {
                (0..len)
                    .map(|_| {
                        let word = words[n % words.len()].to_string();
                        n /= words.len();
                        word
                    })
                    .collect()
            })
            .collect()
    }
    /// The smallest `max(p_i - i) - min(p_i - i)` over the assignments of
    /// phrase words to distinct positions of equal words.
    fn min_moves(text: &[String], phrase: &[String]) -> Option<i64> {
        fn walk(text: &[String], phrase: &[String], used: &mut Vec<usize>) -> Option<i64> {
            let i = used.len();
            if i == phrase.len() {
                let offsets = used.iter().enumerate().map(|(i, &p)| p as i64 - i as i64);
                return Some(offsets.clone().max()? - offsets.min()?);
            }
            let candidates: Vec<usize> = (0..text.len())
                .filter(|p| text[*p] == phrase[i] && !used.contains(p))
                .collect();
            candidates
                .into_iter()
                .filter_map(|p| {
                    used.push(p);
                    let moves = walk(text, phrase, used);
                    used.pop();
                    moves
                })
                .min()
        }
        walk(text, phrase, &mut Vec::new())
    }

    let texts: Vec<Vec<String>> = (1..=5)
        .flat_map(|len| sequences(&["a", "b", "c"], len))
        .collect();
    let mut writer = NativeIndexWriter::with_tokenizer(Arc::new(Whitespace), MAX_TERM_BUDGET);
    for text in &texts {
        writer.push(&text.join(" ")).unwrap();
    }
    let blob = writer.finish().unwrap();
    let reader = NativeIndexReader::open(&blob, texts.len()).await.unwrap();
    for phrase in (2..=3).flat_map(|len| sequences(&["a", "b", "c"], len)) {
        let terms: Vec<&str> = phrase.iter().map(String::as_str).collect();
        for slop in 0..=5 {
            let expected: RoaringBitmap = texts
                .iter()
                .enumerate()
                .filter(|(_, text)| min_moves(text, &phrase).is_some_and(|m| m <= slop as i64))
                .map(|(row, _)| row as u32)
                .collect();
            assert_eq!(
                reader.token_phrase(&terms, slop).await.unwrap(),
                Some(PhraseRows::Exact(expected)),
                "{phrase:?} {slop}"
            );
        }
    }
}
