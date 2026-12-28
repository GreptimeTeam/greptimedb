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

use std::collections::BTreeMap;

use common_base::term_token::tokenize;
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
async fn reuses_frames_in_the_footer_read() {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use common_base::range_read::{Metadata, RangeReader};

    struct Source {
        blob: Vec<u8>,
        reads: AtomicUsize,
    }

    #[async_trait::async_trait]
    impl RangeReader for Source {
        async fn metadata(&self) -> std::io::Result<Metadata> {
            self.blob.metadata().await
        }

        async fn read(&self, range: std::ops::Range<u64>) -> std::io::Result<bytes::Bytes> {
            self.reads.fetch_add(1, Ordering::Relaxed);
            self.blob.read(range).await
        }
    }

    // Enough direct postings to place the first frame outside the footer read.
    let mut writer = NativeIndexWriter::new(true, MAX_TERM_BUDGET);
    let terms: String = (0..40).map(|i| format!("term{i:02} ")).collect();
    for _ in 0..DIRECT_MIN_ROWS {
        writer.push(&terms).unwrap();
    }
    writer.push("zulu").unwrap();
    let source = Source {
        blob: writer.finish().unwrap(),
        reads: AtomicUsize::new(0),
    };
    let reader = NativeIndexReader::open(&source, DIRECT_MIN_ROWS as usize + 1)
        .await
        .unwrap();
    assert_eq!(reader.find("term39").await.unwrap().len(), DIRECT_MIN_ROWS);
    assert_eq!(
        reader.find("zulu").await.unwrap(),
        RoaringBitmap::from_iter([DIRECT_MIN_ROWS as u32])
    );
    // The direct frame, block header and packed postings all fit in the tail.
    assert_eq!(source.reads.load(Ordering::Relaxed), 1);
    assert_eq!(reader.find("term00").await.unwrap().len(), DIRECT_MIN_ROWS);
    assert_eq!(source.reads.load(Ordering::Relaxed), 2);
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
    let mut streamed = Vec::new();
    let mut streaming = NativeIndexWriter::new(false, MIN_TERM_BUDGET);
    let mut buffered = NativeIndexWriter::new(false, MIN_TERM_BUDGET);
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
