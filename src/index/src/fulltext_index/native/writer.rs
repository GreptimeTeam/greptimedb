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

use std::collections::HashMap;

use common_base::term_token::{has_irregular_lowercase, tokenize};
use fst::MapBuilder;
use roaring::RoaringBitmap;
use snafu::{ResultExt, ensure};

use crate::fulltext_index::error::{
    BuildNativeDirectorySnafu, IoSnafu, Result, RowOverBudgetSnafu,
};
use crate::fulltext_index::native::{
    BLOCK_BYTES, DIRECT, DIRECT_MIN_ROWS, FORMAT_VERSION, MAX_FRAME_BYTES, MODE_LOWERED,
    MODE_LOWERED_REGULAR, MODE_SENSITIVE, is_indexed_term, seal_frame, too_large, u32_len,
    write_varint,
};

/// Estimated bytes a new term reserves in the term map before it is inserted,
/// on top of the term itself.
const TERM_RESERVE_BYTES: usize = 96;
/// Bytes charged for a term map entry besides the term and its bitmap.
const TERM_ENTRY_BYTES: usize = 72;

/// Builds a native postings blob row by row.
///
/// Terms stay in memory until they reach the term budget; the writer then
/// encodes them as a new segment. Encoded frames can be taken out between rows
/// with [`Self::take_encoded`] so they do not stay in memory.
pub struct NativeIndexWriter {
    /// Index terms as written instead of lowercased.
    case_sensitive: bool,
    /// Some row has a character whose lowercase changes token boundaries.
    irregular: bool,
    /// Rows pushed so far; the next row's id.
    pub(super) rows: u32,
    /// Rows of each term of the current segment.
    terms: HashMap<Box<str>, RoaringBitmap>,
    /// Bytes charged to `terms` against `budget`.
    charged: usize,
    /// Term bytes after which the current segment is encoded.
    budget: usize,
    /// Encoded frames not taken yet. They start at blob offset `base`.
    encoded: Vec<u8>,
    /// Blob offset of `encoded[0]`; frames taken out advance it.
    base: u64,
    /// Length-prefixed FST of each encoded segment, written into the footer.
    directories: Vec<u8>,
}

impl NativeIndexWriter {
    pub fn new(case_sensitive: bool, budget: usize) -> Self {
        Self {
            case_sensitive,
            irregular: false,
            rows: 0,
            terms: HashMap::new(),
            charged: 0,
            budget,
            encoded: Vec::new(),
            base: 0,
            directories: Vec::new(),
        }
    }

    pub fn memory_usage(&self) -> usize {
        self.charged + self.encoded.capacity() + self.directories.capacity()
    }

    /// Indexes one row. A NULL row is pushed as an empty string.
    ///
    /// Returns an error if the distinct terms of this row alone exceed the
    /// budget; the writer must then be discarded, since the row is not indexed.
    pub fn push(&mut self, text: &str) -> Result<()> {
        let lowered;
        let text = if self.case_sensitive {
            text
        } else {
            self.irregular |= has_irregular_lowercase(text);
            lowered = text.to_lowercase();
            &lowered
        };
        let mut tokens = tokenize(text);
        tokens.retain(|token| is_indexed_term(token));
        let reserve = |tokens: &[&str]| {
            tokens
                .iter()
                .map(|t| t.len() + TERM_RESERVE_BYTES)
                .sum::<usize>()
        };
        let reserved = reserve(&tokens);
        if self.charged + reserved > self.budget {
            // Repeated tokens share one posting; dedup only before a flush to
            // keep the common path cheap.
            tokens.sort_unstable();
            tokens.dedup();
            let reserved = reserve(&tokens);
            ensure!(
                reserved <= self.budget,
                RowOverBudgetSnafu {
                    bytes: reserved,
                    budget: self.budget,
                }
            );
            if self.charged + reserved > self.budget {
                self.encode_segment()?;
            }
        }
        let row = self.rows;
        for token in tokens {
            if let Some(rows) = self.terms.get_mut(token) {
                // Rows arrive in increasing order. Only the last container can
                // grow, by 8 bytes for its header and 2 per row up to 4096 rows.
                let container_rows = rows.range_cardinality(row & !0xFFFF..);
                if container_rows >= 4096 {
                    // The serialized size is now fixed. On a bitmap, `push` scans
                    // backwards for the maximum while `insert` sets the bit directly.
                    rows.insert(row);
                } else if rows.push(row) {
                    self.charged += if container_rows == 0 { 10 } else { 2 };
                }
            } else {
                let rows = RoaringBitmap::from_iter([row]);
                self.charged += token.len() + TERM_ENTRY_BYTES + rows.serialized_size();
                self.terms.insert(token.into(), rows);
            }
        }
        self.rows = self
            .rows
            .checked_add(1)
            .ok_or_else(|| too_large("row count exceeds u32"))?;
        Ok(())
    }

    /// Takes the frames encoded so far. Frames encoded later are addressed after
    /// them, so the caller must write the returned bytes before those of the
    /// next call and of [`Self::finish`].
    pub fn take_encoded(&mut self) -> Vec<u8> {
        let bytes = std::mem::take(&mut self.encoded);
        self.base += bytes.len() as u64;
        bytes
    }

    /// Encodes the remaining terms and the footer, and returns the bytes after
    /// those already taken by [`Self::take_encoded`].
    pub fn finish(mut self) -> Result<Vec<u8>> {
        self.encode_segment()?;
        let start = self.encoded.len();
        self.encoded.push(FORMAT_VERSION);
        self.encoded.extend_from_slice(&self.rows.to_le_bytes());
        self.encoded
            .push(match (self.case_sensitive, self.irregular) {
                (true, _) => MODE_SENSITIVE,
                (false, true) => MODE_LOWERED,
                (false, false) => MODE_LOWERED_REGULAR,
            });
        self.encoded.extend_from_slice(&self.directories);
        let footer = seal_frame(&mut self.encoded, start, self.base)?;
        self.encoded.extend_from_slice(&footer.to_le_bytes());
        Ok(self.encoded)
    }

    /// Encodes the buffered terms as one segment: posting frames go to
    /// `encoded`, and the segment's FST directory goes to `directories`.
    pub(super) fn encode_segment(&mut self) -> Result<()> {
        if self.terms.is_empty() {
            return Ok(());
        }
        let mut directory = MapBuilder::memory();
        let mut block = Block::default();
        let mut codec = zstd::bulk::Compressor::new(1).context(IoSnafu)?;
        // The FST takes keys in sorted order.
        let mut terms: Vec<_> = std::mem::take(&mut self.terms).into_iter().collect();
        terms.sort_unstable_by(|a, b| a.0.cmp(&b.0));
        for (term, rows) in terms {
            if rows.len() >= DIRECT_MIN_ROWS {
                // A frequent term gets its own bitmap frame, keyed by the term.
                // The open block is flushed first so keys stay sorted.
                block.flush(&mut self.encoded, &mut directory, &mut codec, self.base)?;
                let start = self.encoded.len();
                rows.serialize_into(&mut self.encoded).context(IoSnafu)?;
                let address = seal_frame(&mut self.encoded, start, self.base)?;
                directory
                    .insert(term.as_bytes(), DIRECT | address)
                    .context(BuildNativeDirectorySnafu)?;
            } else {
                // Rare terms share a block, keyed by the block's last term.
                block.push(term.as_bytes(), &rows)?;
                if block.keys.len() + block.postings.len() >= BLOCK_BYTES {
                    block.flush(&mut self.encoded, &mut directory, &mut codec, self.base)?;
                }
            }
        }
        block.flush(&mut self.encoded, &mut directory, &mut codec, self.base)?;
        let directory = directory.into_inner().context(BuildNativeDirectorySnafu)?;
        self.directories
            .extend_from_slice(&u32_len(directory.len())?.to_le_bytes());
        self.directories.extend_from_slice(&directory);
        self.charged = 0;
        Ok(())
    }
}

/// Terms with few rows, packed until the block reaches [`BLOCK_BYTES`].
#[derive(Default)]
struct Block {
    /// The last term pushed: the prefix base of the next term and the block's
    /// directory key.
    last_key: Vec<u8>,
    /// Prefix-compressed terms, each with the length of its postings.
    keys: Vec<u8>,
    /// Row id deltas of each term, as varints, in term order.
    postings: Vec<u8>,
}

impl Block {
    fn push(&mut self, key: &[u8], rows: &RoaringBitmap) -> Result<()> {
        let shared = key
            .iter()
            .zip(&self.last_key)
            .take_while(|(a, b)| a == b)
            .count();
        write_varint(&mut self.keys, u32_len(shared)?);
        write_varint(&mut self.keys, u32_len(key.len() - shared)?);
        self.keys.extend_from_slice(&key[shared..]);
        let start = self.postings.len();
        let mut last = 0;
        for row in rows {
            write_varint(&mut self.postings, row - last);
            last = row;
        }
        write_varint(&mut self.keys, u32_len(self.postings.len() - start)?);
        self.last_key.clear();
        self.last_key.extend_from_slice(key);
        Ok(())
    }

    /// Writes the postings frame and the header frame, and adds the header to
    /// `directory` under the block's last key.
    fn flush(
        &mut self,
        out: &mut Vec<u8>,
        directory: &mut MapBuilder<Vec<u8>>,
        codec: &mut zstd::bulk::Compressor<'_>,
        base: u64,
    ) -> Result<()> {
        if self.keys.is_empty() {
            return Ok(());
        }
        let postings = compress_frame(out, &self.postings, codec, base)?;
        let start = out.len();
        out.extend_from_slice(&postings.to_le_bytes());
        out.extend_from_slice(&u32_len(self.keys.len())?.to_le_bytes());
        out.extend(codec.compress(&self.keys).context(IoSnafu)?);
        let header = seal_frame(out, start, base)?;
        directory
            .insert(&self.last_key, header)
            .context(BuildNativeDirectorySnafu)?;
        self.last_key.clear();
        self.keys.clear();
        self.postings.clear();
        Ok(())
    }
}

fn compress_frame(
    out: &mut Vec<u8>,
    raw: &[u8],
    codec: &mut zstd::bulk::Compressor<'_>,
    base: u64,
) -> Result<u64> {
    if raw.len() > MAX_FRAME_BYTES {
        return Err(too_large("frame too large"));
    }
    let start = out.len();
    out.extend_from_slice(&u32_len(raw.len())?.to_le_bytes());
    out.extend(codec.compress(raw).context(IoSnafu)?);
    seal_frame(out, start, base)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::fulltext_index::native::{MAX_TERM_BUDGET, MIN_TERM_BUDGET};

    #[test]
    fn charge_tracks_serialized_postings() {
        let mut writer = NativeIndexWriter::new(false, MAX_TERM_BUDGET);
        // "a" crosses the array-to-bitmap switch and a container boundary,
        // "s" stays an array, and a repeated token adds nothing.
        for row in 0..70_000 {
            if row % 1000 == 0 {
                writer.push("a a s").unwrap();
            } else {
                writer.push("a").unwrap();
            }
        }
        // Dropping writes inside a dense container would leave the charge
        // unchanged, so check the row ids as well.
        assert!(writer.terms["a"].iter().eq(0..70_000));
        assert!(writer.terms["s"].iter().eq((0..70_000).step_by(1000)));
        let expected: usize = writer
            .terms
            .iter()
            .map(|(term, rows)| term.len() + TERM_ENTRY_BYTES + rows.serialized_size())
            .sum();
        assert_eq!(writer.charged, expected);
    }

    #[test]
    fn repeated_tokens_do_not_flush_segments() {
        let mut writer = NativeIndexWriter::new(false, MIN_TERM_BUDGET);
        // Each row reserves just under the budget before dedup.
        let row = "a ".repeat(10_810);
        for _ in 0..3 {
            writer.push(&row).unwrap();
        }
        assert!(writer.directories.is_empty());
    }
}
