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
    BLOCK_BYTES, DIRECT, DIRECT_MIN_ROWS, FORMAT_VERSION, FORMAT_VERSION_POSITIONS,
    MAX_FRAME_BYTES, MAX_SEPARATOR_BYTES, MAX_SEPARATORS, MODE_LOWERED, MODE_LOWERED_REGULAR,
    MODE_SENSITIVE, SEPARATOR_FIRST_ID, SEPARATOR_OVERLAP, SEPARATOR_UNKNOWN, invalid, seal_frame,
    u32_len, write_varint,
};

/// Estimated bytes a new term reserves in the term map before it is inserted,
/// on top of the term itself.
const TERM_RESERVE_BYTES: usize = 96;
/// Bytes charged for a term map entry besides the term and its bitmap.
const TERM_ENTRY_BYTES: usize = 72;
/// Upper bound of the bytes one occurrence adds to the positions of its term.
const POSITION_RESERVE_BYTES: usize = 8;

/// Builds a native postings blob row by row.
///
/// Terms stay in memory until they reach the term budget; the writer then
/// encodes them as a new segment. Encoded frames can be taken out between rows
/// with [`Self::take_encoded`] so they do not stay in memory.
pub struct NativeIndexWriter {
    case_sensitive: bool,
    irregular: bool,
    pub(super) rows: u32,
    terms: HashMap<Box<str>, RoaringBitmap>,
    charged: usize,
    budget: usize,
    /// Encoded frames not taken yet. They start at blob offset `base`.
    encoded: Vec<u8>,
    base: u64,
    directories: Vec<u8>,
    /// `None` unless the writer records positions.
    positions: Option<Positions>,
}

/// Positions of the current segment and the separator dictionary of the blob.
#[derive(Default)]
struct Positions {
    terms: HashMap<Box<str>, TermPositions>,
    separator_ids: HashMap<Box<str>, u32>,
    separators: Vec<Box<str>>,
    has_unknown: bool,
}

#[derive(Default)]
struct TermPositions {
    bytes: Vec<u8>,
    /// Row and ordinal of the last occurrence, to delta-encode the next one.
    last: Option<(u32, u32)>,
}

impl Positions {
    fn separator_id(&mut self, separator: &str) -> u32 {
        if let Some(&id) = self.separator_ids.get(separator) {
            return id;
        }
        if separator.len() > MAX_SEPARATOR_BYTES || self.separators.len() >= MAX_SEPARATORS {
            self.has_unknown = true;
            return SEPARATOR_UNKNOWN;
        }
        let id = SEPARATOR_FIRST_ID + self.separators.len() as u32;
        self.separators.push(separator.into());
        self.separator_ids.insert(separator.into(), id);
        id
    }

    fn separator_bytes(&self) -> usize {
        self.separators.iter().map(|s| 2 * s.len() + 48).sum()
    }

    /// Records the tokens of `row`, which are slices of `text` in text order,
    /// and returns the bytes charged.
    fn push(&mut self, text: &str, tokens: &[&str], row: u32) -> Result<usize> {
        let offset = |token: &str| token.as_ptr() as usize - text.as_ptr() as usize;
        let mut charged = 0;
        for (ordinal, token) in tokens.iter().enumerate() {
            let ordinal = u32_len(ordinal)?;
            if ordinal >= 1 << 31 {
                return Err(invalid("too many tokens in a row"));
            }
            let separator = match tokens.get(ordinal as usize + 1) {
                None => SEPARATOR_UNKNOWN,
                Some(next) => {
                    let end = offset(token) + token.len();
                    let start = offset(next);
                    if start < end {
                        SEPARATOR_OVERLAP
                    } else {
                        self.separator_id(&text[end..start])
                    }
                }
            };
            let entry = match self.terms.get_mut(*token) {
                Some(entry) => entry,
                None => {
                    charged += token.len() + TERM_ENTRY_BYTES;
                    self.terms.entry((*token).into()).or_default()
                }
            };
            let before = entry.bytes.len();
            match entry.last {
                Some((last_row, last_ordinal)) if last_row == row => {
                    write_varint(&mut entry.bytes, (ordinal - last_ordinal) << 1)
                }
                _ => write_varint(&mut entry.bytes, ordinal << 1 | 1),
            }
            write_varint(&mut entry.bytes, separator);
            entry.last = Some((row, ordinal));
            charged += entry.bytes.len() - before;
        }
        Ok(charged)
    }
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
            positions: None,
        }
    }

    /// Also records where each term occurs in its rows, for phrase lookups.
    pub fn with_positions(mut self) -> Self {
        self.positions = Some(Positions::default());
        self
    }

    pub fn memory_usage(&self) -> usize {
        self.charged
            + self.encoded.capacity()
            + self.directories.capacity()
            + self
                .positions
                .as_ref()
                .map_or(0, Positions::separator_bytes)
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
        let tokens = tokenize(text);
        let per_token = TERM_RESERVE_BYTES
            + if self.positions.is_some() {
                TERM_ENTRY_BYTES + POSITION_RESERVE_BYTES
            } else {
                0
            };
        let reserve = |tokens: &[&str]| tokens.iter().map(|t| t.len() + per_token).sum::<usize>();
        let mut reserved = reserve(&tokens);
        if reserved > self.budget {
            // Repeated tokens share one posting; dedup only here to keep the
            // common path cheap. Positions still count every occurrence.
            let mut distinct = tokens.clone();
            distinct.sort_unstable();
            distinct.dedup();
            reserved = reserve(&distinct)
                + if self.positions.is_some() {
                    (tokens.len() - distinct.len()) * POSITION_RESERVE_BYTES
                } else {
                    0
                };
            ensure!(
                reserved <= self.budget,
                RowOverBudgetSnafu {
                    bytes: reserved,
                    budget: self.budget,
                }
            );
        }
        if self.charged + reserved > self.budget {
            self.encode_segment()?;
        }
        let row = self.rows;
        if let Some(positions) = &mut self.positions {
            self.charged += positions.push(text, &tokens, row)?;
        }
        for token in tokens {
            if let Some(rows) = self.terms.get_mut(token) {
                let before = rows.serialized_size();
                rows.insert(row);
                self.charged = self.charged - before + rows.serialized_size();
            } else {
                let rows = RoaringBitmap::from_iter([row]);
                self.charged += token.len() + TERM_ENTRY_BYTES + rows.serialized_size();
                self.terms.insert(token.into(), rows);
            }
        }
        self.rows = self
            .rows
            .checked_add(1)
            .ok_or_else(|| invalid("row count exceeds u32"))?;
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
        self.encoded.push(if self.positions.is_some() {
            FORMAT_VERSION_POSITIONS
        } else {
            FORMAT_VERSION
        });
        self.encoded.extend_from_slice(&self.rows.to_le_bytes());
        self.encoded
            .push(match (self.case_sensitive, self.irregular) {
                (true, _) => MODE_SENSITIVE,
                (false, true) => MODE_LOWERED,
                (false, false) => MODE_LOWERED_REGULAR,
            });
        if let Some(positions) = &self.positions {
            self.encoded.push(u8::from(positions.has_unknown));
            self.encoded
                .extend_from_slice(&u32_len(positions.separators.len())?.to_le_bytes());
            for separator in &positions.separators {
                // At most MAX_SEPARATOR_BYTES.
                self.encoded.push(separator.len() as u8);
                self.encoded.extend_from_slice(separator.as_bytes());
            }
        }
        self.encoded.extend_from_slice(&self.directories);
        let footer = seal_frame(&mut self.encoded, start, self.base)?;
        self.encoded.extend_from_slice(&footer.to_le_bytes());
        Ok(self.encoded)
    }

    pub(super) fn encode_segment(&mut self) -> Result<()> {
        if self.terms.is_empty() {
            return Ok(());
        }
        let mut directory = MapBuilder::memory();
        let mut position_directory = MapBuilder::memory();
        let mut position_terms = self
            .positions
            .as_mut()
            .map(|p| std::mem::take(&mut p.terms));
        let mut block = Block {
            positions: position_terms.as_ref().map(|_| Vec::new()),
            ..Default::default()
        };
        let mut codec = zstd::bulk::Compressor::new(1).context(IoSnafu)?;
        let mut terms: Vec<_> = std::mem::take(&mut self.terms).into_iter().collect();
        terms.sort_unstable_by(|a, b| a.0.cmp(&b.0));
        for (term, rows) in terms {
            let positions = match &mut position_terms {
                Some(terms) => Some(
                    terms
                        .remove(&term)
                        .ok_or_else(|| invalid("term without positions"))?
                        .bytes,
                ),
                None => None,
            };
            if rows.len() >= DIRECT_MIN_ROWS {
                block.flush(&mut self.encoded, &mut directory, &mut codec, self.base)?;
                let start = self.encoded.len();
                rows.serialize_into(&mut self.encoded).context(IoSnafu)?;
                let address = seal_frame(&mut self.encoded, start, self.base)?;
                directory
                    .insert(term.as_bytes(), DIRECT | address)
                    .context(BuildNativeDirectorySnafu)?;
                if let Some(positions) = positions {
                    let address =
                        compress_frame(&mut self.encoded, &positions, &mut codec, self.base)?;
                    position_directory
                        .insert(term.as_bytes(), address)
                        .context(BuildNativeDirectorySnafu)?;
                }
            } else {
                block.push(term.as_bytes(), &rows, positions.as_deref())?;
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
        if position_terms.is_some() {
            let directory = position_directory
                .into_inner()
                .context(BuildNativeDirectorySnafu)?;
            self.directories
                .extend_from_slice(&u32_len(directory.len())?.to_le_bytes());
            self.directories.extend_from_slice(&directory);
        }
        self.charged = 0;
        Ok(())
    }
}

/// Terms with few rows, packed until the block reaches [`BLOCK_BYTES`].
#[derive(Default)]
struct Block {
    last_key: Vec<u8>,
    keys: Vec<u8>,
    postings: Vec<u8>,
    /// `None` unless the writer records positions.
    positions: Option<Vec<u8>>,
}

impl Block {
    fn push(&mut self, key: &[u8], rows: &RoaringBitmap, positions: Option<&[u8]>) -> Result<()> {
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
        if let (Some(block), Some(positions)) = (&mut self.positions, positions) {
            block.extend_from_slice(positions);
            write_varint(&mut self.keys, u32_len(positions.len())?);
        }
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
        let positions = match &self.positions {
            Some(positions) => Some(compress_frame(out, positions, codec, base)?),
            None => None,
        };
        let start = out.len();
        out.extend_from_slice(&postings.to_le_bytes());
        if let Some(positions) = positions {
            out.extend_from_slice(&positions.to_le_bytes());
        }
        out.extend_from_slice(&u32_len(self.keys.len())?.to_le_bytes());
        out.extend(codec.compress(&self.keys).context(IoSnafu)?);
        let header = seal_frame(out, start, base)?;
        directory
            .insert(&self.last_key, header)
            .context(BuildNativeDirectorySnafu)?;
        self.last_key.clear();
        self.keys.clear();
        self.postings.clear();
        if let Some(positions) = &mut self.positions {
            positions.clear();
        }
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
        return Err(invalid("frame too large"));
    }
    let start = out.len();
    out.extend_from_slice(&u32_len(raw.len())?.to_le_bytes());
    out.extend(codec.compress(raw).context(IoSnafu)?);
    seal_frame(out, start, base)
}
