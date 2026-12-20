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
/// Bytes charged for the positions state of a term besides its bytes.
const POSITION_ENTRY_BYTES: usize = 48;

/// Builds a native postings blob row by row.
///
/// Terms stay in memory until they reach the term budget; the writer then
/// encodes them as a new segment. Encoded frames can be taken out between rows
/// with [`Self::take_encoded`] so they do not stay in memory.
pub struct NativeIndexWriter {
    case_sensitive: bool,
    irregular: bool,
    pub(super) rows: u32,
    terms: Terms,
    charged: usize,
    budget: usize,
    /// Encoded frames not taken yet. They start at blob offset `base`.
    encoded: Vec<u8>,
    base: u64,
    directories: Vec<u8>,
}

/// In-memory terms of the current segment, with a map and a `push` loop per
/// mode: one shared loop slowed the writer without positions.
enum Terms {
    Rows(HashMap<Box<str>, RoaringBitmap>),
    Positioned(HashMap<Box<str>, Posting>, Separators),
}

impl Terms {
    fn is_empty(&self) -> bool {
        match self {
            Terms::Rows(terms) => terms.is_empty(),
            Terms::Positioned(terms, _) => terms.is_empty(),
        }
    }

    fn separators(&self) -> Option<&Separators> {
        match self {
            Terms::Rows(_) => None,
            Terms::Positioned(_, separators) => Some(separators),
        }
    }
}

struct Posting {
    rows: RoaringBitmap,
    positions: TermPositions,
}

#[derive(Default)]
struct TermPositions {
    bytes: Vec<u8>,
    /// Row and ordinal of the last occurrence, to delta-encode the next one.
    last: Option<(u32, u32)>,
}

impl TermPositions {
    /// Records an occurrence and returns the bytes it added.
    fn push(&mut self, row: u32, ordinal: u32, separator: u32) -> usize {
        let before = self.bytes.len();
        match self.last {
            Some((last_row, last_ordinal)) if last_row == row => {
                write_varint(&mut self.bytes, (ordinal - last_ordinal) << 1)
            }
            _ => write_varint(&mut self.bytes, ordinal << 1 | 1),
        }
        write_varint(&mut self.bytes, separator);
        self.last = Some((row, ordinal));
        self.bytes.len() - before
    }
}

/// The separator dictionary of a blob with positions.
#[derive(Default)]
struct Separators {
    ids: HashMap<Box<str>, u32>,
    list: Vec<Box<str>>,
    has_unknown: bool,
    memory: usize,
}

impl Separators {
    fn id(&mut self, separator: &str) -> u32 {
        if let Some(&id) = self.ids.get(separator) {
            return id;
        }
        if separator.len() > MAX_SEPARATOR_BYTES || self.list.len() >= MAX_SEPARATORS {
            self.has_unknown = true;
            return SEPARATOR_UNKNOWN;
        }
        let id = SEPARATOR_FIRST_ID + self.list.len() as u32;
        self.list.push(separator.into());
        self.ids.insert(separator.into(), id);
        self.memory += 2 * separator.len() + 48;
        id
    }

    /// Returns the separator id of the text after `tokens[i]`, where tokens
    /// are slices of `text` in text order.
    fn after(&mut self, text: &str, tokens: &[&str], i: usize) -> u32 {
        let Some(next) = tokens.get(i + 1) else {
            return SEPARATOR_UNKNOWN;
        };
        let offset = |token: &str| token.as_ptr() as usize - text.as_ptr() as usize;
        let end = offset(tokens[i]) + tokens[i].len();
        let start = offset(next);
        if start < end {
            SEPARATOR_OVERLAP
        } else {
            self.id(&text[end..start])
        }
    }
}

impl NativeIndexWriter {
    pub fn new(case_sensitive: bool, budget: usize) -> Self {
        Self {
            case_sensitive,
            irregular: false,
            rows: 0,
            terms: Terms::Rows(HashMap::new()),
            charged: 0,
            budget,
            encoded: Vec::new(),
            base: 0,
            directories: Vec::new(),
        }
    }

    /// Like [`Self::new`], and also records where each term occurs in its
    /// rows, for phrase lookups.
    pub fn with_positions(case_sensitive: bool, budget: usize) -> Self {
        Self {
            terms: Terms::Positioned(HashMap::new(), Separators::default()),
            ..Self::new(case_sensitive, budget)
        }
    }

    pub fn memory_usage(&self) -> usize {
        self.charged
            + self.encoded.capacity()
            + self.directories.capacity()
            + self.terms.separators().map_or(0, |s| s.memory)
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
        let positioned = matches!(self.terms, Terms::Positioned(..));
        let per_token = TERM_RESERVE_BYTES
            + if positioned {
                POSITION_ENTRY_BYTES + POSITION_RESERVE_BYTES
            } else {
                0
            };
        let reserve = |tokens: &[&str]| tokens.iter().map(|t| t.len() + per_token).sum::<usize>();
        let mut reserved = reserve(&tokens);
        if reserved > self.budget {
            // Repeated tokens share one posting; dedup only here to keep the
            // common path cheap.
            if positioned {
                // Positions need the tokens in order, and every occurrence
                // still adds to them.
                let mut distinct = tokens.clone();
                distinct.sort_unstable();
                distinct.dedup();
                reserved =
                    reserve(&distinct) + (tokens.len() - distinct.len()) * POSITION_RESERVE_BYTES;
            } else {
                tokens.sort_unstable();
                tokens.dedup();
                reserved = reserve(&tokens);
            }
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
        match &mut self.terms {
            Terms::Rows(terms) => {
                for token in tokens {
                    if let Some(rows) = terms.get_mut(token) {
                        let before = rows.serialized_size();
                        rows.insert(row);
                        self.charged = self.charged - before + rows.serialized_size();
                    } else {
                        let rows = RoaringBitmap::from_iter([row]);
                        self.charged += token.len() + TERM_ENTRY_BYTES + rows.serialized_size();
                        terms.insert(token.into(), rows);
                    }
                }
            }
            Terms::Positioned(terms, separators) => {
                if tokens.len() >= 1 << 31 {
                    return Err(invalid("too many tokens in a row"));
                }
                for (i, &token) in tokens.iter().enumerate() {
                    let posting = match terms.get_mut(token) {
                        Some(posting) => {
                            let before = posting.rows.serialized_size();
                            posting.rows.insert(row);
                            self.charged = self.charged - before + posting.rows.serialized_size();
                            posting
                        }
                        None => {
                            let rows = RoaringBitmap::from_iter([row]);
                            self.charged += token.len()
                                + TERM_ENTRY_BYTES
                                + POSITION_ENTRY_BYTES
                                + rows.serialized_size();
                            terms.entry(token.into()).or_insert(Posting {
                                rows,
                                positions: TermPositions::default(),
                            })
                        }
                    };
                    let separator = separators.after(text, &tokens, i);
                    self.charged += posting.positions.push(row, i as u32, separator);
                }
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
        self.encoded.push(if self.terms.separators().is_some() {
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
        if let Some(separators) = self.terms.separators() {
            self.encoded.push(u8::from(separators.has_unknown));
            self.encoded
                .extend_from_slice(&u32_len(separators.list.len())?.to_le_bytes());
            for separator in &separators.list {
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
        let with_positions = self.terms.separators().is_some();
        let mut position_directory = with_positions.then(MapBuilder::memory);
        let mut block = Block {
            positions: with_positions.then(Vec::new),
            ..Default::default()
        };
        let mut codec = zstd::bulk::Compressor::new(1).context(IoSnafu)?;
        let mut terms: Vec<_> = match &mut self.terms {
            Terms::Rows(terms) => std::mem::take(terms)
                .into_iter()
                .map(|(term, rows)| (term, rows, None))
                .collect(),
            Terms::Positioned(terms, _) => std::mem::take(terms)
                .into_iter()
                .map(|(term, posting)| (term, posting.rows, Some(posting.positions.bytes)))
                .collect(),
        };
        terms.sort_unstable_by(|a, b| a.0.cmp(&b.0));
        for (term, rows, positions) in terms {
            if rows.len() >= DIRECT_MIN_ROWS {
                block.flush(&mut self.encoded, &mut directory, &mut codec, self.base)?;
                let start = self.encoded.len();
                rows.serialize_into(&mut self.encoded).context(IoSnafu)?;
                let address = seal_frame(&mut self.encoded, start, self.base)?;
                directory
                    .insert(term.as_bytes(), DIRECT | address)
                    .context(BuildNativeDirectorySnafu)?;
                if let (Some(positions), Some(position_directory)) =
                    (positions, &mut position_directory)
                {
                    let address =
                        compress_frame(&mut self.encoded, &positions, &mut codec, self.base)?;
                    position_directory
                        .insert(term.as_bytes(), address)
                        .context(BuildNativeDirectorySnafu)?;
                }
            } else {
                block.push(term.as_bytes(), &rows, positions.as_deref())?;
                let positions_len = block.positions.as_ref().map_or(0, Vec::len);
                if block.keys.len() + block.postings.len() >= BLOCK_BYTES
                    || positions_len >= BLOCK_BYTES
                {
                    block.flush(&mut self.encoded, &mut directory, &mut codec, self.base)?;
                }
            }
        }
        block.flush(&mut self.encoded, &mut directory, &mut codec, self.base)?;
        let directory = directory.into_inner().context(BuildNativeDirectorySnafu)?;
        self.directories
            .extend_from_slice(&u32_len(directory.len())?.to_le_bytes());
        self.directories.extend_from_slice(&directory);
        if let Some(position_directory) = position_directory {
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
