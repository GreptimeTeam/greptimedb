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
use std::collections::hash_map::Entry;

use common_base::term_token::{has_irregular_lowercase, tokenize};
use common_base::tokenizer::TokenizerRef;
use fst::MapBuilder;
use roaring::RoaringBitmap;
use snafu::{ResultExt, ensure};

use crate::fulltext_index::error::{
    BuildNativeDirectorySnafu, IoSnafu, Result, RowOverBudgetSnafu,
};
use crate::fulltext_index::native::{
    BLOCK_BYTES, DIRECT, DIRECT_MIN_ROWS, FORMAT_VERSION, FORMAT_VERSION_POSITIONS,
    MAX_FRAME_BYTES, MAX_SEPARATOR_BYTES, MAX_SEPARATORS, MODE_LOWERED, MODE_LOWERED_REGULAR,
    MODE_SENSITIVE, NO_PAIRS, SEPARATOR_FIRST_ID, SEPARATOR_OVERLAP, SEPARATOR_UNKNOWN, invalid,
    is_indexed_term, pair_key, read_varint, seal_frame, too_large, u32_len, write_varint,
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
/// Bytes charged per row for its token count.
const ROW_TOKENS_BYTES: usize = 4;
/// Pairs need one word with at least the rows of the 16th most frequent ASCII
/// term of the segment.
const COMMON_TERMS: usize = 16;
/// Bytes charged for a pair besides its key and rows.
const PAIR_ENTRY_BYTES: usize = 96;
/// Rows each word of an indexed pair must have in the segment. Phrases of
/// rarer words have few candidate rows.
const PAIR_MIN_ROWS: u32 = 1024;

/// Builds a native postings blob row by row.
///
/// Terms stay in memory until they reach the term budget; the writer then
/// encodes them as a new segment. Encoded frames can be taken out between rows
/// with [`Self::take_encoded`] so they do not stay in memory.
pub struct NativeIndexWriter {
    /// Index terms as written instead of lowercased.
    case_sensitive: bool,
    /// Terms are the tokens of this registered tokenizer instead of the
    /// `matches_term` terms.
    tokenizer: Option<TokenizerRef>,
    /// Some row has a character whose lowercase changes token boundaries.
    irregular: bool,
    /// Rows pushed so far; the next row's id.
    pub(super) rows: u32,
    /// Terms of the current segment with their rows and, with positions,
    /// their occurrences.
    terms: Terms,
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
    /// Rank of the term whose row count a pair's word must reach; see
    /// [`COMMON_TERMS`]. A field so tests can change it.
    pub(super) common_terms: usize,
    /// Rows each word of a pair must have; see [`PAIR_MIN_ROWS`].
    pub(super) pair_min_rows: u32,
    /// Tokens of the rows rebuilt at once to find pairs; see [`REBUILD_TOKENS`].
    pub(super) rebuild_tokens: usize,
    /// Bytes the pairs of a segment and the rows rebuilt to find them may
    /// take; a segment whose pairs need more has none.
    pub(super) pair_budget: usize,
}

/// In-memory terms of the current segment. Each mode has its own map and
/// `push` loop, so rows without positions pay nothing for them.
enum Terms {
    Rows(HashMap<Box<str>, RoaringBitmap>),
    /// Also keeps the token count of each row of the segment.
    Positioned(HashMap<Box<str>, Posting>, Separators, Vec<u32>),
}

impl Terms {
    fn is_empty(&self) -> bool {
        match self {
            Terms::Rows(terms) => terms.is_empty(),
            Terms::Positioned(terms, ..) => terms.is_empty(),
        }
    }

    fn separators(&self) -> Option<&Separators> {
        match self {
            Terms::Rows(_) => None,
            Terms::Positioned(_, separators, _) => Some(separators),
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
    /// Id of each separator in `list`.
    ids: HashMap<Box<str>, u32>,
    /// Separators in id order, written into the footer.
    list: Vec<Box<str>>,
    /// Some separator was not listed because the dictionary was full or it was
    /// too long; it is recorded as [`SEPARATOR_UNKNOWN`].
    has_unknown: bool,
    /// Bytes charged for `ids` and `list`.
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
    fn after<T: AsRef<str>>(&mut self, text: &str, tokens: &[T], i: usize) -> u32 {
        let Some(next) = tokens.get(i + 1).map(AsRef::as_ref) else {
            return SEPARATOR_UNKNOWN;
        };
        let token = tokens[i].as_ref();
        let offset = |token: &str| token.as_ptr() as usize - text.as_ptr() as usize;
        let end = offset(token) + token.len();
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
            tokenizer: None,
            irregular: false,
            rows: 0,
            terms: Terms::Rows(HashMap::new()),
            charged: 0,
            budget,
            encoded: Vec::new(),
            base: 0,
            directories: Vec::new(),
            common_terms: COMMON_TERMS,
            pair_min_rows: PAIR_MIN_ROWS,
            rebuild_tokens: REBUILD_TOKENS,
            pair_budget: 0,
        }
    }

    /// Like [`Self::new`], and also records where each term occurs in its
    /// rows and indexes pairs of words, for phrase lookups.
    ///
    /// The pairs of a segment are found while its terms are still in memory,
    /// so half of `budget` goes to the terms and half to the pairs.
    pub fn with_positions(case_sensitive: bool, budget: usize) -> Self {
        let pair_budget = budget / 2;
        Self {
            terms: Terms::Positioned(HashMap::new(), Separators::default(), Vec::new()),
            pair_budget,
            ..Self::new(case_sensitive, budget - pair_budget)
        }
    }

    /// A writer with positions of the tokens of `tokenizer`. It indexes no
    /// pairs, so all of `budget` goes to the terms.
    pub fn with_tokenizer(tokenizer: TokenizerRef, budget: usize) -> Self {
        Self {
            tokenizer: Some(tokenizer),
            terms: Terms::Positioned(HashMap::new(), Separators::default(), Vec::new()),
            ..Self::new(false, budget)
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
    /// budget, or a token of a tokenizer can't be indexed; the writer must
    /// then be discarded, since the row is not indexed.
    pub fn push(&mut self, text: &str) -> Result<()> {
        if let Some(tokens) = self.tokenizer.as_ref().map(|t| t.tokens(text)) {
            // Every token of a tokenizer is a term, so a lookup that finds no
            // term also rules the rows out.
            if !tokens.iter().all(|token| is_indexed_term(token.as_ref())) {
                return Err(too_large("a token of the tokenizer is too long to index"));
            }
            // The phrases of a tokenizer don't read separators.
            return self.push_tokens(text, tokens, false);
        }
        let lowered;
        let text = if self.case_sensitive {
            text
        } else {
            self.irregular |= has_irregular_lowercase(text);
            lowered = text.to_lowercase();
            &lowered
        };
        self.push_tokens(text, tokenize(text), true)
    }

    /// With `record_separators`, `tokens` are slices of `text` in text order.
    fn push_tokens<T: AsRef<str> + Ord>(
        &mut self,
        text: &str,
        mut tokens: Vec<T>,
        record_separators: bool,
    ) -> Result<()> {
        let positioned = matches!(self.terms, Terms::Positioned(..));
        // Positions keep unindexed tokens so the ordinals of the others still
        // count every token of the row.
        if !positioned {
            tokens.retain(|token| is_indexed_term(token.as_ref()));
        }
        let per_token = TERM_RESERVE_BYTES
            + if positioned {
                POSITION_ENTRY_BYTES + POSITION_RESERVE_BYTES
            } else {
                0
            };
        let reserve = |tokens: &[T]| {
            tokens
                .iter()
                .filter(|t| is_indexed_term(t.as_ref()))
                .map(|t| t.as_ref().len() + per_token)
                .sum::<usize>()
        };
        let reserved = reserve(&tokens);
        if self.charged + reserved > self.budget {
            // Repeated tokens share one posting; dedup only before a flush to
            // keep the common path cheap.
            let reserved = if positioned {
                // Positions need the tokens in order, and every occurrence
                // still adds to them. Sorting indexes takes a quarter of the
                // memory of a copy of the tokens.
                if tokens.len() >= 1 << 31 {
                    return Err(too_large("too many tokens in a row"));
                }
                let mut order: Vec<u32> = (0..tokens.len() as u32)
                    .filter(|&i| is_indexed_term(tokens[i as usize].as_ref()))
                    .collect();
                let occurrences = order.len();
                order.sort_unstable_by_key(|&i| &tokens[i as usize]);
                order.dedup_by_key(|i| &tokens[*i as usize]);
                order
                    .iter()
                    .map(|&i| tokens[i as usize].as_ref().len() + per_token)
                    .sum::<usize>()
                    + (occurrences - order.len()) * POSITION_RESERVE_BYTES
            } else {
                tokens.sort_unstable();
                tokens.dedup();
                reserve(&tokens)
            };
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
        match &mut self.terms {
            Terms::Rows(terms) => {
                for token in &tokens {
                    let token = token.as_ref();
                    if let Some(rows) = terms.get_mut(token) {
                        self.charged += push_row(rows, row);
                    } else {
                        let rows = RoaringBitmap::from_iter([row]);
                        self.charged += token.len() + TERM_ENTRY_BYTES + rows.serialized_size();
                        terms.insert(token.into(), rows);
                    }
                }
            }
            Terms::Positioned(terms, separators, row_tokens) => {
                for (i, token) in tokens.iter().enumerate() {
                    let token = token.as_ref();
                    if !is_indexed_term(token) {
                        continue;
                    }
                    let posting = match terms.get_mut(token) {
                        Some(posting) => {
                            self.charged += push_row(&mut posting.rows, row);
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
                    let separator = if record_separators {
                        separators.after(text, &tokens, i)
                    } else {
                        SEPARATOR_UNKNOWN
                    };
                    self.charged += posting.positions.push(row, i as u32, separator);
                }
                row_tokens.push(tokens.len() as u32);
                self.charged += ROW_TOKENS_BYTES;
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

    /// Encodes the buffered terms as one segment: posting frames go to
    /// `encoded`, and the segment's FST directory goes to `directories`.
    pub(super) fn encode_segment(&mut self) -> Result<()> {
        if self.terms.is_empty() {
            // Rows since the last segment have no tokens.
            if let Terms::Positioned(_, _, row_tokens) = &mut self.terms {
                row_tokens.clear();
            }
            self.charged = 0;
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
        let mut pair_bounds = None;
        let mut terms: Vec<_> = match &mut self.terms {
            Terms::Rows(terms) => std::mem::take(terms)
                .into_iter()
                .map(|(term, rows)| (term, rows, None))
                .collect(),
            Terms::Positioned(terms, separators, row_tokens) => {
                let mut terms: Vec<_> = std::mem::take(terms)
                    .into_iter()
                    .map(|(term, posting)| (term, posting.rows, Some(posting.positions.bytes)))
                    .collect();
                let row_tokens = std::mem::take(row_tokens);
                let first_row = self.rows - row_tokens.len() as u32;
                let pairs = PairBuilder {
                    terms: &terms,
                    separators: &separators.list,
                    row_tokens: &row_tokens,
                    first_row,
                    pair_rows: self.pair_min_rows,
                    rebuild_tokens: self.rebuild_tokens,
                    budget: self.pair_budget,
                };
                let common_rows = pairs.common_rows(self.common_terms);
                match pairs.build(common_rows)? {
                    Some(pairs) => {
                        terms.extend(pairs.into_iter().map(|(key, rows)| (key, rows, None)));
                        pair_bounds = Some((common_rows, self.pair_min_rows));
                    }
                    None => pair_bounds = Some((NO_PAIRS, self.pair_min_rows)),
                }
                terms
            }
        };
        // The FST takes keys in sorted order.
        terms.sort_unstable_by(|a, b| a.0.cmp(&b.0));
        for (term, rows, positions) in terms {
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
                // Rare terms share a block, keyed by the block's last term.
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
        if let Some((common_rows, pair_rows)) = pair_bounds {
            self.directories
                .extend_from_slice(&common_rows.to_le_bytes());
            self.directories.extend_from_slice(&pair_rows.to_le_bytes());
        }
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
    /// Encoded occurrences of each term, in term order; `None` unless the
    /// writer records positions.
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
        if let Some(block) = &mut self.positions {
            // Pair terms have no positions.
            let positions = positions.unwrap_or_default();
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

/// Adds `row`, which no row in `rows` exceeds, and returns how much the
/// serialized size of `rows` grows.
fn push_row(rows: &mut RoaringBitmap, row: u32) -> usize {
    // Rows arrive in increasing order, so only the last container of the
    // bitmap grows. Its serialized size is 8 bytes plus 2 per row up to 4096
    // rows, after which it is a fixed-size bitmap.
    let container_rows = rows.range_cardinality(row & !0xFFFF..);
    if !rows.push(row) {
        return 0;
    }
    match container_rows {
        0 => 10,
        1..4096 => 2,
        _ => 0,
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

/// Tokens of the rows rebuilt at once to find pairs, at most.
const REBUILD_TOKENS: usize = 1 << 20;
/// Bytes of the rebuild buffers per token: its term, its separator, and an
/// offset for at most one row.
const REBUILD_BYTES_PER_TOKEN: usize = size_of::<u32>() + size_of::<u16>() + size_of::<usize>();

/// The positions of a term not rebuilt yet.
struct Cursor<'a> {
    term: u32,
    positions: &'a [u8],
    rows: std::iter::Peekable<roaring::bitmap::Iter<'a>>,
}

/// The key and rows of a pair term.
type PairTerm = (Box<str>, RoaringBitmap);

/// A term of a segment with its rows and, if recorded, positions.
type SegmentTerm = (Box<str>, RoaringBitmap, Option<Vec<u8>>);

/// Finds the word pairs of a segment from the positions of its terms.
struct PairBuilder<'a> {
    terms: &'a [SegmentTerm],
    separators: &'a [Box<str>],
    /// Token count of each row of the segment, which starts at `first_row`.
    row_tokens: &'a [u32],
    first_row: u32,
    pair_rows: u32,
    rebuild_tokens: usize,
    budget: usize,
}

impl PairBuilder<'_> {
    fn separator(&self, id: u16) -> &str {
        &self.separators[(u32::from(id) - SEPARATOR_FIRST_ID) as usize]
    }

    /// Whether pairs may have this term. Only pairs of ASCII words are indexed.
    fn pairs_term(&self, term: &str, rows: &RoaringBitmap) -> bool {
        rows.len() >= u64::from(self.pair_rows) && term.is_ascii()
    }

    /// Returns the rows a word needs to be one of the `common_terms` most
    /// frequent ASCII words, at least `pair_rows`.
    fn common_rows(&self, common_terms: usize) -> u32 {
        let mut frequent: Vec<u64> = self
            .terms
            .iter()
            .filter(|(term, rows, _)| self.pairs_term(term, rows))
            .map(|(_, rows, _)| rows.len())
            .collect();
        let Some(nth) = common_terms
            .checked_sub(1)
            .filter(|&nth| nth < frequent.len())
        else {
            return self.pair_rows;
        };
        let (_, &mut kth, _) = frequent.select_nth_unstable_by(nth, |a, b| b.cmp(a));
        // A segment has at most u32::MAX rows.
        kth as u32
    }

    /// Returns the pair terms of the adjacent tokens whose ASCII words both
    /// have `pair_rows` rows, one of them `common_rows`, with a dictionary
    /// separator between them. Each pair keeps whichever of its rows and their
    /// complement has fewer rows. Returns `None` if the pairs exceed the
    /// budget.
    fn build(&self, common_rows: u32) -> Result<Option<Vec<PairTerm>>> {
        let rows_of: Vec<u64> = self.terms.iter().map(|(_, rows, _)| rows.len()).collect();
        let common_rows = u64::from(common_rows);
        if !self
            .terms
            .iter()
            .any(|(term, rows, _)| self.pairs_term(term, rows) && rows.len() >= common_rows)
        {
            return Ok(Some(Vec::new()));
        }
        let mut cursors: Vec<_> = self
            .terms
            .iter()
            .enumerate()
            .filter(|(_, (term, rows, _))| self.pairs_term(term, rows))
            .map(|(term, (_, rows, positions))| Cursor {
                term: term as u32,
                positions: positions.as_deref().unwrap_or_default(),
                rows: rows.iter().peekable(),
            })
            .collect();
        let mut pairs: HashMap<(u32, u16, u32), RoaringBitmap, ahash::RandomState> =
            HashMap::default();
        // Rows of each pair in a chunk, collected as a list: pushing ascending
        // rows into a bitmap container scans it for its maximum each time.
        let mut chunk_pairs: HashMap<(u32, u16, u32), Vec<u32>, ahash::RandomState> =
            HashMap::default();
        // The term and following separator of every token of a chunk of whole
        // rows, or NONE for terms that are in no pair. Chunks bound this
        // memory, which is charged with the pairs.
        const NONE: u32 = u32::MAX;
        let mut term_at = Vec::new();
        let mut separator_at = Vec::new();
        let mut offsets = Vec::new();
        let mut charged = 0usize;
        // A quarter of the budget sizes the chunks; the buffers keep the
        // capacity of the largest one.
        let rebuild_tokens = self
            .rebuild_tokens
            .min(self.budget / 4 / REBUILD_BYTES_PER_TOKEN)
            .max(1);
        let (mut max_tokens, mut max_offsets) = (0usize, 0usize);
        let mut start = 0;
        while start < self.row_tokens.len() {
            offsets.clear();
            offsets.push(0usize);
            let mut end = start;
            // Rows without tokens still take an offset, so rows are bounded too.
            while end < self.row_tokens.len() {
                let tokens = offsets.last().unwrap() + self.row_tokens[end] as usize;
                if end > start && (tokens > rebuild_tokens || end - start >= rebuild_tokens) {
                    break;
                }
                offsets.push(tokens);
                end += 1;
            }
            let tokens = *offsets.last().unwrap();
            max_tokens = max_tokens.max(tokens);
            max_offsets = max_offsets.max(offsets.len());
            let buffers = max_tokens * (size_of::<u32>() + size_of::<u16>())
                + max_offsets * size_of::<usize>();
            if charged + buffers > self.budget {
                return Ok(None);
            }
            term_at.clear();
            term_at.resize(tokens, NONE);
            separator_at.clear();
            separator_at.resize(tokens, 0u16);
            let row_index = |row: u32| (row - self.first_row) as usize;
            for cursor in &mut cursors {
                let mut row = None;
                let mut ordinal = 0usize;
                while !cursor.positions.is_empty() {
                    let mut positions = cursor.positions;
                    let entry = read_varint(&mut positions)?;
                    if entry & 1 == 1 {
                        let index = cursor
                            .rows
                            .peek()
                            .map(|&row| row_index(row))
                            .ok_or_else(|| invalid("positions past the posting"))?;
                        if index >= end {
                            break;
                        }
                        if index < start {
                            return Err(invalid("positions out of order"));
                        }
                        cursor.rows.next();
                        row = Some(offsets[index - start]..offsets[index - start + 1]);
                        ordinal = (entry >> 1) as usize;
                    } else {
                        ordinal += (entry >> 1) as usize;
                    }
                    let separator = read_varint(&mut positions)?;
                    cursor.positions = positions;
                    let row = row
                        .as_ref()
                        .ok_or_else(|| invalid("positions without a row"))?;
                    let slot = row.start + ordinal;
                    if slot >= row.end {
                        return Err(invalid("ordinal past the row"));
                    }
                    term_at[slot] = cursor.term;
                    // Separator ids are below 1 << 16 (see MAX_SEPARATORS).
                    separator_at[slot] = separator as u16;
                }
            }
            for (index, window) in offsets.windows(2).enumerate() {
                let row = self.first_row + (start + index) as u32;
                for slot in window[0]..window[1].saturating_sub(1) {
                    let (first, second) = (term_at[slot], term_at[slot + 1]);
                    let separator = separator_at[slot];
                    if first == NONE
                        || second == NONE
                        || u32::from(separator) < SEPARATOR_FIRST_ID
                        || rows_of[first as usize].max(rows_of[second as usize]) < common_rows
                    {
                        continue;
                    }
                    let pair = (first, separator, second);
                    let rows = match chunk_pairs.entry(pair) {
                        Entry::Occupied(entry) => entry.into_mut(),
                        Entry::Vacant(entry) => {
                            if !pairs.contains_key(&pair) {
                                charged += PAIR_ENTRY_BYTES
                                    + self.terms[first as usize].0.len()
                                    + self.separator(separator).len()
                                    + self.terms[second as usize].0.len();
                            }
                            entry.insert(Vec::new())
                        }
                    };
                    if rows.last() != Some(&row) {
                        rows.push(row);
                        // A row costs at most 4 bytes in a bitmap.
                        charged += 4;
                        if charged + buffers > self.budget {
                            return Ok(None);
                        }
                    }
                }
            }
            for (pair, rows) in chunk_pairs.drain() {
                *pairs.entry(pair).or_default() |= RoaringBitmap::from_sorted_iter(rows)
                    .map_err(|_| invalid("pair rows out of order"))?;
            }
            start = end;
        }
        let pairs = pairs
            .into_iter()
            .map(|((first, separator, second), rows)| {
                let separator = self.separator(separator);
                let (first, second) = (&self.terms[first as usize], &self.terms[second as usize]);
                let both = &first.1 & &second.1;
                let complement = both.len() - rows.len() < rows.len();
                let key = pair_key(&first.0, separator, &second.0, complement);
                let rows = if complement { both - rows } else { rows };
                Ok((key.into_boxed_str(), rows))
            })
            .collect::<Result<_>>()?;
        Ok(Some(pairs))
    }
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
        let Terms::Rows(terms) = &writer.terms else {
            unreachable!()
        };
        let expected: usize = terms
            .iter()
            .map(|(term, rows)| term.len() + TERM_ENTRY_BYTES + rows.serialized_size())
            .sum();
        assert_eq!(writer.charged, expected);
    }

    #[test]
    fn repeated_tokens_do_not_flush_segments() {
        // Each row reserves just under the term budget before dedup.
        for (mut writer, copies) in [
            (NativeIndexWriter::new(false, MIN_TERM_BUDGET), 10_810),
            (
                NativeIndexWriter::with_positions(false, MIN_TERM_BUDGET),
                3_426,
            ),
        ] {
            let row = "a ".repeat(copies);
            for _ in 0..3 {
                writer.push(&row).unwrap();
            }
            assert!(writer.directories.is_empty());
        }
    }
}
