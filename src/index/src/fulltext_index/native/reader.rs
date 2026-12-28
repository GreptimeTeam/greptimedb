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

use std::cmp::Ordering;
use std::collections::HashMap;
use std::ops::Range;
use std::sync::OnceLock;

use bytes::Bytes;
use common_base::range_read::RangeReader;
use common_base::term_token::tokenize;
use fst::{IntoStreamer, Map, Streamer};
use roaring::RoaringBitmap;
use snafu::ResultExt;

use crate::fulltext_index::error::{DecodeNativeDirectorySnafu, IoSnafu, Result};
use crate::fulltext_index::native::{
    DIRECT, FOOTER_ADDRESS_BYTES, FOOTER_READ_BYTES, FORMAT_VERSION, FORMAT_VERSION_POSITIONS,
    MAX_FRAME_BYTES, MODE_LOWERED, MODE_LOWERED_REGULAR, MODE_SENSITIVE, NO_PAIRS,
    SEPARATOR_FIRST_ID, frame_content, frame_range, invalid, is_indexed_term, pair_key, read_u32,
    read_u64, read_varint, take,
};

/// Rows of the words of a phrase that positions are checked against per
/// candidate row at most. Checking walks every occurrence of the words, so
/// with rarer candidates scanning their text is cheaper. 64 is a rough bound,
/// not tuned.
const MAX_WALK_ROWS_PER_CANDIDATE: u64 = 64;

/// Looks up terms in a native postings blob.
pub struct NativeIndexReader<'a, R> {
    /// The blob.
    source: &'a R,
    /// End of the frames that addresses may point into.
    frames_end: u64,
    /// Row count of the SST; every row id in a posting is below it.
    rows: u32,
    /// Terms were indexed as written, without lowercasing.
    case_sensitive: bool,
    /// Terms were lowercased and no row has a character whose lowercase changes
    /// token boundaries.
    regular: bool,
    /// Term directory of each segment, in write order.
    pub(super) directories: Vec<Map<Bytes>>,
    /// `None` for blobs written without positions.
    pub(super) positions: Option<PositionIndex>,
    /// Phrase checks give up beyond this many word rows walked per candidate
    /// row; see [`MAX_WALK_ROWS_PER_CANDIDATE`]. A field so tests can change it.
    pub(super) max_walk_rows_per_candidate: u64,
}

pub(super) struct PositionIndex {
    /// Positions FST of each segment, aligned with `directories`.
    pub(super) directories: Vec<Map<Bytes>>,
    /// The separator dictionary, parsed by the first phrase that needs it.
    separators: Bytes,
    /// Number of entries in `separators`.
    separator_count: u32,
    /// Id of each separator, built on first use; `None` if one is listed twice.
    separator_ids: OnceLock<Option<HashMap<Bytes, u32>>>,
    /// Some occurrence has a separator missing from the dictionary.
    has_unknown: bool,
    /// Which word pairs each segment has, aligned with `directories`.
    pairs: Vec<PairBounds>,
}

impl PositionIndex {
    /// Returns the id of each separator, or `None` if one is listed twice.
    pub(super) fn separator_ids(&self) -> Option<&HashMap<Bytes, u32>> {
        self.separator_ids
            .get_or_init(|| {
                let mut content = self.separators.as_ref();
                let mut ids = HashMap::with_capacity(self.separator_count as usize);
                for id in SEPARATOR_FIRST_ID.. {
                    let Some((&len, rest)) = content.split_first() else {
                        break;
                    };
                    let (separator, rest) = rest.split_at(len as usize);
                    content = rest;
                    if ids
                        .insert(self.separators.slice_ref(separator), id)
                        .is_some()
                    {
                        return None;
                    }
                }
                Some(ids)
            })
            .as_ref()
    }
}

/// A segment has the pairs of words with at least `pair_rows` rows each and
/// `common_rows` for one of them.
struct PairBounds {
    common_rows: u32,
    pair_rows: u32,
}

impl PairBounds {
    fn has(&self, first: &RoaringBitmap, second: &RoaringBitmap) -> bool {
        let (first, second) = (first.len(), second.len());
        self.common_rows != NO_PAIRS
            && first.min(second) >= u64::from(self.pair_rows)
            && first.max(second) >= u64::from(self.common_rows)
    }
}

/// Rows of a term in one segment, and their positions if the blob has them.
pub(super) struct SegmentPosting {
    segment: usize,
    pub(super) rows: RoaringBitmap,
    positions: Option<Bytes>,
}

impl<'a, R: RangeReader> NativeIndexReader<'a, R> {
    /// Opens a blob written for `rows` rows. A blob for any other row count
    /// belongs to different data and is rejected.
    pub async fn open(source: &'a R, rows: usize) -> Result<Self> {
        let size = source.metadata().await.context(IoSnafu)?.content_length;
        if size < FOOTER_ADDRESS_BYTES {
            return Err(invalid("blob too small"));
        }
        let tail_start = size.saturating_sub(FOOTER_READ_BYTES);
        let tail = source.read(tail_start..size).await.context(IoSnafu)?;
        if tail.len() as u64 != size - tail_start {
            return Err(invalid("short read"));
        }
        let address = read_u64(&mut &tail[tail.len() - FOOTER_ADDRESS_BYTES as usize..])?;
        let frames_end = size - FOOTER_ADDRESS_BYTES;
        let range = frame_range(address, frames_end)?;
        if range.end != frames_end || address & DIRECT != 0 {
            return Err(invalid("footer address out of range"));
        }
        let footer = if range.start >= tail_start {
            tail.slice((range.start - tail_start) as usize..(frames_end - tail_start) as usize)
        } else {
            read_exact(source, range.clone()).await?
        };
        let mut content = frame_content(&footer)?;
        let with_positions = match take(&mut content, 1)?[0] {
            FORMAT_VERSION => false,
            FORMAT_VERSION_POSITIONS => true,
            _ => return Err(invalid("unknown format version")),
        };
        let written_rows = read_u32(&mut content)?;
        if written_rows as usize != rows {
            return Err(invalid("row count mismatch"));
        }
        let (case_sensitive, regular) = match take(&mut content, 1)?[0] {
            MODE_LOWERED => (false, false),
            MODE_SENSITIVE => (true, false),
            MODE_LOWERED_REGULAR => (false, true),
            _ => return Err(invalid("unknown mode")),
        };
        let mut positions = None;
        if with_positions {
            let has_unknown = match take(&mut content, 1)?[0] {
                0 => false,
                1 => true,
                _ => return Err(invalid("unknown separator flag")),
            };
            let count = read_u32(&mut content)?;
            if count.checked_add(SEPARATOR_FIRST_ID).is_none() {
                return Err(invalid("too many separators"));
            }
            let start = content;
            for _ in 0..count {
                let len = take(&mut content, 1)?[0] as usize;
                take(&mut content, len)?;
            }
            let separators = footer.slice_ref(&start[..start.len() - content.len()]);
            positions = Some(PositionIndex {
                directories: Vec::new(),
                separators,
                separator_count: count,
                separator_ids: OnceLock::new(),
                has_unknown,
                pairs: Vec::new(),
            });
        }
        let read_fst = |content: &mut &[u8]| -> Result<Map<Bytes>> {
            let len = read_u32(content)? as usize;
            let bytes = take(content, len)?;
            Map::new(footer.slice_ref(bytes)).context(DecodeNativeDirectorySnafu)
        };
        let mut directories = Vec::new();
        while !content.is_empty() {
            directories.push(read_fst(&mut content)?);
            if let Some(positions) = &mut positions {
                positions.directories.push(read_fst(&mut content)?);
                positions.pairs.push(PairBounds {
                    common_rows: read_u32(&mut content)?,
                    pair_rows: read_u32(&mut content)?,
                });
            }
        }
        Ok(Self {
            source,
            frames_end: range.start,
            rows: written_rows,
            case_sensitive,
            regular,
            directories,
            positions,
            max_walk_rows_per_candidate: MAX_WALK_ROWS_PER_CANDIDATE,
        })
    }

    /// Whether the blob records positions, without which no phrase is decided.
    pub fn has_positions(&self) -> bool {
        self.positions.is_some()
    }

    /// Whether terms were indexed without lowercasing.
    pub fn case_sensitive(&self) -> bool {
        self.case_sensitive
    }

    /// Whether the terms were lowercased and no row has a character whose
    /// lowercase changes token boundaries (see `has_irregular_lowercase`). Then
    /// every token of a row, lowercased, is a term of that row, indexed unless
    /// it fails [`is_indexed_term`](super::is_indexed_term).
    pub fn lowercase_keeps_tokens(&self) -> bool {
        self.regular
    }

    /// Returns the rows that contain `term` as a token. A term that fails
    /// [`is_indexed_term`](super::is_indexed_term) is never found.
    pub async fn find(&self, term: impl AsRef<[u8]>) -> Result<RoaringBitmap> {
        let term = term.as_ref();
        let mut rows = RoaringBitmap::new();
        // Pair keys share the term FST and hold NUL, which no token does.
        if term.contains(&0) {
            return Ok(rows);
        }
        for posting in self.lookup(term, false).await? {
            rows |= posting.rows;
        }
        Ok(rows)
    }

    /// Returns the rows that contain `phrase`, or `None` if the blob can't tell
    /// them apart from rows that only contain its words, or only by checking
    /// more positions than scanning those rows would take.
    ///
    /// `phrase` is matched the way `matches_term` matches it against the indexed
    /// text, so it must be lowercased if the terms were. Only ASCII phrases that
    /// start and end with an alphanumeric are decided; for others the caller has
    /// to check the rows of [`Self::find`] itself.
    pub async fn phrase(&self, phrase: &str) -> Result<Option<RoaringBitmap>> {
        let Some(index) = &self.positions else {
            return Ok(None);
        };
        let alphanumeric = |c: Option<u8>| c.is_some_and(|c| c.is_ascii_alphanumeric());
        if !phrase.is_ascii()
            || !alphanumeric(phrase.bytes().next())
            || !alphanumeric(phrase.bytes().last())
        {
            return Ok(None);
        }
        let words = tokenize(phrase);
        // No position or separator is recorded for an unindexed word, so even
        // an absent separator next to it proves nothing.
        if !words.iter().all(is_indexed_term) {
            return Ok(None);
        }
        let separator_ids = index
            .separator_ids()
            .ok_or_else(|| invalid("duplicate separator"))?;
        let mut separators = Vec::with_capacity(words.len() - 1);
        // A separator that was dropped may be one missing from the dictionary,
        // which leaves the phrase undecided unless a word is absent.
        let mut unknown_separator = false;
        for pair in words.windows(2) {
            let start = pair[0].as_ptr() as usize - phrase.as_ptr() as usize + pair[0].len();
            let end = pair[1].as_ptr() as usize - phrase.as_ptr() as usize;
            match separator_ids.get(&phrase.as_bytes()[start..end]) {
                Some(&id) => separators.push(id),
                None if index.has_unknown => unknown_separator = true,
                // No row has this separator.
                None => return Ok(Some(RoaringBitmap::new())),
            }
        }

        // Repeated words share their postings and occurrences.
        let mut distinct = Vec::with_capacity(words.len());
        let mut slot_of = HashMap::with_capacity(words.len());
        let slots: Vec<usize> = words
            .iter()
            .map(|&word| {
                *slot_of.entry(word).or_insert_with(|| {
                    distinct.push(word);
                    distinct.len() - 1
                })
            })
            .collect();
        let mut word_rows = Vec::with_capacity(distinct.len());
        let mut candidates = RoaringBitmap::new();
        for (i, word) in distinct.iter().enumerate() {
            let rows = self.rows_by_segment(word.as_bytes()).await?;
            let all = rows
                .iter()
                .fold(RoaringBitmap::new(), |all, rows| all | rows);
            candidates = if i == 0 { all } else { candidates & all };
            if candidates.is_empty() {
                return Ok(Some(candidates));
            }
            word_rows.push(rows);
        }
        if unknown_separator {
            return Ok(None);
        }
        if words.len() == 1 {
            return Ok(Some(candidates));
        }

        // A segment that has the pair of a two-word phrase decides it. Other
        // segments are checked by positions unless that walks more than
        // `max_walk_rows_per_candidate` word rows per row with all the words.
        let pair = (words.len() == 2).then(|| {
            let start = words[0].as_ptr() as usize - phrase.as_ptr() as usize + words[0].len();
            let end = words[1].as_ptr() as usize - phrase.as_ptr() as usize;
            (words[0], &phrase[start..end], words[1])
        });
        let mut pair_rows: Option<Vec<RoaringBitmap>> = None;
        let mut found = RoaringBitmap::new();
        let mut unchecked = RoaringBitmap::new();
        let mut unchecked_segments = Vec::new();
        let mut walk_rows = 0;
        for (segment, bounds) in index.pairs.iter().enumerate() {
            let mut rows = word_rows[0][segment].clone();
            for other in &word_rows[1..] {
                rows &= &other[segment];
            }
            if rows.is_empty() {
                continue;
            }
            if let Some((first, separator, second)) = pair {
                let (first_rows, second_rows) = (&word_rows[slots[0]], &word_rows[slots[1]]);
                if bounds.has(&first_rows[segment], &second_rows[segment]) {
                    if pair_rows.is_none() {
                        let key = pair_key(first, separator, second, false);
                        let mut rows = self.rows_by_segment(key.as_bytes()).await?;
                        let key = pair_key(first, separator, second, true);
                        for posting in self.lookup(key.as_bytes(), false).await? {
                            let s = posting.segment;
                            rows[s] = (&first_rows[s] & &second_rows[s]) - posting.rows;
                        }
                        pair_rows = Some(rows);
                    }
                    found |= &pair_rows.as_ref().unwrap()[segment];
                    continue;
                }
            }
            unchecked |= rows;
            unchecked_segments.push(segment);
            walk_rows += word_rows
                .iter()
                .map(|rows| rows[segment].len())
                .sum::<u64>();
        }
        if unchecked.is_empty() {
            return Ok(Some(found));
        }
        if walk_rows
            > self
                .max_walk_rows_per_candidate
                .saturating_mul(unchecked.len())
        {
            return Ok(None);
        }

        let separator_end = SEPARATOR_FIRST_ID + index.separator_count;
        let mut occurrences_of = Vec::with_capacity(distinct.len());
        for word in &distinct {
            let postings = self
                .lookup_in(word.as_bytes(), true, |segment| {
                    unchecked_segments.contains(&segment)
                })
                .await?;
            occurrences_of.push(occurrences(&postings, &unchecked, separator_end)?);
        }
        // With distinct words, a start's searches find occurrences of later
        // words that no other start finds, plus at most one miss, so they
        // never exceed the occurrences read. Twice that only stops repeated
        // words, whose searches per start grow with the phrase length.
        let mut searches_left = 2 * occurrences_of
            .iter()
            .map(|occurrences| occurrences.entries.len())
            .sum::<usize>();
        for (k, row) in unchecked.iter().enumerate() {
            let at = |word: usize| occurrences_of[slots[word]].row(k);
            let mut matched = false;
            for &(start, separator) in at(0) {
                if separator != separators[0] {
                    continue;
                }
                matched = true;
                for i in 1..words.len() {
                    if searches_left == 0 {
                        return Ok(None);
                    }
                    searches_left -= 1;
                    let next = start.checked_add(i as u32).and_then(|ordinal| {
                        at(i)
                            .binary_search_by_key(&ordinal, |&(ordinal, _)| ordinal)
                            .ok()
                    });
                    if !next.is_some_and(|found| {
                        i + 1 == words.len() || separators.get(i) == Some(&at(i)[found].1)
                    }) {
                        matched = false;
                        break;
                    }
                }
                if matched {
                    break;
                }
            }
            if matched {
                found.insert(row);
            }
        }
        Ok(Some(found))
    }

    /// Returns the rows of `term` in each segment, empty where it is absent.
    async fn rows_by_segment(&self, term: &[u8]) -> Result<Vec<RoaringBitmap>> {
        let mut rows = vec![RoaringBitmap::new(); self.directories.len()];
        for posting in self.lookup(term, false).await? {
            rows[posting.segment] = posting.rows;
        }
        Ok(rows)
    }

    /// Returns the postings of `term` in each segment that has it, with their
    /// positions if `with_positions`.
    pub(super) async fn lookup(
        &self,
        term: &[u8],
        with_positions: bool,
    ) -> Result<Vec<SegmentPosting>> {
        self.lookup_in(term, with_positions, |_| true).await
    }

    /// Like [`Self::lookup`], in the segments `segments` accepts.
    async fn lookup_in(
        &self,
        term: &[u8],
        with_positions: bool,
        segments: impl Fn(usize) -> bool,
    ) -> Result<Vec<SegmentPosting>> {
        let positions = self.positions.as_ref().filter(|_| with_positions);
        let mut postings = Vec::new();
        for (segment, directory) in self.directories.iter().enumerate() {
            if !segments(segment) {
                continue;
            }
            // A block is keyed by its last term, so the first key at or after
            // `term` names the only frame that can hold it.
            let mut stream = directory.range().ge(term).into_stream();
            let Some((key, address)) = stream.next() else {
                continue;
            };
            let posting = if address & DIRECT != 0 {
                if key != term {
                    continue;
                }
                let frame = self.read_frame(address).await?;
                let rows = RoaringBitmap::deserialize_from(frame.as_ref()).context(IoSnafu)?;
                let positions = match positions {
                    Some(index) => {
                        let address = index.directories[segment]
                            .get(term)
                            .ok_or_else(|| invalid("missing positions"))?;
                        Some(decompress(&self.read_frame(address).await?)?.into())
                    }
                    None => None,
                };
                SegmentPosting {
                    segment,
                    rows,
                    positions,
                }
            } else {
                match self
                    .find_in_block(address, term, positions.is_some())
                    .await?
                {
                    Some((rows, positions)) => SegmentPosting {
                        segment,
                        rows,
                        positions,
                    },
                    None => continue,
                }
            };
            if posting.rows.max().is_some_and(|row| row >= self.rows) {
                return Err(invalid("row id out of range"));
            }
            postings.push(posting);
        }
        Ok(postings)
    }

    async fn find_in_block(
        &self,
        header: u64,
        term: &[u8],
        with_positions: bool,
    ) -> Result<Option<(RoaringBitmap, Option<Bytes>)>> {
        let header = self.read_frame(header).await?;
        let mut header = header.as_ref();
        let postings = read_u64(&mut header)?;
        let positions = match self.positions {
            Some(_) => Some(read_u64(&mut header)?),
            None => None,
        };
        let keys = decompress(header)?;
        let mut keys = keys.as_slice();
        let mut key = Vec::new();
        let mut start = 0usize;
        let mut positions_start = 0usize;
        while !keys.is_empty() {
            let shared = read_varint(&mut keys)? as usize;
            let suffix = read_varint(&mut keys)? as usize;
            if shared > key.len() {
                return Err(invalid("shared prefix longer than the previous key"));
            }
            key.truncate(shared);
            key.extend_from_slice(take(&mut keys, suffix)?);
            let range = advance(&mut start, read_varint(&mut keys)?)?;
            let positions_range = match positions {
                Some(_) => Some(advance(&mut positions_start, read_varint(&mut keys)?)?),
                None => None,
            };
            match key.as_slice().cmp(term) {
                Ordering::Less => {}
                Ordering::Greater => return Ok(None),
                Ordering::Equal => {
                    let postings = decompress(&self.read_frame(postings).await?)?;
                    let mut deltas = postings
                        .get(range)
                        .ok_or_else(|| invalid("postings out of range"))?;
                    let mut rows = RoaringBitmap::new();
                    let mut row = 0u32;
                    while !deltas.is_empty() {
                        row = row
                            .checked_add(read_varint(&mut deltas)?)
                            .ok_or_else(|| invalid("row id overflows"))?;
                        rows.insert(row);
                    }
                    let positions = match (positions, positions_range) {
                        (Some(address), Some(range)) if with_positions => {
                            let frame = Bytes::from(decompress(&self.read_frame(address).await?)?);
                            if range.end > frame.len() {
                                return Err(invalid("positions out of range"));
                            }
                            Some(frame.slice(range))
                        }
                        _ => None,
                    };
                    return Ok(Some((rows, positions)));
                }
            }
        }
        Ok(None)
    }

    /// Reads and verifies a frame, returning its content.
    async fn read_frame(&self, address: u64) -> Result<Bytes> {
        let frame = read_exact(self.source, frame_range(address, self.frames_end)?).await?;
        let len = frame_content(&frame)?.len();
        Ok(frame.slice(..len))
    }
}

async fn read_exact(source: &impl RangeReader, range: std::ops::Range<u64>) -> Result<Bytes> {
    let len = range.end - range.start;
    let bytes = source.read(range).await.context(IoSnafu)?;
    if bytes.len() as u64 != len {
        return Err(invalid("short read"));
    }
    Ok(bytes)
}

/// Returns the range of the next `len` bytes after `start`, and moves `start`
/// past them.
fn advance(start: &mut usize, len: u32) -> Result<Range<usize>> {
    let end = start
        .checked_add(len as usize)
        .ok_or_else(|| invalid("offset overflows"))?;
    let range = *start..end;
    *start = end;
    Ok(range)
}

/// The `(ordinal, separator id)` occurrences of a term in each candidate row,
/// in ordinal order.
pub(super) struct Occurrences {
    ends: Vec<usize>,
    entries: Vec<(u32, u32)>,
}

impl Occurrences {
    /// Returns the occurrences in the `k`-th candidate row.
    pub(super) fn row(&self, k: usize) -> &[(u32, u32)] {
        let start = k.checked_sub(1).map_or(0, |prev| self.ends[prev]);
        &self.entries[start..self.ends[k]]
    }
}

/// Decodes the occurrences of a term in each row of `rows`, which must all be
/// rows of `postings`. Other rows are walked without being kept.
pub(super) fn occurrences(
    postings: &[SegmentPosting],
    rows: &RoaringBitmap,
    separator_end: u32,
) -> Result<Occurrences> {
    let mut found = Occurrences {
        ends: Vec::with_capacity(rows.len() as usize),
        entries: Vec::new(),
    };
    // Both the candidates and the posting rows ascend, segment after segment.
    let mut wanted = rows.iter().peekable();
    for posting in postings {
        let mut positions = posting
            .positions
            .as_deref()
            .ok_or_else(|| invalid("missing positions"))?;
        let mut posting_rows = posting.rows.iter();
        let mut in_row = false;
        let mut keep = false;
        let mut ordinal = 0u32;
        while !positions.is_empty() {
            let entry = read_varint(&mut positions)?;
            let separator = read_varint(&mut positions)?;
            if entry & 1 == 1 {
                if keep {
                    found.ends.push(found.entries.len());
                }
                let row = posting_rows
                    .next()
                    .ok_or_else(|| invalid("positions past the posting"))?;
                keep = wanted.next_if_eq(&row).is_some();
                in_row = true;
                ordinal = entry >> 1;
            } else {
                if !in_row {
                    return Err(invalid("positions without a row"));
                }
                ordinal = ordinal
                    .checked_add(entry >> 1)
                    .filter(|_| entry >> 1 > 0)
                    .ok_or_else(|| invalid("positions out of order"))?;
            }
            if separator >= separator_end {
                return Err(invalid("separator id out of range"));
            }
            if keep {
                found.entries.push((ordinal, separator));
            }
        }
        if keep {
            found.ends.push(found.entries.len());
        }
        if posting_rows.next().is_some() {
            return Err(invalid("posting rows without positions"));
        }
    }
    if wanted.next().is_some() {
        return Err(invalid("candidate row without positions"));
    }
    Ok(found)
}

fn decompress(mut frame: &[u8]) -> Result<Vec<u8>> {
    let len = read_u32(&mut frame)? as usize;
    if len > MAX_FRAME_BYTES {
        return Err(invalid("frame too large"));
    }
    let raw = zstd::bulk::decompress(frame, len).context(IoSnafu)?;
    if raw.len() != len {
        return Err(invalid("decompressed length mismatch"));
    }
    Ok(raw)
}
