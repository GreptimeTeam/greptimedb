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
    SEPARATOR_FIRST_ID, frame_content, frame_range, invalid, pair_key, read_u32, read_u64,
    read_varint, take,
};

/// Rows of the words of a phrase that positions are checked against per
/// candidate row at most. Checking walks every occurrence of the words, so
/// with rarer candidates scanning their text is cheaper. 64 is a rough bound,
/// not tuned: 16 and 64 measured the same on the phrase benchmark.
const MAX_WALK_ROWS_PER_CANDIDATE: u64 = 64;

/// Looks up terms in a native postings blob.
pub struct NativeIndexReader<'a, R> {
    source: &'a R,
    /// End of the frames that addresses may point into.
    frames_end: u64,
    rows: u32,
    case_sensitive: bool,
    regular: bool,
    pub(super) directories: Vec<Map<Bytes>>,
    /// `None` for blobs written without positions.
    pub(super) positions: Option<PositionIndex>,
    pub(super) max_walk_rows_per_candidate: u64,
}

pub(super) struct PositionIndex {
    /// Positions FST of each segment, aligned with `directories`.
    pub(super) directories: Vec<Map<Bytes>>,
    pub(super) separator_ids: HashMap<Bytes, u32>,
    has_unknown: bool,
    /// Which word pairs each segment has, aligned with `directories`.
    pairs: Vec<PairBounds>,
}

/// A segment has the pairs of words with at least `pair_rows` rows each and
/// `common_rows` for one of them.
struct PairBounds {
    common_rows: u32,
    pair_rows: u32,
}

impl PairBounds {
    /// Whether the segment has the pair of words in `first` and `second` rows.
    fn has(&self, first: u64, second: u64) -> bool {
        self.common_rows != NO_PAIRS
            && first.min(second) >= u64::from(self.pair_rows)
            && first.max(second) >= u64::from(self.common_rows)
    }
}

/// Rows of a term in one segment, deserialized only when needed.
enum LazyRows {
    Rows(RoaringBitmap),
    /// A serialized DIRECT bitmap.
    Serialized(Bytes),
}

impl LazyRows {
    fn len(&mut self) -> Result<u64> {
        if let Self::Serialized(bytes) = self {
            if let Some(len) = serialized_len(bytes) {
                return Ok(len);
            }
            *self = Self::Rows(deserialize_rows(bytes)?);
        }
        let Self::Rows(rows) = self else {
            unreachable!()
        };
        Ok(rows.len())
    }

    fn into_rows(self) -> Result<RoaringBitmap> {
        match self {
            Self::Rows(rows) => Ok(rows),
            Self::Serialized(bytes) => deserialize_rows(&bytes),
        }
    }
}

/// Returns the address in `directory` that may hold `term`: its DIRECT
/// bitmap, or the only block that can hold it.
fn locate(directory: &Map<Bytes>, term: &[u8]) -> Option<u64> {
    // A block is keyed by its last term, so the first key at or after `term`
    // names the only frame that can hold it.
    let mut stream = directory.range().ge(term).into_stream();
    let (key, address) = stream.next()?;
    (address & DIRECT == 0 || key == term).then_some(address)
}

fn deserialize_rows(bytes: &[u8]) -> Result<RoaringBitmap> {
    RoaringBitmap::deserialize_from(bytes).context(IoSnafu)
}

/// Returns the cardinality of a serialized roaring bitmap from its container
/// descriptions, or `None` for a layout other than the one without run
/// containers that `RoaringBitmap::serialize_into` writes.
fn serialized_len(bytes: &[u8]) -> Option<u64> {
    const SERIAL_COOKIE_NO_RUNCONTAINER: u32 = 12346;
    let mut bytes = bytes;
    if read_u32(&mut bytes).ok()? != SERIAL_COOKIE_NO_RUNCONTAINER {
        return None;
    }
    let containers = read_u32(&mut bytes).ok()? as usize;
    let descriptions = bytes.get(..containers.checked_mul(4)?)?;
    // Each description is a key and the cardinality minus one, u16 LE each.
    Some(
        descriptions
            .as_chunks::<4>()
            .0
            .iter()
            .map(|d| u64::from(u16::from_le_bytes([d[2], d[3]])) + 1)
            .sum(),
    )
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
            let mut separator_ids = HashMap::new();
            for id in (0..count).map(|i| i.checked_add(SEPARATOR_FIRST_ID)) {
                let id = id.ok_or_else(|| invalid("too many separators"))?;
                let len = take(&mut content, 1)?[0] as usize;
                let separator = footer.slice_ref(take(&mut content, len)?);
                if separator_ids.insert(separator, id).is_some() {
                    return Err(invalid("duplicate separator"));
                }
            }
            positions = Some(PositionIndex {
                directories: Vec::new(),
                separator_ids,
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

    /// Whether terms were indexed without lowercasing.
    pub fn case_sensitive(&self) -> bool {
        self.case_sensitive
    }

    /// Whether the terms were lowercased and no row has a character whose
    /// lowercase changes token boundaries (see `has_irregular_lowercase`). Then
    /// every token of a row, lowercased, is an indexed term of that row.
    pub fn lowercase_keeps_tokens(&self) -> bool {
        self.regular
    }

    /// Returns the rows that contain `term` as a token.
    pub async fn find(&self, term: impl AsRef<[u8]>) -> Result<RoaringBitmap> {
        let mut rows = RoaringBitmap::new();
        for posting in self.lookup(term.as_ref(), false).await? {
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
        let mut separators = Vec::with_capacity(words.len() - 1);
        let mut pair_keys = Vec::with_capacity(words.len() - 1);
        for pair in words.windows(2) {
            let start = pair[0].as_ptr() as usize - phrase.as_ptr() as usize + pair[0].len();
            let end = pair[1].as_ptr() as usize - phrase.as_ptr() as usize;
            match index.separator_ids.get(&phrase.as_bytes()[start..end]) {
                Some(&id) => {
                    separators.push(id);
                    pair_keys.push((pair[0], &phrase[start..end], pair[1]));
                }
                // A separator that was dropped may be this one.
                None if index.has_unknown => return Ok(None),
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
        let mut lazy_rows = Vec::with_capacity(distinct.len());
        for word in &distinct {
            let rows = self.lazy_rows_by_segment(word.as_bytes()).await?;
            if rows.iter().all(Option::is_none) {
                return Ok(Some(RoaringBitmap::new()));
            }
            lazy_rows.push(rows);
        }
        if words.len() > 1 && self.walk_exceeds_bound(&mut lazy_rows, &slots, &index.pairs)? {
            return Ok(None);
        }
        let mut word_rows = Vec::with_capacity(distinct.len());
        let mut candidates = RoaringBitmap::new();
        for (i, lazy) in lazy_rows.into_iter().enumerate() {
            let rows = lazy
                .into_iter()
                .map(|rows| match rows {
                    Some(rows) => {
                        let rows = rows.into_rows()?;
                        if rows.max().is_some_and(|row| row >= self.rows) {
                            return Err(invalid("row id out of range"));
                        }
                        Ok(rows)
                    }
                    None => Ok(RoaringBitmap::new()),
                })
                .collect::<Result<Vec<_>>>()?;
            let all = rows
                .iter()
                .fold(RoaringBitmap::new(), |all, rows| all | rows);
            candidates = if i == 0 { all } else { candidates & all };
            if candidates.is_empty() {
                return Ok(Some(candidates));
            }
            word_rows.push(rows);
        }
        if words.len() == 1 {
            return Ok(Some(candidates));
        }

        // A segment that has the pair of a two-word phrase decides it. Other
        // segments are checked by positions unless that walks more than
        // `max_walk_rows_per_candidate` word rows per row with all the words.
        let pair = (words.len() == 2).then(|| pair_keys[0]);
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
                if bounds.has(first_rows[segment].len(), second_rows[segment].len()) {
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

        let separator_end = SEPARATOR_FIRST_ID + index.separator_ids.len() as u32;
        let mut occurrences_of = Vec::with_capacity(distinct.len());
        for word in &distinct {
            let postings = self
                .lookup_in(word.as_bytes(), true, |segment| {
                    unchecked_segments.contains(&segment)
                })
                .await?;
            occurrences_of.push(occurrences(&postings, &unchecked, separator_end)?);
        }
        for (k, row) in unchecked.iter().enumerate() {
            let at = |word: usize| occurrences_of[slots[word]].row(k);
            let matched = at(0).iter().any(|&(start, separator)| {
                separator == separators[0]
                    && (1..words.len()).all(|i| {
                        let Some(ordinal) = start.checked_add(i as u32) else {
                            return false;
                        };
                        at(i)
                            .binary_search_by_key(&ordinal, |&(ordinal, _)| ordinal)
                            .is_ok_and(|found| {
                                i + 1 == words.len() || at(i)[found].1 == separators[i]
                            })
                    })
            });
            if matched {
                found.insert(row);
            }
        }
        Ok(Some(found))
    }

    /// Whether checking positions surely walks more than
    /// `max_walk_rows_per_candidate` word rows per row with all the words,
    /// from the word row counts alone: a segment has at most as many such
    /// rows as its rarest word. Segments that have the pair of a two-word
    /// phrase are left out, as the pair decides them.
    fn walk_exceeds_bound(
        &self,
        word_rows: &mut [Vec<Option<LazyRows>>],
        slots: &[usize],
        pairs: &[PairBounds],
    ) -> Result<bool> {
        let mut walk_rows = 0u64;
        let mut rarest_rows = 0u64;
        for (segment, bounds) in pairs.iter().enumerate() {
            let lens = word_rows
                .iter_mut()
                .map(|rows| rows[segment].as_mut().map_or(Ok(0), LazyRows::len))
                .collect::<Result<Vec<_>>>()?;
            let rarest = lens.iter().copied().min().unwrap_or(0);
            if rarest == 0 || (slots.len() == 2 && bounds.has(lens[slots[0]], lens[slots[1]])) {
                continue;
            }
            walk_rows += lens.iter().sum::<u64>();
            rarest_rows += rarest;
        }
        Ok(rarest_rows > 0
            && walk_rows > self.max_walk_rows_per_candidate.saturating_mul(rarest_rows))
    }

    /// Returns the rows of `term` in each segment, empty where it is absent.
    async fn rows_by_segment(&self, term: &[u8]) -> Result<Vec<RoaringBitmap>> {
        let mut rows = vec![RoaringBitmap::new(); self.directories.len()];
        for posting in self.lookup(term, false).await? {
            rows[posting.segment] = posting.rows;
        }
        Ok(rows)
    }

    /// Like [`Self::rows_by_segment`], keeping DIRECT bitmaps serialized.
    async fn lazy_rows_by_segment(&self, term: &[u8]) -> Result<Vec<Option<LazyRows>>> {
        let mut rows = Vec::with_capacity(self.directories.len());
        for directory in &self.directories {
            rows.push(match locate(directory, term) {
                Some(address) if address & DIRECT != 0 => {
                    Some(LazyRows::Serialized(self.read_frame(address).await?))
                }
                Some(address) => self
                    .find_in_block(address, term, false)
                    .await?
                    .map(|(rows, _)| LazyRows::Rows(rows)),
                None => None,
            });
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
            let Some(address) = locate(directory, term) else {
                continue;
            };
            let posting = if address & DIRECT != 0 {
                let rows = deserialize_rows(&self.read_frame(address).await?)?;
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn serialized_len_reads_container_descriptions() {
        let sparse: RoaringBitmap = (0..5000u32).step_by(7).collect();
        // Over 4096 rows in a container makes it a bitmap container.
        let dense: RoaringBitmap = (0..70_000u32).collect();
        let spread: RoaringBitmap = (0..10u32).map(|i| i * 100_000).collect();
        for rows in [RoaringBitmap::new(), sparse, dense, spread] {
            let mut bytes = Vec::new();
            rows.serialize_into(&mut bytes).unwrap();
            assert_eq!(serialized_len(&bytes), Some(rows.len()));
            if !rows.is_empty() {
                // Cut inside the container descriptions.
                assert_eq!(serialized_len(&bytes[..9]), None);
            }
        }
    }
}
