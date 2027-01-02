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
use common_base::term_token::{has_whole_edge_tokens, tokenize};
use common_base::tokenizer::sloppy_phrase_matches;
use fst::{IntoStreamer, Map, Streamer};
use roaring::RoaringBitmap;
use snafu::ResultExt;

use crate::fulltext_index::error::{DecodeNativeDirectorySnafu, IoSnafu, JoinSnafu, Result};
use crate::fulltext_index::native::{
    DIRECT, FOOTER_ADDRESS_BYTES, FOOTER_READ_BYTES, FORMAT_VERSION, FORMAT_VERSION_POSITIONS,
    MAX_FRAME_BYTES, MODE_LOWERED, MODE_LOWERED_REGULAR, MODE_SENSITIVE, NO_PAIRS,
    SEPARATOR_FIRST_ID, SEPARATOR_OVERLAP, frame_content, frame_range, invalid, is_indexed_term,
    pair_key, read_u32, read_u64, read_varint, take,
};

/// Occurrences of the words of a phrase that checking its positions decodes
/// per candidate row at most. With more, scanning the text of the candidates
/// is cheaper. 64 is a rough bound, not tuned.
const MAX_WALK_PER_CANDIDATE: u64 = 64;

/// Position checks that may decode at most this many occurrences and run at
/// most this many searches run on the calling task; larger ones run on a
/// blocking thread so they don't hold an async worker.
const MAX_INLINE_WORK: u64 = 1 << 16;

/// Rows of a phrase from the postings of a registered tokenizer.
#[derive(Debug, PartialEq)]
pub enum PhraseRows {
    /// Exactly the rows that hold the phrase.
    Exact(RoaringBitmap),
    /// Rows that hold every token of the phrase, a superset of its rows.
    Superset(RoaringBitmap),
}

impl PhraseRows {
    pub fn into_rows(self) -> RoaringBitmap {
        match self {
            PhraseRows::Exact(rows) | PhraseRows::Superset(rows) => rows,
        }
    }
}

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
    /// Phrase checks give up beyond this many occurrences decoded per
    /// candidate row; see [`MAX_WALK_PER_CANDIDATE`]. A field so tests can
    /// change it.
    pub(crate) max_walk_per_candidate: u64,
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

/// A phrase split into the words and separators the index records.
/// Returns the words without repeats, and the index into them of each word.
fn distinct_slots<'p>(words: &[&'p str]) -> (Vec<&'p str>, Vec<usize>) {
    let mut distinct = Vec::with_capacity(words.len());
    let mut slot_of = HashMap::with_capacity(words.len());
    let slots = words
        .iter()
        .map(|&word| {
            *slot_of.entry(word).or_insert_with(|| {
                distinct.push(word);
                distinct.len() - 1
            })
        })
        .collect();
    (distinct, slots)
}

struct Phrase<'p> {
    words: Vec<&'p str>,
    /// The text between each two adjacent words, empty between the
    /// overlapping bigrams of a CJK run.
    gaps: Vec<&'p str>,
    /// The separator id of each of `gaps`, or `None` if one is missing from
    /// the dictionary but may still occur in a row.
    separators: Option<Vec<u32>>,
    /// The words without repeats, which share their postings and occurrences.
    distinct: Vec<&'p str>,
    /// The index into `distinct` of each word.
    slots: Vec<usize>,
    /// How many moves the words may be from consecutive ordinals; see
    /// [`sloppy_phrase_matches`]. Only phrases of a tokenizer have one.
    slop: u32,
}

enum Parsed<'p> {
    Phrase(Phrase<'p>),
    /// No row has one of the separators.
    NoRows,
    /// The index can't decide the phrase.
    Undecided,
}

impl<'p> Phrase<'p> {
    fn parse(phrase: &'p str, index: &PositionIndex) -> Result<Parsed<'p>> {
        if !has_whole_edge_tokens(phrase) {
            return Ok(Parsed::Undecided);
        }
        let words = tokenize(phrase);
        // No position or separator is recorded for an unindexed word, so even
        // an absent separator next to it proves nothing.
        if !words.iter().all(is_indexed_term) {
            return Ok(Parsed::Undecided);
        }
        let offset = |word: &str| word.as_ptr() as usize - phrase.as_ptr() as usize;
        let separator_ids = index
            .separator_ids()
            .ok_or_else(|| invalid("duplicate separator"))?;
        let mut gaps = Vec::with_capacity(words.len() - 1);
        let mut separators = Some(Vec::with_capacity(words.len() - 1));
        for pair in words.windows(2) {
            let (end, next) = (offset(pair[0]) + pair[0].len(), offset(pair[1]));
            let (gap, id) = if next < end {
                ("", Some(SEPARATOR_OVERLAP))
            } else {
                let gap = &phrase[end..next];
                match separator_ids.get(gap.as_bytes()) {
                    Some(&id) => (gap, Some(id)),
                    // A separator that was dropped may be one missing from the
                    // dictionary.
                    None if index.has_unknown => (gap, None),
                    None => return Ok(Parsed::NoRows),
                }
            };
            gaps.push(gap);
            match id {
                Some(id) => {
                    if let Some(separators) = &mut separators {
                        separators.push(id);
                    }
                }
                None => separators = None,
            }
        }
        let (distinct, slots) = distinct_slots(&words);
        Ok(Parsed::Phrase(Phrase {
            words,
            gaps,
            separators,
            distinct,
            slots,
            slop: 0,
        }))
    }
}

/// The candidate rows of a phrase, by how they are decided.
#[derive(Default)]
struct SegmentSplit {
    /// Rows that pair terms prove to have the phrase.
    found: RoaringBitmap,
    /// Candidate rows of each segment without the pair, which positions check.
    unchecked: Vec<(usize, RoaringBitmap)>,
    /// The word rows of those segments. Each has at least one occurrence.
    walk_rows: u64,
}

/// What checking the positions of a phrase may still do before it gives up.
#[derive(Clone, Copy)]
struct Budget {
    /// Occurrences to decode.
    walk_left: u64,
    /// Searches for the occurrences of the words after the first.
    searches_left: usize,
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
            max_walk_per_candidate: MAX_WALK_PER_CANDIDATE,
        })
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

    /// Returns the rows that contain a term starting with `prefix`, or `None`
    /// if the segments hold more than `max_terms` such terms together, or one
    /// of them holds NUL and may be a pair key. Terms that fail [`is_indexed_term`](super::is_indexed_term)
    /// are never found.
    pub async fn prefix(&self, prefix: &[u8], max_terms: usize) -> Result<Option<RoaringBitmap>> {
        let mut rows = RoaringBitmap::new();
        let mut terms = 0usize;
        for directory in &self.directories {
            let mut direct = Vec::new();
            let mut blocks = Vec::new();
            let mut stream = directory.range().ge(prefix).into_stream();
            while let Some((key, address)) = stream.next() {
                let past = !key.starts_with(prefix);
                if address & DIRECT == 0 {
                    // A block is keyed by its last term, so the first block
                    // past the prefix may still hold terms with it.
                    blocks.push(address);
                } else if !past {
                    if key.contains(&0) {
                        return Ok(None);
                    }
                    direct.push(address);
                }
                if past || direct.len() > max_terms {
                    break;
                }
            }
            terms += direct.len();
            if terms > max_terms {
                return Ok(None);
            }
            for address in direct {
                let frame = self.read_frame(address).await?;
                rows |= RoaringBitmap::deserialize_from(frame.as_ref()).context(IoSnafu)?;
            }
            for address in blocks {
                if !self
                    .prefix_in_block(address, prefix, max_terms, &mut terms, &mut rows)
                    .await?
                {
                    return Ok(None);
                }
            }
        }
        if rows.max().is_some_and(|row| row >= self.rows) {
            return Err(invalid("row id out of range"));
        }
        Ok(Some(rows))
    }

    /// Returns the rows that contain `phrase`, or `None` if the blob can't tell
    /// them apart from rows that only contain its words, or only by checking
    /// more positions than scanning those rows would take.
    ///
    /// `phrase` is matched the way `matches_term` matches it against the indexed
    /// text, so it must be lowercased if the terms were. Only phrases that pass
    /// [`has_whole_edge_tokens`] are decided; for others the caller has to check
    /// the rows of [`Self::find`] itself.
    pub async fn phrase(&self, phrase: &str) -> Result<Option<RoaringBitmap>> {
        let Some(index) = &self.positions else {
            return Ok(None);
        };
        let phrase = match Phrase::parse(phrase, index)? {
            Parsed::Phrase(phrase) => phrase,
            Parsed::NoRows => return Ok(Some(RoaringBitmap::new())),
            Parsed::Undecided => return Ok(None),
        };
        let (word_rows, candidates) = self.word_rows(&phrase).await?;
        // An absent word decides the phrase even next to an unknown separator.
        if candidates.is_empty() {
            return Ok(Some(candidates));
        }
        let Some(separators) = &phrase.separators else {
            return Ok(None);
        };
        if phrase.words.len() == 1 {
            return Ok(Some(candidates));
        }
        let split = self.split_by_pairs(index, &phrase, &word_rows).await?;
        let candidates: u64 = split.unchecked.iter().map(|(_, rows)| rows.len()).sum();
        let mut budget = Budget {
            walk_left: self.max_walk_per_candidate.saturating_mul(candidates),
            searches_left: 0,
        };
        if split.walk_rows > budget.walk_left {
            return Ok(None);
        }
        let mut found = split.found;
        for (segment, rows) in &split.unchecked {
            let matched = self
                .match_positions(
                    index,
                    &phrase,
                    Some(separators),
                    *segment,
                    rows,
                    &mut budget,
                )
                .await?;
            let Some(matched) = matched else {
                return Ok(None);
            };
            found |= matched;
        }
        Ok(Some(found))
    }

    /// Returns the rows whose terms hold `tokens` at consecutive ordinals, or
    /// within `slop` moves of them (see [`sloppy_phrase_matches`]), for a blob
    /// written with a registered tokenizer, which records positions and no
    /// pairs. Returns `None` if a token is one that lookups skip, such as
    /// a term too long to index or one with NUL, so its rows may be missing. When checking the positions would take more than scanning
    /// the candidate rows, returns the rows that hold every token instead.
    pub async fn token_phrase(&self, tokens: &[&str], slop: u32) -> Result<Option<PhraseRows>> {
        // `find` reads no term with NUL, which pair keys hold.
        if tokens
            .iter()
            .any(|token| !is_indexed_term(token) || token.contains('\0'))
        {
            return Ok(None);
        }
        match tokens {
            [] => return Ok(Some(PhraseRows::Exact(RoaringBitmap::new()))),
            [token] => return Ok(Some(PhraseRows::Exact(self.find(token).await?))),
            _ => {}
        }
        let Some(index) = &self.positions else {
            return Ok(None);
        };
        let (distinct, slots) = distinct_slots(tokens);
        let phrase = Phrase {
            words: tokens.to_vec(),
            gaps: Vec::new(),
            separators: None,
            distinct,
            slots,
            slop,
        };
        let (word_rows, with_all_words) = self.word_rows(&phrase).await?;
        if with_all_words.is_empty() {
            return Ok(Some(PhraseRows::Exact(with_all_words)));
        }
        let mut unchecked = Vec::new();
        let mut walk_rows = 0;
        for segment in 0..self.directories.len() {
            let mut rows = word_rows[0][segment].clone();
            for other in &word_rows[1..] {
                rows &= &other[segment];
            }
            if rows.is_empty() {
                continue;
            }
            walk_rows += word_rows
                .iter()
                .map(|rows| rows[segment].len())
                .sum::<u64>();
            unchecked.push((segment, rows));
        }
        let candidates: u64 = unchecked.iter().map(|(_, rows)| rows.len()).sum();
        let mut budget = Budget {
            walk_left: self.max_walk_per_candidate.saturating_mul(candidates),
            searches_left: 0,
        };
        if walk_rows > budget.walk_left {
            return Ok(Some(PhraseRows::Superset(with_all_words)));
        }
        let mut found = RoaringBitmap::new();
        for (segment, rows) in &unchecked {
            let Some(matched) = self
                .match_positions(index, &phrase, None, *segment, rows, &mut budget)
                .await?
            else {
                return Ok(Some(PhraseRows::Superset(with_all_words)));
            };
            found |= matched;
        }
        Ok(Some(PhraseRows::Exact(found)))
    }

    /// Returns the rows of each distinct word of `phrase` in each segment, and
    /// the rows that have all of them. Stops at the first word that leaves no
    /// such row.
    async fn word_rows(
        &self,
        phrase: &Phrase<'_>,
    ) -> Result<(Vec<Vec<RoaringBitmap>>, RoaringBitmap)> {
        let mut word_rows = Vec::with_capacity(phrase.distinct.len());
        let mut candidates = RoaringBitmap::new();
        for (i, word) in phrase.distinct.iter().enumerate() {
            let rows = self.rows_by_segment(word.as_bytes()).await?;
            let all = rows
                .iter()
                .fold(RoaringBitmap::new(), |all, rows| all | rows);
            candidates = if i == 0 { all } else { candidates & all };
            if candidates.is_empty() {
                break;
            }
            word_rows.push(rows);
        }
        Ok((word_rows, candidates))
    }

    /// Decides the rows of the segments that have the pair of a two-word
    /// phrase, and collects the candidate rows of the other segments, which
    /// positions have to check.
    async fn split_by_pairs(
        &self,
        index: &PositionIndex,
        phrase: &Phrase<'_>,
        word_rows: &[Vec<RoaringBitmap>],
    ) -> Result<SegmentSplit> {
        let mut split = SegmentSplit::default();
        let mut pair_rows = None;
        for (segment, bounds) in index.pairs.iter().enumerate() {
            let mut rows = word_rows[0][segment].clone();
            for other in &word_rows[1..] {
                rows &= &other[segment];
            }
            if rows.is_empty() {
                continue;
            }
            // The writer pairs ASCII words only.
            if let [first, second] = phrase.slots[..]
                && phrase.words.iter().all(|word| word.is_ascii())
                && bounds.has(&word_rows[first][segment], &word_rows[second][segment])
            {
                if pair_rows.is_none() {
                    pair_rows = Some(self.pair_rows(phrase, word_rows).await?);
                }
                split.found |= &pair_rows.as_ref().unwrap()[segment];
                continue;
            }
            split.unchecked.push((segment, rows));
            split.walk_rows += word_rows
                .iter()
                .map(|rows| rows[segment].len())
                .sum::<u64>();
        }
        Ok(split)
    }

    /// Returns the rows of each segment that have the two words of `phrase`
    /// next to each other, from their pair term or its complement. Only valid
    /// in the segments whose [`PairBounds`] have the words.
    async fn pair_rows(
        &self,
        phrase: &Phrase<'_>,
        word_rows: &[Vec<RoaringBitmap>],
    ) -> Result<Vec<RoaringBitmap>> {
        let (first, separator, second) = (phrase.words[0], phrase.gaps[0], phrase.words[1]);
        let first_rows = &word_rows[phrase.slots[0]];
        let second_rows = &word_rows[phrase.slots[1]];
        let key = pair_key(first, separator, second, false);
        let mut rows = self.rows_by_segment(key.as_bytes()).await?;
        let key = pair_key(first, separator, second, true);
        for posting in self.lookup(key.as_bytes(), false).await? {
            let s = posting.segment;
            rows[s] = (&first_rows[s] & &second_rows[s]) - posting.rows;
        }
        Ok(rows)
    }

    /// Returns the rows of `rows` of `segment` that have the words of
    /// `phrase` at consecutive ordinals, each but the last followed by its
    /// separator. The words' positions are decoded together, a row at a time.
    /// Returns `None` once `budget` runs out.
    async fn match_positions(
        &self,
        index: &PositionIndex,
        phrase: &Phrase<'_>,
        separators: Option<&[u32]>,
        segment: usize,
        rows: &RoaringBitmap,
        budget: &mut Budget,
    ) -> Result<Option<RoaringBitmap>> {
        let separator_end = SEPARATOR_FIRST_ID + index.separator_count;
        let mut postings = Vec::with_capacity(phrase.distinct.len());
        for word in &phrase.distinct {
            let posting = self
                .lookup_in(word.as_bytes(), true, |s| s == segment)
                .await?
                .pop()
                .ok_or_else(|| invalid("candidate row without positions"))?;
            postings.push(posting);
        }
        // Unused searches carry over from earlier segments.
        if budget.walk_left.max(budget.searches_left as u64) <= MAX_INLINE_WORK {
            return match_rows(
                &postings,
                separator_end,
                &phrase.slots,
                separators,
                phrase.slop,
                rows,
                budget,
            );
        }
        let (slots, slop, separators, rows) = (
            phrase.slots.clone(),
            phrase.slop,
            separators.map(<[u32]>::to_vec),
            rows.clone(),
        );
        let mut left = *budget;
        let (matched, left) = tokio::task::spawn_blocking(move || {
            let matched = match_rows(
                &postings,
                separator_end,
                &slots,
                separators.as_deref(),
                slop,
                &rows,
                &mut left,
            )?;
            Ok::<_, crate::fulltext_index::error::Error>((matched, left))
        })
        .await
        .context(JoinSnafu)??;
        *budget = left;
        Ok(matched)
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
                            let frame = decompress(&self.read_frame(address).await?)?;
                            if range.end > frame.len() {
                                return Err(invalid("positions out of range"));
                            }
                            // Copied: a slice would keep the whole block's
                            // positions alive for as long as the posting.
                            Some(Bytes::copy_from_slice(&frame[range]))
                        }
                        _ => None,
                    };
                    return Ok(Some((rows, positions)));
                }
            }
        }
        Ok(None)
    }

    /// Adds to `rows` the rows of the terms in the block at `header` that
    /// start with `prefix`, counting them in `terms`. Returns false, with
    /// `rows` partly updated, once `terms` exceeds `max_terms` or such a term
    /// holds NUL.
    async fn prefix_in_block(
        &self,
        header: u64,
        prefix: &[u8],
        max_terms: usize,
        terms: &mut usize,
        rows: &mut RoaringBitmap,
    ) -> Result<bool> {
        let header = self.read_frame(header).await?;
        let mut header = header.as_ref();
        let postings_address = read_u64(&mut header)?;
        if self.positions.is_some() {
            read_u64(&mut header)?;
        }
        let keys = decompress(header)?;
        let mut keys = keys.as_slice();
        let mut key = Vec::new();
        let mut start = 0usize;
        let mut postings = None;
        while !keys.is_empty() {
            let shared = read_varint(&mut keys)? as usize;
            let suffix = read_varint(&mut keys)? as usize;
            if shared > key.len() {
                return Err(invalid("shared prefix longer than the previous key"));
            }
            key.truncate(shared);
            key.extend_from_slice(take(&mut keys, suffix)?);
            let range = advance(&mut start, read_varint(&mut keys)?)?;
            if self.positions.is_some() {
                read_varint(&mut keys)?;
            }
            if !key.starts_with(prefix) {
                if key.as_slice() > prefix {
                    break;
                }
                continue;
            }
            *terms += 1;
            if *terms > max_terms || key.contains(&0) {
                return Ok(false);
            }
            if postings.is_none() {
                postings = Some(decompress(&self.read_frame(postings_address).await?)?);
            }
            let mut deltas = postings
                .as_deref()
                .and_then(|postings| postings.get(range))
                .ok_or_else(|| invalid("postings out of range"))?;
            let mut row = 0u32;
            while !deltas.is_empty() {
                row = row
                    .checked_add(read_varint(&mut deltas)?)
                    .ok_or_else(|| invalid("row id overflows"))?;
                rows.insert(row);
            }
        }
        Ok(true)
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

/// Returns the rows of `rows` where the words of a phrase, with `postings` of
/// its distinct words in one segment, are at consecutive ordinals, each but
/// the last followed by its separator, or within `slop` moves of them without
/// separators. Returns `None` once `budget` runs out.
fn match_rows(
    postings: &[SegmentPosting],
    separator_end: u32,
    slots: &[usize],
    separators: Option<&[u32]>,
    slop: u32,
    rows: &RoaringBitmap,
    budget: &mut Budget,
) -> Result<Option<RoaringBitmap>> {
    let mut cursors = postings
        .iter()
        .map(|posting| OccurrenceCursor::new(posting, separator_end))
        .collect::<Result<Vec<_>>>()?;
    let mut found = RoaringBitmap::new();
    for row in rows {
        for cursor in &mut cursors {
            if !cursor.advance_to(row, &mut budget.walk_left)? {
                return Ok(None);
            }
        }
        // With distinct words, a start's searches find occurrences of later
        // words that no other start finds, plus at most one miss, so they never
        // exceed the occurrences of the row. Twice that only stops repeated
        // words, whose searches per start grow with the phrase length. A sloppy
        // check spends the same allowance, one unit per binary search.
        budget.searches_left += 2 * cursors
            .iter()
            .map(|cursor| cursor.occurrences.len())
            .sum::<usize>();
        if slop > 0 {
            let ordinals: Vec<Vec<u32>> = cursors
                .iter()
                .map(|cursor| {
                    cursor
                        .occurrences
                        .iter()
                        .map(|&(ordinal, _)| ordinal)
                        .collect()
                })
                .collect();
            let ordinals: Vec<&[u32]> = ordinals.iter().map(Vec::as_slice).collect();
            match sloppy_phrase_matches(&ordinals, slots, slop, &mut budget.searches_left) {
                Some(true) => {
                    found.insert(row);
                }
                Some(false) => {}
                None => return Ok(None),
            }
            continue;
        }
        let at = |word: usize| cursors[slots[word]].occurrences.as_slice();
        match row_matches(at, separators, slots.len(), &mut budget.searches_left) {
            Some(true) => {
                found.insert(row);
            }
            Some(false) => {}
            None => return Ok(None),
        }
    }
    Ok(Some(found))
}

/// Decodes the `(ordinal, separator id)` occurrences of a term in one
/// segment, a row at a time in row order.
pub(crate) struct OccurrenceCursor<'a> {
    positions: &'a [u8],
    rows: roaring::bitmap::Iter<'a>,
    separator_end: u32,
    /// The entry read past the end of the last decoded row: the first of the
    /// next row.
    pending: Option<(u32, u32)>,
    /// The occurrences of the last row passed to [`Self::advance_to`], in
    /// ordinal order.
    pub(crate) occurrences: Vec<(u32, u32)>,
}

impl<'a> OccurrenceCursor<'a> {
    pub(crate) fn new(posting: &'a SegmentPosting, separator_end: u32) -> Result<Self> {
        Ok(Self {
            positions: posting
                .positions
                .as_deref()
                .ok_or_else(|| invalid("missing positions"))?,
            rows: posting.rows.iter(),
            separator_end,
            pending: None,
            occurrences: Vec::new(),
        })
    }

    /// Decodes the occurrences of `row`, a row of the posting after the
    /// previous one, walking past the rows before it. Returns `false` once that
    /// decodes more than `walk_left` occurrences.
    pub(crate) fn advance_to(&mut self, row: u32, walk_left: &mut u64) -> Result<bool> {
        loop {
            let (entry, mut separator) = self
                .next_entry()?
                .ok_or_else(|| invalid("candidate row without positions"))?;
            if entry & 1 == 0 {
                return Err(invalid("positions without a row"));
            }
            let current = self
                .rows
                .next()
                .ok_or_else(|| invalid("positions past the posting"))?;
            if current > row {
                return Err(invalid("candidate row without positions"));
            }
            let keep = current == row;
            self.occurrences.clear();
            let mut ordinal = entry >> 1;
            loop {
                let Some(left) = walk_left.checked_sub(1) else {
                    return Ok(false);
                };
                *walk_left = left;
                if keep {
                    self.occurrences.push((ordinal, separator));
                }
                match self.next_entry()? {
                    Some((entry, next_separator)) if entry & 1 == 0 => {
                        ordinal = ordinal
                            .checked_add(entry >> 1)
                            .filter(|_| entry >> 1 > 0)
                            .ok_or_else(|| invalid("positions out of order"))?;
                        separator = next_separator;
                    }
                    next => {
                        self.pending = next;
                        break;
                    }
                }
            }
            if keep {
                return Ok(true);
            }
        }
    }

    fn next_entry(&mut self) -> Result<Option<(u32, u32)>> {
        if let Some(entry) = self.pending.take() {
            return Ok(Some(entry));
        }
        if self.positions.is_empty() {
            return Ok(None);
        }
        let entry = read_varint(&mut self.positions)?;
        let separator = read_varint(&mut self.positions)?;
        if separator >= self.separator_end {
            return Err(invalid("separator id out of range"));
        }
        Ok(Some((entry, separator)))
    }
}

/// Whether a row with the occurrences `at` of each word of a phrase has the
/// words at consecutive ordinals, each but the last followed by its separator.
/// Returns `None` once `searches_left` runs out.
/// Without `separators`, words only have to be adjacent.
fn row_matches<'a>(
    at: impl Fn(usize) -> &'a [(u32, u32)],
    separators: Option<&[u32]>,
    words: usize,
    searches_left: &mut usize,
) -> Option<bool> {
    for &(start, separator) in at(0) {
        if separators.is_none_or(|separators| separator == separators[0])
            && follows(start, &at, separators, words, searches_left)?
        {
            return Some(true);
        }
    }
    Some(false)
}

/// Whether the `i`-th word of a phrase occurs `i` ordinals after `start` for
/// each word after the first, all but the last followed by its separator.
/// Returns `None` once `searches_left` runs out.
fn follows<'a>(
    start: u32,
    at: impl Fn(usize) -> &'a [(u32, u32)],
    separators: Option<&[u32]>,
    words: usize,
    searches_left: &mut usize,
) -> Option<bool> {
    for i in 1..words as u32 {
        let separator = separators.and_then(|separators| separators.get(i as usize));
        *searches_left = searches_left.checked_sub(1)?;
        let Some(ordinal) = start.checked_add(i) else {
            return Some(false);
        };
        let occurrences = at(i as usize);
        let Ok(found) = occurrences.binary_search_by_key(&ordinal, |&(ordinal, _)| ordinal) else {
            return Some(false);
        };
        if separator.is_some_and(|&separator| occurrences[found].1 != separator) {
            return Some(false);
        }
    }
    Some(true)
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
