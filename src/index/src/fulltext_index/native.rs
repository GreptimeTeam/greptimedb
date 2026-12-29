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

//! Term postings for fulltext columns.
//!
//! A blob is a sequence of checksummed frames followed by a footer frame and the
//! 8-byte address of the footer:
//!
//! ```text
//! [frame]* [footer frame] [footer address: u64 LE]
//! frame   = content, crc32(content): u32 LE
//! address = offset: bits 0..32 | frame length incl. crc: bits 32..63 | DIRECT: bit 63
//! ```
//!
//! A frame holds at most [`MAX_FRAME_BYTES`] of content and ends within
//! `u32::MAX`.
//!
//! ```text
//! footer     = version: u8, rows: u32 LE, mode: u8, [separators], segment*
//! segment    = len: u32 LE, fst, [len: u32 LE, positions fst,
//!              common rows: u32 LE, pair rows: u32 LE]
//! separators = has unknown: u8, count: u32 LE, (len: u8, separator)*
//! ```
//!
//! Version 1 has no positions; version 2 adds the bracketed parts and the
//! positions described below.
//!
//! Each FST is the directory of one segment. The writer starts a new segment
//! whenever its in-memory terms reach the term budget, so a term can appear in
//! several segments and a lookup unions them.
//!
//! Tokens longer than [`MAX_TERM_BYTES`] are not indexed, so a lookup of such a
//! term finds nothing even in rows that contain it.
//!
//! A directory value is either a DIRECT address of a serialized roaring bitmap
//! (terms in at least [`DIRECT_MIN_ROWS`] rows), or the address of a block
//! header keyed by the block's last term:
//!
//! ```text
//! block header = postings address: u64 LE, [positions address: u64 LE],
//!                keys length: u32 LE, zstd(keys)
//! keys         = (shared prefix: varint, suffix length: varint, suffix,
//!                 postings length: varint, [positions length: varint])*
//! postings     = raw length: u32 LE, zstd(row id deltas as varints)
//! ```
//!
//! Positions of a term list, row by row in posting order, every occurrence of
//! the term as `(ordinal << 1 | first in row): varint, separator id: varint`.
//! The ordinal counts the tokens of the row, unindexed ones included; the first
//! occurrence in a row stores it as is, later ones as the delta from the
//! previous occurrence. The separator id names the text between the token and
//! the next one:
//! [`SEPARATOR_OVERLAP`] for overlapping Han bigrams, [`SEPARATOR_UNKNOWN`] for
//! the last token of a row and for text longer than [`MAX_SEPARATOR_BYTES`] or
//! beyond the dictionary, otherwise the dictionary index plus
//! [`SEPARATOR_FIRST_ID`]. Positions of the packed terms of a block are a
//! compressed frame like their postings; those of a DIRECT term are a frame of
//! its own, whose address the segment's positions FST holds.
//!
//! A blob with positions also indexes word pairs: the rows where the first
//! word is directly followed by the separator and the second word. A segment
//! has the pair of ASCII words `a` and `b` with a dictionary separator if both
//! have at least `pair rows` rows in the segment and one of them at least
//! `common rows`. It then holds at most one of two terms keyed by
//! [`pair_key`]: the rows of the pair, or the rows that have both words but
//! not the pair. With neither, no row of the segment has the pair. Pair terms
//! have no positions. A segment whose pairs were not indexed stores
//! [`NO_PAIRS`] as its common rows.

mod reader;
mod writer;

pub use reader::{NativeIndexReader, has_whole_edge_tokens};
pub use writer::NativeIndexWriter;

use crate::fulltext_index::error::{InvalidNativeIndexSnafu, NativeIndexTooLargeSnafu, Result};

/// Footer version of blobs without positions.
const FORMAT_VERSION: u8 = 1;
/// Footer version of blobs with positions. A reader rejects any other version.
const FORMAT_VERSION_POSITIONS: u8 = 2;
/// Upper bound of the term budget of one writer.
pub const MAX_TERM_BUDGET: usize = 16 << 20;
/// Lower bound of the term budget, so ordinary rows still fit in one segment.
pub const MIN_TERM_BUDGET: usize = 1 << 20;
/// Longest token the writer indexes. The FST builder keeps one node per key
/// byte, so a long token costs far more memory than its length.
pub const MAX_TERM_BYTES: usize = 1024;

/// Whether `term` can be indexed. A lookup of any other term is not evidence
/// that no row holds it.
pub fn is_indexed_term(term: impl AsRef<[u8]>) -> bool {
    term.as_ref().len() <= MAX_TERM_BYTES
}

const DIRECT: u64 = 1 << 63;
const DIRECT_MIN_ROWS: u64 = 1024;
const BLOCK_BYTES: usize = 32 << 10;
const MAX_FRAME_BYTES: usize = 64 << 20;
const CRC_BYTES: usize = 4;
const FOOTER_ADDRESS_BYTES: u64 = 8;
/// Bytes read from the end of a blob when it is opened; a footer within this
/// tail needs no second read.
const FOOTER_READ_BYTES: u64 = 64 << 10;

const SEPARATOR_UNKNOWN: u32 = 0;
const SEPARATOR_OVERLAP: u32 = 1;
const SEPARATOR_FIRST_ID: u32 = 2;
const MAX_SEPARATOR_BYTES: usize = 32;
const MAX_SEPARATORS: usize = (1 << 16) - SEPARATOR_FIRST_ID as usize;
const NO_PAIRS: u32 = u32::MAX;

const MODE_LOWERED: u8 = 0;
const MODE_SENSITIVE: u8 = 1;
/// Lowercased, and no row contains a character whose lowercase changes token
/// boundaries (see `has_irregular_lowercase`).
const MODE_LOWERED_REGULAR: u8 = 2;

/// Term key of the pair of tokens `first` and `second` with `separator`
/// between them, or of its complement: the rows with both tokens but not the
/// pair. Tokens never contain NUL, so pair keys never equal a token and tell
/// their parts apart.
fn pair_key(first: &str, separator: &str, second: &str, complement: bool) -> String {
    let suffix = if complement { "\0" } else { "" };
    format!("{first}\0{separator}\0{second}{suffix}")
}

fn invalid(reason: &'static str) -> crate::fulltext_index::error::Error {
    InvalidNativeIndexSnafu { reason }.build()
}

fn too_large(reason: &'static str) -> crate::fulltext_index::error::Error {
    NativeIndexTooLargeSnafu { reason }.build()
}

fn u32_len(n: usize) -> Result<u32> {
    n.try_into().map_err(|_| too_large("length exceeds u32"))
}

fn take<'a>(src: &mut &'a [u8], n: usize) -> Result<&'a [u8]> {
    let (head, rest) = src
        .split_at_checked(n)
        .ok_or_else(|| invalid("truncated frame"))?;
    *src = rest;
    Ok(head)
}

fn read_u32(src: &mut &[u8]) -> Result<u32> {
    let bytes = take(src, 4)?;
    Ok(u32::from_le_bytes(bytes.try_into().unwrap()))
}

fn read_u64(src: &mut &[u8]) -> Result<u64> {
    let bytes = take(src, 8)?;
    Ok(u64::from_le_bytes(bytes.try_into().unwrap()))
}

fn write_varint(dst: &mut Vec<u8>, mut n: u32) {
    while n >= 0x80 {
        dst.push(n as u8 | 0x80);
        n >>= 7;
    }
    dst.push(n as u8);
}

fn read_varint(src: &mut &[u8]) -> Result<u32> {
    let mut n = 0;
    for i in 0..5 {
        let b = take(src, 1)?[0];
        // The fifth byte holds the top 4 bits of a u32.
        if i == 4 && b > 0x0f {
            return Err(invalid("varint overflows u32"));
        }
        n |= u32::from(b & 0x7f) << (7 * i);
        if b < 0x80 {
            return Ok(n);
        }
    }
    Err(invalid("varint overflows u32"))
}

/// Appends the checksum of `out[start..]` and returns the address of that frame.
/// `base` is the blob offset of `out[0]`.
fn seal_frame(out: &mut Vec<u8>, start: usize, base: u64) -> Result<u64> {
    let len = out.len() - start;
    if len > MAX_FRAME_BYTES {
        return Err(too_large("frame too large"));
    }
    let offset = base + start as u64;
    let framed = (len + CRC_BYTES) as u64;
    // Every frame must end within u32 range, which bounds the blob to 4 GiB
    // plus the footer address.
    if offset + framed > u64::from(u32::MAX) {
        return Err(too_large("blob exceeds 4 GiB"));
    }
    let crc = crc32fast::hash(&out[start..]);
    out.extend_from_slice(&crc.to_le_bytes());
    Ok(offset | (framed << 32))
}

/// Returns the byte range of the frame at `address` in a blob whose frames end
/// at `limit`.
fn frame_range(address: u64, limit: u64) -> Result<std::ops::Range<u64>> {
    let start = address & u64::from(u32::MAX);
    let len = (address & !DIRECT) >> 32;
    if !(CRC_BYTES as u64..=(MAX_FRAME_BYTES + CRC_BYTES) as u64).contains(&len)
        || start + len > limit
    {
        return Err(invalid("frame address out of range"));
    }
    Ok(start..start + len)
}

/// Verifies the checksum of a frame and returns its content.
fn frame_content(frame: &[u8]) -> Result<&[u8]> {
    let split = frame
        .len()
        .checked_sub(CRC_BYTES)
        .ok_or_else(|| invalid("truncated frame"))?;
    let (content, crc) = frame.split_at(split);
    if crc != crc32fast::hash(content).to_le_bytes() {
        return Err(invalid("checksum mismatch"));
    }
    Ok(content)
}

#[cfg(test)]
mod tests;
