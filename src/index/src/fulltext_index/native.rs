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
//! footer  = version: u8, rows: u32 LE, mode: u8, (len: u32 LE, fst)*
//! ```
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
//! block header = postings address: u64 LE, keys length: u32 LE, zstd(keys)
//! keys         = (shared prefix: varint, suffix length: varint, suffix,
//!                 postings length: varint)*
//! postings     = raw length: u32 LE, zstd(row id deltas as varints)
//! ```

mod reader;
mod writer;

pub use reader::NativeIndexReader;
pub use writer::NativeIndexWriter;

use crate::fulltext_index::error::{InvalidNativeIndexSnafu, NativeIndexTooLargeSnafu, Result};

/// Version written to the footer. A reader rejects any other version.
const FORMAT_VERSION: u8 = 1;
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

const MODE_LOWERED: u8 = 0;
const MODE_SENSITIVE: u8 = 1;
/// Lowercased, and no row contains a character whose lowercase changes token
/// boundaries (see `has_irregular_lowercase`).
const MODE_LOWERED_REGULAR: u8 = 2;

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
