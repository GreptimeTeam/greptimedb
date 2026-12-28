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

use bytes::Bytes;
use common_base::range_read::RangeReader;
use fst::{IntoStreamer, Map, Streamer};
use roaring::RoaringBitmap;
use snafu::ResultExt;

use crate::fulltext_index::error::{DecodeNativeDirectorySnafu, IoSnafu, Result};
use crate::fulltext_index::native::{
    DIRECT, FOOTER_ADDRESS_BYTES, FOOTER_READ_BYTES, FORMAT_VERSION, MAX_FRAME_BYTES, MODE_LOWERED,
    MODE_LOWERED_REGULAR, MODE_SENSITIVE, frame_content, frame_range, invalid, read_u32, read_u64,
    read_varint, take,
};

/// Looks up terms in a native postings blob.
pub struct NativeIndexReader<'a, R> {
    /// The blob.
    source: &'a R,
    /// End of the frames that addresses may point into.
    frames_end: u64,
    /// Frame bytes immediately before `frames_end`, shared with the footer read.
    frame_tail: Bytes,
    /// Row count of the SST; every row id in a posting is below it.
    rows: u32,
    /// Terms were indexed as written, without lowercasing.
    case_sensitive: bool,
    /// Terms were lowercased and no row has a character whose lowercase changes
    /// token boundaries.
    regular: bool,
    /// Term directory of each segment, in write order.
    pub(super) directories: Vec<Map<Bytes>>,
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
        let mut tail = source.read(tail_start..size).await.context(IoSnafu)?;
        if tail.len() as u64 != size - tail_start {
            return Err(invalid("short read"));
        }
        let address = read_u64(&mut &tail[tail.len() - FOOTER_ADDRESS_BYTES as usize..])?;
        let frames_end = size - FOOTER_ADDRESS_BYTES;
        let range = frame_range(address, frames_end)?;
        if range.end != frames_end || address & DIRECT != 0 {
            return Err(invalid("footer address out of range"));
        }
        let (footer, frame_tail) = if range.start >= tail_start {
            let mut footer = tail.split_off((range.start - tail_start) as usize);
            footer.truncate((range.end - range.start) as usize);
            (footer, tail)
        } else {
            (read_exact(source, range.clone()).await?, Bytes::new())
        };
        let mut content = frame_content(&footer)?;
        if take(&mut content, 1)?[0] != FORMAT_VERSION {
            return Err(invalid("unknown format version"));
        }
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
        let mut directories = Vec::new();
        while !content.is_empty() {
            let len = read_u32(&mut content)? as usize;
            let bytes = take(&mut content, len)?;
            directories
                .push(Map::new(footer.slice_ref(bytes)).context(DecodeNativeDirectorySnafu)?);
        }
        Ok(Self {
            source,
            frames_end: range.start,
            frame_tail,
            rows: written_rows,
            case_sensitive,
            regular,
            directories,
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
        for directory in &self.directories {
            // A block is keyed by its last term, so the first key at or after
            // `term` names the only frame that can hold it.
            let mut stream = directory.range().ge(term).into_stream();
            let Some((key, address)) = stream.next() else {
                continue;
            };
            if address & DIRECT != 0 {
                if key == term {
                    let frame = self.read_frame(address).await?;
                    rows |= RoaringBitmap::deserialize_from(frame.as_ref()).context(IoSnafu)?;
                }
                continue;
            }
            self.find_in_block(address, term, &mut rows).await?;
        }
        if rows.max().is_some_and(|row| row >= self.rows) {
            return Err(invalid("row id out of range"));
        }
        Ok(rows)
    }

    async fn find_in_block(
        &self,
        header: u64,
        term: &[u8],
        rows: &mut RoaringBitmap,
    ) -> Result<()> {
        let header = self.read_frame(header).await?;
        let mut header = header.as_ref();
        let postings = read_u64(&mut header)?;
        let keys = decompress(header)?;
        let mut keys = keys.as_slice();
        let mut key = Vec::new();
        let mut start = 0usize;
        while !keys.is_empty() {
            let shared = read_varint(&mut keys)? as usize;
            let suffix = read_varint(&mut keys)? as usize;
            if shared > key.len() {
                return Err(invalid("shared prefix longer than the previous key"));
            }
            key.truncate(shared);
            key.extend_from_slice(take(&mut keys, suffix)?);
            let end = start
                .checked_add(read_varint(&mut keys)? as usize)
                .ok_or_else(|| invalid("postings offset overflows"))?;
            match key.as_slice().cmp(term) {
                Ordering::Less => start = end,
                Ordering::Greater => return Ok(()),
                Ordering::Equal => {
                    let postings = decompress(&self.read_frame(postings).await?)?;
                    let mut deltas = postings
                        .get(start..end)
                        .ok_or_else(|| invalid("postings out of range"))?;
                    let mut row = 0u32;
                    while !deltas.is_empty() {
                        row = row
                            .checked_add(read_varint(&mut deltas)?)
                            .ok_or_else(|| invalid("row id overflows"))?;
                        rows.insert(row);
                    }
                    return Ok(());
                }
            }
        }
        Ok(())
    }

    /// Reads and verifies a frame, returning its content.
    async fn read_frame(&self, address: u64) -> Result<Bytes> {
        let range = frame_range(address, self.frames_end)?;
        let tail_start = self.frames_end - self.frame_tail.len() as u64;
        // The validated range ends at or before frames_end. Read a straddling
        // frame in full so checksum verification always sees a single slice.
        let frame = if range.start >= tail_start {
            self.frame_tail
                .slice((range.start - tail_start) as usize..(range.end - tail_start) as usize)
        } else {
            read_exact(self.source, range).await?
        };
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
