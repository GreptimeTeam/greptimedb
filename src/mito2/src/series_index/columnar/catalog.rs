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

//! The final series part's independently framed dictionary pages and JSON descriptor.

use std::io::{self, BufReader, Read};
use std::ops::Range;
use std::sync::Arc;

use bytes::Bytes;
use snafu::ResultExt;
use tokio::sync::mpsc;

use crate::cache::columnar::{ObjectReader, SliceKind};
use crate::error::{JoinSnafu, OpenDalSnafu, Result, SerdeJsonSnafu};
use crate::series_index::artifact_writer::Outputs;
use crate::series_index::columnar::codec::{self, Compression, Cursor, put_u64, put_varint};
use crate::series_index::columnar::{Descriptor, Part, Tag, TimeBounds, invalid, require};

pub(crate) const IO_CHUNK: u64 = 256 * 1024;
const TARGET: usize = 1024 * 1024;
const HEADER: u64 = 32;

fn delta(previous: u32, current: u32) -> u64 {
    let delta = i64::from(current) - i64::from(previous);
    ((delta << 1) ^ (delta >> 63)) as u64
}

fn next_id(previous: u32, encoded: u64) -> Result<u32> {
    let delta = ((encoded >> 1) as i64) ^ -((encoded & 1) as i64);
    i64::from(previous)
        .checked_add(delta)
        .and_then(|id| u32::try_from(id).ok())
        .ok_or_else(|| invalid("invalid series mapping column ID"))
}

fn varint_size(value: u64) -> usize {
    (64 - value.leading_zeros()).max(1).div_ceil(7) as usize
}

async fn write(outputs: &mut Outputs, position: &mut u64, bytes: Vec<u8>) -> Result<()> {
    *position = position
        .checked_add(bytes.len() as u64)
        .ok_or_else(|| invalid("series catalog offset overflow"))?;
    outputs.write(bytes.into()).await
}

fn header(count: usize, compression: Compression, stored: u64, decoded: u64) -> Vec<u8> {
    let mut out = Vec::with_capacity(HEADER as usize);
    put_u64(&mut out, count as u64);
    put_u64(&mut out, compression as u64);
    put_u64(&mut out, stored);
    put_u64(&mut out, decoded);
    out
}

pub(crate) async fn write_mapping(
    outputs: &mut Outputs,
    position: &mut u64,
    mut tags: &[(u32, Arc<str>)],
    level: i32,
) -> Result<()> {
    while !tags.is_empty() {
        let mut count = 0;
        let mut size = 0usize;
        let mut previous = 0;
        for (id, name) in tags {
            let bytes = varint_size(delta(previous, *id)) + varint_size(name.len() as u64);
            let next = size
                .checked_add(bytes)
                .and_then(|size| size.checked_add(name.len()))
                .ok_or_else(|| invalid("series mapping page size overflow"))?;
            if count > 0 && next > TARGET {
                break;
            }
            size = next;
            count += 1;
            previous = *id;
            if size > TARGET {
                break;
            }
        }
        let (page, remaining) = tags.split_at(count);
        tags = remaining;
        if size > TARGET {
            let (id, name) = &page[0];
            let mut prefix = header(1, Compression::None, size as u64, size as u64);
            put_varint(&mut prefix, delta(0, *id));
            put_varint(&mut prefix, name.len() as u64);
            write(outputs, position, prefix).await?;
            for chunk in name.as_bytes().chunks(IO_CHUNK as usize) {
                write(outputs, position, chunk.to_vec()).await?;
            }
            continue;
        }
        let mut body = Vec::with_capacity(size);
        let mut previous = 0;
        for (id, _) in page {
            put_varint(&mut body, delta(previous, *id));
            previous = *id;
        }
        for (_, name) in page {
            put_varint(&mut body, name.len() as u64);
        }
        for (_, name) in page {
            body.extend_from_slice(name.as_bytes());
        }
        let compressed = common_runtime::spawn_blocking_compact(move || {
            let compressed = codec::compress(&body, Compression::Zstd, level)?;
            Ok::<_, crate::error::Error>(if compressed.len() < body.len() {
                (Compression::Zstd, compressed)
            } else {
                (Compression::None, body)
            })
        })
        .await
        .context(JoinSnafu)??;
        write(
            outputs,
            position,
            header(count, compressed.0, compressed.1.len() as u64, size as u64),
        )
        .await?;
        write(outputs, position, compressed.1).await?;
    }
    Ok(())
}

pub(crate) async fn write_descriptor(
    outputs: &mut Outputs,
    position: &mut u64,
    time_bounds: TimeBounds,
    parts: &[Part],
) -> Result<()> {
    let mut chunk = b"{\"time_bounds\":".to_vec();
    serde_json::to_writer(&mut chunk, &time_bounds).context(SerdeJsonSnafu)?;
    chunk.extend_from_slice(b",\"parts\":[");
    for (ordinal, part) in parts.iter().enumerate() {
        if ordinal != 0 {
            chunk.push(b',');
        }
        serde_json::to_writer(&mut chunk, part).context(SerdeJsonSnafu)?;
        if chunk.len() >= IO_CHUNK as usize {
            write(outputs, position, std::mem::take(&mut chunk)).await?;
        }
    }
    chunk.extend_from_slice(b"]}");
    write(outputs, position, chunk).await
}

/// An already fetched small tail or one bounded read from the final part.
pub(crate) struct CatalogReader<'a> {
    pub(crate) reader: &'a ObjectReader,
    pub(crate) tail: Option<(u64, Bytes)>,
}

impl CatalogReader<'_> {
    pub(crate) async fn read(&self, range: Range<u64>) -> Result<Bytes> {
        let len = range.end - range.start;
        let bytes = if let Some((start, data)) = &self.tail {
            let offset = range
                .start
                .checked_sub(*start)
                .ok_or_else(|| invalid("series catalog read before tail"))?;
            require(
                offset <= data.len() as u64 && len <= data.len() as u64 - offset,
                "series catalog read outside tail",
            )?;
            data.slice(offset as usize..(offset + len) as usize)
        } else {
            self.reader
                .read(SliceKind::Metadata, range)
                .await
                .context(OpenDalSnafu)?
        };
        require(bytes.len() as u64 == len, "truncated series catalog")?;
        Ok(bytes)
    }

    pub(crate) async fn mapping(&self, range: Range<u64>) -> Result<Vec<Tag>> {
        let mut tags = Vec::new();
        let mut start = range.start;
        while start < range.end {
            require(
                range.end - start >= HEADER,
                "truncated series mapping header",
            )?;
            let bytes = self.read(start..start + HEADER).await?;
            let mut cursor = Cursor::new(&bytes);
            let count = cursor.length()?;
            let compression = cursor.u64()?;
            let stored = cursor.u64()?;
            let decoded = cursor.u64()?;
            start += HEADER;
            require(
                count > 0
                    && count as u64 <= decoded / 2
                    && stored > 0
                    && stored <= range.end - start,
                "invalid series mapping page length or count",
            )?;
            match compression {
                0 => require(stored == decoded, "invalid raw series mapping size")?,
                1 => require(
                    stored < decoded && decoded <= TARGET as u64,
                    "invalid compressed series mapping size",
                )?,
                _ => return Err(invalid("unsupported series mapping codec")),
            }
            let end = start + stored;
            if decoded > TARGET as u64 {
                require(
                    count == 1,
                    "oversized series mapping page must have one entry",
                )?;
                let bytes = self.read(start..start + stored.min(20)).await?;
                let mut cursor = Cursor::new(&bytes);
                let column_id = next_id(0, cursor.varint()?)?;
                let len = cursor.varint()?;
                let name_start = start + (bytes.len() - cursor.remaining()) as u64;
                require(
                    len == end - name_start,
                    "invalid oversized series mapping name length",
                )?;
                let mut name = Vec::new();
                let mut offset = name_start;
                while offset < end {
                    let next = offset + (end - offset).min(IO_CHUNK);
                    let chunk = self.read(offset..next).await?;
                    name.try_reserve(chunk.len())
                        .map_err(|_| invalid("series mapping name exceeds address space"))?;
                    name.extend_from_slice(&chunk);
                    offset = next;
                }
                tags.push(Tag {
                    column_id,
                    name: String::from_utf8(name)
                        .map_err(|_| invalid("invalid series mapping UTF-8"))?
                        .into(),
                });
            } else {
                let stored = self.read(start..end).await?;
                let page = if compression == 0 {
                    decode_page(&stored, count)?
                } else {
                    common_runtime::spawn_blocking_query(move || {
                        require(
                            stored.starts_with(codec::MODERN_FRAME_MAGIC)
                                && zstd::zstd_safe::find_frame_compressed_size(&stored).ok()
                                    == Some(stored.len()),
                            "series mapping payload must be one modern Zstd frame",
                        )?;
                        let body = zstd::bulk::decompress(&stored, decoded as usize)
                            .map_err(|e| invalid(format!("series mapping decompression: {e}")))?;
                        require(
                            body.len() as u64 == decoded,
                            "series mapping decoded length mismatch",
                        )?;
                        decode_page(&body, count)
                    })
                    .await
                    .context(JoinSnafu)??
                };
                tags.extend(page);
            }
            start = end;
        }
        Ok(tags)
    }

    pub(crate) async fn descriptor(&self, range: Range<u64>) -> Result<Descriptor> {
        let parse_error = |error| invalid(format!("invalid series JSON descriptor: {error}"));
        if range.end - range.start <= IO_CHUNK {
            return serde_json::from_slice(&self.read(range).await?).map_err(parse_error);
        }
        let (tx, rx) = mpsc::channel(1);
        let parse = common_runtime::spawn_blocking_query(move || {
            serde_json::from_reader(BufReader::new(DescriptorChunks {
                rx,
                chunk: Bytes::new(),
            }))
            .map_err(parse_error)
        });
        let mut offset = range.start;
        while offset < range.end {
            let end = offset + (range.end - offset).min(IO_CHUNK);
            if tx.send(self.read(offset..end).await?).await.is_err() {
                break;
            }
            offset = end;
        }
        drop(tx);
        parse.await.context(JoinSnafu)?
    }
}

fn decode_page(bytes: &[u8], count: usize) -> Result<Vec<Tag>> {
    let mut cursor = Cursor::new(bytes);
    let mut ids = Vec::with_capacity(count);
    let mut previous = 0;
    for _ in 0..count {
        previous = next_id(previous, cursor.varint()?)?;
        ids.push(previous);
    }
    let mut lengths = Vec::with_capacity(count);
    for _ in 0..count {
        lengths.push(
            usize::try_from(cursor.varint()?)
                .map_err(|_| invalid("series mapping name exceeds address space"))?,
        );
    }
    let mut tags = Vec::with_capacity(count);
    for (column_id, length) in ids.into_iter().zip(lengths) {
        let name = std::str::from_utf8(cursor.take(length)?)
            .map_err(|_| invalid("invalid series mapping UTF-8"))?;
        tags.push(Tag {
            column_id,
            name: name.into(),
        });
    }
    cursor.end()?;
    Ok(tags)
}

struct DescriptorChunks {
    rx: mpsc::Receiver<Bytes>,
    chunk: Bytes,
}

impl Read for DescriptorChunks {
    fn read(&mut self, out: &mut [u8]) -> io::Result<usize> {
        if !out.is_empty() && self.chunk.is_empty() {
            self.chunk = self.rx.blocking_recv().unwrap_or_default();
        }
        let read = self.chunk.as_ref().read(out)?;
        self.chunk = self.chunk.slice(read..);
        Ok(read)
    }
}
