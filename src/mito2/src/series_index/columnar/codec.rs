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

//! Bounded, explicit wire codecs. Encoding and compression have independent IDs.

use std::collections::HashMap;
use std::io::Read;

use mito_codec::row_converter::sparse::SparseLabel;

use crate::error::Result;
use crate::series_index::columnar::{invalid, require, unsupported};

pub(crate) const COLUMN_LIMIT: usize = 64 * 1024 * 1024;
pub(crate) const COLUMN_STORED_LIMIT: usize = COLUMN_LIMIT + 1024 * 1024;
pub(crate) const INTEGER: u16 = 1;
pub(crate) const DICTIONARY: u16 = 2;

#[derive(Debug, Clone, Copy)]
#[repr(u16)]
pub(crate) enum Compression {
    #[allow(
        dead_code,
        reason = "Uncompressed encoding is supported for format tests."
    )]
    None = 0,
    Zstd = 1,
}

pub(crate) fn compress(bytes: &[u8], compression: Compression, level: i32) -> Result<Vec<u8>> {
    match compression {
        Compression::None => Ok(bytes.to_vec()),
        Compression::Zstd => {
            let encode = || -> std::io::Result<Vec<u8>> {
                let mut encoder = zstd::stream::Encoder::new(Vec::new(), level)?;
                encoder.include_checksum(false)?;
                encoder.set_pledged_src_size(Some(bytes.len() as u64))?;
                std::io::copy(&mut &bytes[..], &mut encoder)?;
                encoder.finish()
            };
            encode().map_err(|e| invalid(format!("series compression: {e}")))
        }
    }
}

pub(crate) fn decompress(bytes: &[u8], compression: u16, decoded: usize) -> Result<Vec<u8>> {
    let output = match compression {
        0 => bytes.to_vec(),
        1 => {
            let decoder = zstd::stream::read::Decoder::with_buffer(bytes)
                .map_err(|e| invalid(format!("series zstd header: {e}")))?;
            let mut output = Vec::new();
            // Never let a frame's claimed size control allocation or output growth.
            decoder
                .take(decoded as u64 + 1)
                .read_to_end(&mut output)
                .map_err(|e| invalid(format!("series decompression: {e}")))?;
            output
        }
        id => return Err(unsupported(format!("series compression {id}"))),
    };
    require(output.len() == decoded, "series decoded length mismatch")?;
    Ok(output)
}

/// Output scratch a released decoder keeps: the next block of the same stream reuses the
/// allocation instead of growing a new one.
pub(crate) const RELEASED_OUTPUT_BYTES: usize = 64 * 1024;

/// The magic number every modern zstd frame starts with, little-endian.
///
/// This build of zstd also decodes legacy frames, and their decompressor buffers by the window the
/// frame declares before any window cap applies (a 13-byte legacy frame can ask for megabytes). The
/// writer emits modern frames only, so anything else is malformed input rather than a compatibility
/// requirement, and it is refused before it reaches the decoder.
pub(crate) const MODERN_FRAME_MAGIC: &[u8] = &[0x28, 0xB5, 0x2F, 0xFD];

/// Retain one small, idle decompressor per thread. A one-shot decode normally needs only the
/// context's fixed workspace, since it writes into the caller's output buffer.
const RETAINED_CONTEXT_BYTES: usize = 256 * 1024;

std::thread_local! {
    static PAYLOAD_CONTEXT: std::cell::RefCell<Option<zstd::zstd_safe::DCtx<'static>>> =
        const { std::cell::RefCell::new(None) };
}

#[cfg(test)]
std::thread_local! {
    /// Decompression contexts created on the current test thread.
    static CONTEXTS_BUILT: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// Test-only: decompression contexts this thread has built so far.
#[cfg(test)]
pub(crate) fn contexts_built() -> usize {
    CONTEXTS_BUILT.with(std::cell::Cell::get)
}

/// Output scratch for synchronous decoding of sample columns. The stream owns the output buffer,
/// and callers reserve decoded column memory before allocating it. The decompression context is
/// borrowed synchronously from the active thread, so an idle stream never pins a context.
#[derive(Default)]
pub(crate) struct PayloadDecoder {
    output: Vec<u8>,
}

impl PayloadDecoder {
    /// Releases scratch above [`RELEASED_OUTPUT_BYTES`] before waiting for the remaining columns.
    pub(crate) fn release(&mut self) {
        self.output.truncate(RELEASED_OUTPUT_BYTES);
        self.output.shrink_to(RELEASED_OUTPUT_BYTES);
    }

    pub(crate) fn decompress<'a>(
        &'a mut self,
        bytes: &'a [u8],
        compression: u16,
        decoded: usize,
    ) -> Result<&'a [u8]> {
        require(
            decoded <= COLUMN_LIMIT,
            "series decoded payload exceeds limit",
        )?;
        match compression {
            0 => {
                require(bytes.len() == decoded, "series decoded length mismatch")?;
                Ok(bytes)
            }
            1 => {
                // One modern frame per payload is what the writer emits. Anything else is refused
                // here rather than decoded: a legacy frame's decompressor buffers by the window the
                // frame declares before any window limit applies, so a corrupt artifact could ask
                // for unbounded memory, and a payload carrying more than one frame has no place in
                // this format at all.
                require(
                    bytes.starts_with(MODERN_FRAME_MAGIC),
                    "series payload is not a modern zstd frame",
                )?;
                require(
                    zstd::zstd_safe::find_frame_compressed_size(bytes).ok() == Some(bytes.len()),
                    "series payload is not one zstd frame",
                )?;
                // The validated metadata length bounds the destination, even if the reused
                // allocation is larger or the frame declares a different decoded size.
                if decoded > self.output.len() {
                    self.output
                        .try_reserve_exact(decoded - self.output.len())
                        .map_err(|e| invalid(format!("series decode allocation: {e}")))?;
                    self.output.resize(decoded, 0);
                }
                let output = &mut self.output[..decoded];
                let written = PAYLOAD_CONTEXT.with(|slot| {
                    let mut slot = slot.borrow_mut();
                    let context = match slot.as_mut() {
                        Some(context) => context,
                        None => {
                            let created = zstd::zstd_safe::DCtx::try_create()
                                .ok_or_else(|| invalid("cannot allocate series decoder context"))?;
                            #[cfg(test)]
                            CONTEXTS_BUILT.with(|built| built.set(built.get() + 1));
                            slot.insert(created)
                        }
                    };
                    let result = context.decompress(output, bytes);
                    if context.sizeof() > RETAINED_CONTEXT_BYTES {
                        *slot = None;
                    }
                    result.map_err(|e| invalid(format!("series decompression: {e}")))
                })?;
                require(written == decoded, "series decoded length mismatch")?;
                Ok(output)
            }
            id => Err(unsupported(format!("series compression {id}"))),
        }
    }
}

/// Test-only views of the decoder's scratch, so a test can assert what a release gives back.
#[cfg(test)]
impl PayloadDecoder {
    pub(crate) fn retained_output_bytes(&self) -> usize {
        self.output.capacity()
    }
}

pub(crate) fn put_u32(out: &mut Vec<u8>, value: u32) {
    out.extend(value.to_le_bytes());
}
pub(crate) fn put_u64(out: &mut Vec<u8>, value: u64) {
    out.extend(value.to_le_bytes());
}
pub(crate) fn put_string(out: &mut Vec<u8>, value: &str) {
    put_u64(out, value.len() as u64);
    out.extend(value.as_bytes());
}
pub(crate) fn put_varint(out: &mut Vec<u8>, mut value: u64) {
    while value >= 128 {
        out.push(value as u8 | 128);
        value >>= 7;
    }
    out.push(value as u8);
}

pub(crate) struct Cursor<'a> {
    bytes: &'a [u8],
    offset: usize,
}
impl<'a> Cursor<'a> {
    pub(crate) fn new(bytes: &'a [u8]) -> Self {
        Self { bytes, offset: 0 }
    }
    pub(crate) fn remaining(&self) -> usize {
        self.bytes.len() - self.offset
    }
    pub(crate) fn take(&mut self, count: usize) -> Result<&'a [u8]> {
        let end = self
            .offset
            .checked_add(count)
            .ok_or_else(|| invalid("series length overflow"))?;
        let result = self
            .bytes
            .get(self.offset..end)
            .ok_or_else(|| invalid("truncated series payload"))?;
        self.offset = end;
        Ok(result)
    }
    #[inline(always)]
    pub(crate) fn u8(&mut self) -> Result<u8> {
        let Some(&byte) = self.bytes.get(self.offset) else {
            return Err(invalid("truncated series payload"));
        };
        self.offset += 1;
        Ok(byte)
    }
    pub(crate) fn u16(&mut self) -> Result<u16> {
        let b = self.take(2)?;
        Ok(u16::from_le_bytes([b[0], b[1]]))
    }
    pub(crate) fn u32(&mut self) -> Result<u32> {
        let b = self.take(4)?;
        Ok(u32::from_le_bytes([b[0], b[1], b[2], b[3]]))
    }
    pub(crate) fn u64(&mut self) -> Result<u64> {
        let b = self.take(8)?;
        Ok(u64::from_le_bytes([
            b[0], b[1], b[2], b[3], b[4], b[5], b[6], b[7],
        ]))
    }
    pub(crate) fn length(&mut self) -> Result<usize> {
        usize::try_from(self.u64()?).map_err(|_| invalid("series length exceeds address space"))
    }
    pub(crate) fn string(&mut self) -> Result<String> {
        let len = self.length()?;
        std::str::from_utf8(self.take(len)?)
            .map(str::to_owned)
            .map_err(|_| invalid("invalid series UTF-8"))
    }
    pub(crate) fn varint(&mut self) -> Result<u64> {
        let mut value = 0;
        for shift in (0..70).step_by(7) {
            let byte = self.u8()?;
            require(shift != 63 || byte <= 1, "series varint overflow")?;
            value |= u64::from(byte & 127) << shift;
            if byte & 128 == 0 {
                return Ok(value);
            }
        }
        Err(invalid("series varint overflow"))
    }
    pub(crate) fn end(self) -> Result<()> {
        require(self.remaining() == 0, "trailing series payload bytes")
    }
}

pub(crate) fn encode_integers(values: &[u64]) -> Vec<u8> {
    let mut out = Vec::new();
    let mut previous = 0u64;
    for &value in values {
        let delta = value.wrapping_sub(previous) as i64;
        put_varint(&mut out, ((delta as u64) << 1) ^ ((delta >> 63) as u64));
        previous = value;
    }
    out
}

pub(crate) fn decode_integers(bytes: &[u8], count: usize) -> Result<Vec<u64>> {
    require(count <= bytes.len(), "integer count exceeds payload")?;
    let mut cursor = Cursor::new(bytes);
    let mut out = Vec::with_capacity(count);
    let mut previous = 0u64;
    for _ in 0..count {
        let value = cursor.varint()?;
        let delta = (value >> 1) ^ (0u64.wrapping_sub(value & 1));
        previous = previous.wrapping_add(delta);
        out.push(previous);
    }
    cursor.end()?;
    Ok(out)
}

#[derive(Debug)]
pub(crate) struct Dictionary {
    pub(crate) values: Vec<Option<String>>,
    pub(crate) codes: Vec<u32>,
}

/// A tag dictionary for one series block. Codes are emitted in row order.
/// Missing values consume a single zero byte and need no per-row lookup.
#[derive(Default)]
pub(super) struct DictionaryBuilder {
    lookup: HashMap<Box<str>, u32>,
    entries: Vec<u8>,
    codes: Vec<u8>,
    rows: usize,
    present: usize,
    cache: Vec<(Vec<u8>, u32)>,
}

impl DictionaryBuilder {
    const CACHE_SLOTS: usize = 64;

    fn cache_slot(&self, encoded: &[u8]) -> usize {
        if self.cache.len() == Self::CACHE_SLOTS
            && let (Some(first), Some(last)) = (encoded.first_chunk(), encoded.last_chunk())
        {
            let hash = u64::from_le_bytes(*first)
                .wrapping_add(u64::from_le_bytes(*last))
                .wrapping_mul(0x9e37_79b9_7f4a_7c15);
            (hash >> (64 - Self::CACHE_SLOTS.ilog2())) as usize
        } else {
            0
        }
    }

    #[cfg(test)]
    pub(super) fn cache_slots(&self) -> usize {
        self.cache.len()
    }

    /// Repeated values can reuse their code without unchunking, validating
    /// UTF-8 or hashing again. Only cache values after a successful decode.
    pub(super) fn append_label(
        &mut self,
        row: usize,
        label: SparseLabel<'_>,
        scratch: &mut Vec<u8>,
    ) -> mito_codec::error::Result<()> {
        let encoded = label.encoded();
        let mut slot = self.cache_slot(encoded);
        if let Some((bytes, code)) = self.cache.get(slot)
            && encoded == bytes
        {
            self.push_code(row, *code);
        } else if let Some(value) = label.decode(scratch)? {
            let code = self.append(row, value);
            // Bound the additional memory per column even for very large labels.
            if encoded.len() <= 256 {
                if self.cache.is_empty() {
                    self.cache = vec![(encoded.to_vec(), code)];
                    return Ok(());
                }
                // Keep rare tags at one slot. Charge at least one non-null
                // occurrence per slot before growing a nonconstant column.
                if self.cache.len() == 1
                    && self.present >= Self::CACHE_SLOTS
                    && self.lookup.len() > 1
                {
                    self.cache.resize_with(Self::CACHE_SLOTS, Default::default);
                    slot = self.cache_slot(encoded);
                }
                let entry = &mut self.cache[slot];
                entry.0.clear();
                entry.0.extend_from_slice(encoded);
                entry.1 = code;
            }
        }
        Ok(())
    }

    /// The writer visits each tag at most once per row. The block row limit
    /// bounds both the number of dictionary entries and the code width.
    pub(super) fn append(&mut self, row: usize, value: &str) -> u32 {
        let code = if let Some(&code) = self.lookup.get(value) {
            code
        } else {
            let code = self.lookup.len() as u32 + 1;
            self.lookup.insert(value.into(), code);
            self.entries.push(1);
            put_string(&mut self.entries, value);
            code
        };
        self.push_code(row, code);
        code
    }

    fn push_code(&mut self, row: usize, code: u32) {
        debug_assert!(row >= self.rows);
        self.codes.resize(self.codes.len() + row - self.rows, 0);
        put_varint(&mut self.codes, u64::from(code));
        self.rows = row + 1;
        self.present += 1;
    }

    pub(super) fn null_count(&self, rows: usize) -> usize {
        rows - self.present
    }

    pub(super) fn bounds(&self) -> Option<(&str, &str)> {
        let mut values = self.lookup.keys().map(Box::as_ref);
        let first = values.next()?;
        Some(values.fold((first, first), |(min, max), value| {
            (min.min(value), max.max(value))
        }))
    }

    pub(super) fn encode(&self, rows: usize, out: &mut Vec<u8>) -> Result<()> {
        // Entry count and the mandatory null entry precede the non-null entries.
        let len = size_of::<u64>() + 1 + self.entries.len();
        let trailing = rows - self.rows;
        require(
            len + self.codes.len() + trailing <= COLUMN_LIMIT,
            "series dictionary exceeds chunk limit",
        )?;
        out.clear();
        put_varint(out, len as u64);
        put_u64(out, self.lookup.len() as u64 + 1);
        out.push(0);
        out.extend_from_slice(&self.entries);
        out.extend_from_slice(&self.codes);
        out.resize(out.len() + trailing, 0);
        Ok(())
    }

    pub(super) fn clear(&mut self) {
        for (bytes, _) in &mut self.cache {
            bytes.clear();
        }
        self.lookup.clear();
        self.entries.clear();
        self.codes.clear();
        self.rows = 0;
        self.present = 0;
    }

    pub(super) fn capacity_bytes(&self) -> usize {
        self.cache.capacity() * size_of::<(Vec<u8>, u32)>()
            + self.cache.iter().map(|(v, _)| v.capacity()).sum::<usize>()
            + self.entries.capacity()
            + self.codes.capacity()
            + self.lookup.capacity() * size_of::<(Box<str>, u32)>()
    }
}

#[cfg(test)]
pub(crate) fn encode_dictionary(values: &[Option<&str>]) -> Result<Vec<u8>> {
    let mut builder = DictionaryBuilder::default();
    for (row, value) in values.iter().enumerate() {
        if let Some(value) = value {
            builder.append(row, value);
        }
    }
    let mut out = Vec::new();
    builder.encode(values.len(), &mut out)?;
    Ok(out)
}

pub(crate) fn decode_dictionary(bytes: &[u8], count: usize) -> Result<Dictionary> {
    let mut cursor = Cursor::new(bytes);
    let length =
        usize::try_from(cursor.varint()?).map_err(|_| invalid("dictionary length overflow"))?;
    let mut dictionary = Cursor::new(cursor.take(length)?);
    let entries = dictionary.length()?;
    require(
        entries > 0 && entries <= dictionary.remaining(),
        "invalid dictionary count",
    )?;
    require(
        count <= cursor.remaining(),
        "dictionary code count exceeds payload",
    )?;
    let mut values = Vec::new();
    let mut unique = std::collections::HashSet::new();
    for index in 0..entries {
        let present = dictionary.u8()?;
        if index == 0 {
            require(present == 0, "dictionary slot zero must be null")?;
            values.push(None);
        } else {
            require(present == 1, "nonzero dictionary slot must be present")?;
            let value = dictionary.string()?;
            require(unique.insert(value.clone()), "duplicate dictionary value")?;
            values.push(Some(value));
        }
    }
    dictionary.end()?;
    let mut codes = Vec::with_capacity(count);
    for _ in 0..count {
        let code = cursor.varint()?;
        require(
            code < entries as u64 && code <= u32::MAX as u64,
            "invalid dictionary code",
        )?;
        codes.push(code as u32);
    }
    cursor.end()?;
    Ok(Dictionary { values, codes })
}
