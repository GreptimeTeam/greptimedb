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

use std::cell::{Cell, RefCell};
use std::hash::BuildHasher;
use std::sync::Arc;

use datatypes::arrow::array::{Array, StringArray, StringBuilder, UInt32Array};
use datatypes::arrow::buffer::{NullBuffer, ScalarBuffer};
use hashbrown::{DefaultHashBuilder, HashTable};
use smallvec::SmallVec;

use crate::error::Result;
use crate::series_index::columnar::{invalid, require, unsupported};

pub(crate) const COLUMN_LIMIT: usize = 64 * 1024 * 1024;
pub(crate) const COLUMN_STORED_LIMIT: usize = COLUMN_LIMIT + 1024 * 1024;
pub(crate) const INTEGER: u16 = 1;
pub(crate) const DICTIONARY: u16 = 2;

#[derive(Debug, Clone, Copy)]
#[repr(u16)]
pub(crate) enum Compression {
    None = 0,
    Zstd = 1,
}

pub(crate) fn compress(bytes: &[u8], compression: Compression, level: i32) -> Result<Vec<u8>> {
    let mut frame = Vec::new();
    compress_into(bytes, compression, level, &mut frame)?;
    frame.shrink_to_fit();
    Ok(frame)
}

/// Appends one column or page without copying a temporary compressed frame.
pub(super) fn compress_into(
    bytes: &[u8],
    compression: Compression,
    level: i32,
    out: &mut Vec<u8>,
) -> Result<()> {
    match compression {
        Compression::None => out.extend_from_slice(bytes),
        Compression::Zstd => encode_zstd(bytes, level, out)
            .map_err(|e| invalid(format!("series compression: {e}")))?,
    }
    Ok(())
}

fn encode_zstd(bytes: &[u8], level: i32, out: &mut Vec<u8>) -> std::io::Result<()> {
    // Only small frames at the default level use the thread-local compressor.
    if level != 1 || bytes.len() > REUSABLE_INPUT_BYTES {
        let mut encoder = zstd::stream::Encoder::new(out, level)?;
        encoder.include_checksum(false)?;
        encoder.set_pledged_src_size(Some(bytes.len() as u64))?;
        std::io::copy(&mut &bytes[..], &mut encoder)?;
        encoder.finish()?;
        return Ok(());
    }

    let mut encoder = match ENCODER.take() {
        Some(encoder) => encoder,
        None => {
            let encoder = zstd::bulk::Compressor::new(level)?;
            #[cfg(test)]
            ENCODERS_BUILT.set(ENCODERS_BUILT.get() + 1);
            encoder
        }
    };
    // WriteBuf for Cursor appends after the prefix of already packed columns.
    out.reserve(zstd::zstd_safe::compress_bound(bytes.len()));
    let start = out.len();
    let mut cursor = std::io::Cursor::new(out);
    cursor.set_position(start as u64);
    encoder.compress_to_buffer(bytes, &mut cursor)?;
    ENCODER.set(Some(encoder));
    Ok(())
}

/// Returns an owned payload while sharing the thread's decompression context.
pub(crate) fn decompress(bytes: &[u8], compression: u16, decoded: usize) -> Result<Vec<u8>> {
    let mut decoder = PayloadDecoder::default();
    let payload = decoder.decompress(bytes, compression, decoded)?;
    // Raw payloads borrow the input. A fresh decoder's output holds exactly one decoded frame.
    if compression == 0 {
        Ok(payload.to_vec())
    } else {
        Ok(decoder.output)
    }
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

// Only reuse the default level for small columns to bound retained workspace.
pub(super) const REUSABLE_INPUT_BYTES: usize = 256 * 1024;

std::thread_local! {
    static ENCODER: Cell<Option<zstd::bulk::Compressor<'static>>> = const { Cell::new(None) };
    static PAYLOAD_CONTEXT: RefCell<Option<zstd::zstd_safe::DCtx<'static>>> =
        const { RefCell::new(None) };
}

#[cfg(test)]
std::thread_local! {
    /// Compression contexts created on the current test thread.
    static ENCODERS_BUILT: Cell<usize> = const { Cell::new(0) };
    /// Decompression contexts created on the current test thread.
    static CONTEXTS_BUILT: Cell<usize> = const { Cell::new(0) };
}

/// Test-only: compression contexts this thread has built so far.
#[cfg(test)]
pub(crate) fn encoders_built() -> usize {
    ENCODERS_BUILT.get()
}

/// Test-only: decompression contexts this thread has built so far.
#[cfg(test)]
pub(crate) fn contexts_built() -> usize {
    CONTEXTS_BUILT.with(Cell::get)
}

/// Output scratch for decoding series and sample payloads. The decompression context is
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
    pub(crate) fn string(&mut self) -> Result<&'a str> {
        let len = self.length()?;
        std::str::from_utf8(self.take(len)?).map_err(|_| invalid("invalid series UTF-8"))
    }
    #[inline(always)]
    pub(crate) fn varint(&mut self) -> Result<u64> {
        match self.bytes.get(self.offset) {
            Some(&byte) if byte < 128 => {
                self.offset += 1;
                Ok(u64::from(byte))
            }
            _ => self.long_varint(),
        }
    }
    #[inline(never)]
    fn long_varint(&mut self) -> Result<u64> {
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
    /// Visits the next `count` varints in order. Runs of single-byte values, the common case for
    /// deltas and small dictionaries, are checked eight at a time.
    #[inline(always)]
    pub(crate) fn varints(&mut self, count: usize, mut visit: impl FnMut(u64)) -> Result<()> {
        let mut left = count;
        while left > 0 {
            if left >= 8
                && let Some(run) = self.bytes[self.offset..].first_chunk::<8>()
                && u64::from_ne_bytes(*run) & 0x8080_8080_8080_8080 == 0
            {
                run.iter().for_each(|&byte| visit(u64::from(byte)));
                self.offset += 8;
                left -= 8;
                continue;
            }
            let step = left.min(8);
            for _ in 0..step {
                visit(self.varint()?);
            }
            left -= step;
        }
        Ok(())
    }
    pub(crate) fn end(self) -> Result<()> {
        require(self.remaining() == 0, "trailing series payload bytes")
    }
}

pub(crate) fn encode_integers(values: &[u64]) -> Vec<u8> {
    let mut out = Vec::new();
    encode_integers_into(values, &mut out);
    out
}

pub(super) fn encode_integers_into(values: &[u64], out: &mut Vec<u8>) {
    out.clear();
    out.reserve(values.len());
    let mut previous = 0u64;
    for &value in values {
        let delta = value.wrapping_sub(previous) as i64;
        put_varint(out, ((delta as u64) << 1) ^ ((delta >> 63) as u64));
        previous = value;
    }
}

pub(crate) fn decode_integers(bytes: &[u8], count: usize) -> Result<Vec<u64>> {
    require(count <= bytes.len(), "integer count exceeds payload")?;
    let mut cursor = Cursor::new(bytes);
    let mut out = Vec::with_capacity(count);
    let mut previous = 0u64;
    cursor.varints(count, |value| {
        let delta = (value >> 1) ^ (0u64.wrapping_sub(value & 1));
        previous = previous.wrapping_add(delta);
        out.push(previous);
    })?;
    cursor.end()?;
    Ok(out)
}

/// A decoded block dictionary. Code zero is null; the other values share one
/// buffer instead of one `String` each.
#[derive(Debug)]
pub(crate) struct Dictionary {
    pub(crate) values: Arc<StringArray>,
    pub(crate) codes: ScalarBuffer<u32>,
    validity: Option<NullBuffer>,
    max_value_bytes: usize,
}

impl Dictionary {
    /// Slot count, including the null slot.
    pub(crate) fn len(&self) -> usize {
        self.values.len()
    }

    pub(crate) fn value(&self, code: u32) -> Option<&str> {
        (code != 0).then(|| self.values.value(code as usize))
    }

    pub(crate) fn value_len(&self, code: u32) -> Option<usize> {
        (code != 0).then(|| self.values.value_length(code as usize) as usize)
    }

    /// UTF-8 byte length of the longest value; zero if every slot is null or empty.
    pub(crate) fn max_value_len(&self) -> usize {
        self.max_value_bytes
    }

    /// Selection preserves block order. A contiguous run can borrow both key buffers.
    pub(crate) fn keys(&self, selected: &[usize]) -> UInt32Array {
        if let Some(&start) = selected.first()
            && selected.last() == Some(&(start + selected.len() - 1))
        {
            return UInt32Array::new(
                self.codes.slice(start, selected.len()),
                self.validity
                    .as_ref()
                    .map(|v| v.slice(start, selected.len())),
            );
        }
        UInt32Array::from_iter(selected.iter().map(|&row| {
            let code = self.codes[row];
            (code != 0).then_some(code)
        }))
    }

    pub(crate) fn label(&self, row: usize) -> Option<&str> {
        self.value(self.codes[row])
    }

    pub(crate) fn retained_size(&self) -> usize {
        self.values.get_array_memory_size()
            + 2 * size_of::<usize>()
            + self.codes.inner().capacity()
            + self.validity.as_ref().map_or(0, |v| v.buffer().capacity())
    }
}

/// Distinct values kept inline before spilling to a hash table.
/// Micro-blocks (1–8 series per table) avoid hash table allocations and hashing entirely.
const SMALL_DICT_LIMIT: usize = 8;

/// A tag dictionary for one series block. Codes are emitted in row order.
/// Missing values consume a single zero byte and need no per-row lookup.
#[derive(Default)]
pub(super) struct DictionaryBuilder {
    small: SmallVec<[DictionaryEntry; SMALL_DICT_LIMIT]>,
    lookup: HashTable<DictionaryEntry>,
    hasher: DefaultHashBuilder,
    entries: Vec<u8>,
    codes: Vec<u8>,
    rows: usize,
    present: usize,
    distinct: u32,
    min_entry: Option<(usize, usize)>,
    max_entry: Option<(usize, usize)>,
}

impl DictionaryBuilder {
    #[inline]
    fn update_bounds(&mut self, start: usize, end: usize) {
        let value = &self.entries[start..end];
        match self.min_entry {
            None => {
                self.min_entry = Some((start, end));
                self.max_entry = Some((start, end));
            }
            Some((min_s, min_e)) => {
                if value < &self.entries[min_s..min_e] {
                    self.min_entry = Some((start, end));
                }
                if let Some((max_s, max_e)) = self.max_entry
                    && value > &self.entries[max_s..max_e]
                {
                    self.max_entry = Some((start, end));
                }
            }
        }
    }

    fn spill_small_to_lookup(&mut self) {
        let entries = &self.entries;
        let hasher = &self.hasher;
        self.lookup.reserve(self.small.len() * 2, |entry| {
            hasher.hash_one(entry.bytes(entries))
        });
        for entry in self.small.drain(..) {
            let hash = hasher.hash_one(entry.bytes(entries));
            self.lookup
                .insert_unique(hash, entry, |e| hasher.hash_one(e.bytes(entries)));
        }
    }

    /// The writer visits each tag at most once per row. The block row limit
    /// bounds both the number of dictionary entries and the code width.
    pub(super) fn append(&mut self, row: usize, value: &str) -> u32 {
        let bytes = value.as_bytes();
        if self.lookup.is_empty() {
            for entry in &self.small {
                if entry.bytes(&self.entries) == bytes {
                    let code = entry.code;
                    self.append_code(row, code);
                    return code;
                }
            }
            if self.small.len() < SMALL_DICT_LIMIT {
                self.distinct += 1;
                let code = self.distinct;
                self.entries.push(1);
                put_string(&mut self.entries, value);
                let start = self.entries.len() - value.len();
                let end = self.entries.len();
                self.small.push(DictionaryEntry { start, end, code });
                self.update_bounds(start, end);
                self.append_code(row, code);
                return code;
            }
            self.spill_small_to_lookup();
        }

        let entries = &mut self.entries;
        let hasher = &self.hasher;
        let hash = hasher.hash_one(bytes);
        let matches = |entry: &DictionaryEntry| entry.bytes(entries) == bytes;
        // HashTable::entry reserves before probing. A hit in a full table
        // should not grow the allocation retained across blocks.
        if self.lookup.len() == self.lookup.capacity()
            && let Some(entry) = self.lookup.find(hash, matches)
        {
            let code = entry.code;
            self.append_code(row, code);
            return code;
        }
        let next = self.distinct + 1;
        let mut inserted = None;
        let code = self
            .lookup
            .entry(hash, matches, |entry| hasher.hash_one(entry.bytes(entries)))
            .or_insert_with(|| {
                entries.push(1);
                put_string(entries, value);
                let start = entries.len() - value.len();
                let end = entries.len();
                inserted = Some((start, end));
                DictionaryEntry {
                    start,
                    end,
                    code: next,
                }
            })
            .get()
            .code;
        if let Some((start, end)) = inserted {
            self.distinct = next;
            self.update_bounds(start, end);
        }
        self.append_code(row, code);
        code
    }

    /// Appends a non-null code returned by `append` since the last `clear`.
    pub(crate) fn append_code(&mut self, row: usize, code: u32) {
        debug_assert!(row >= self.rows);
        debug_assert!(code > 0 && code <= self.distinct);
        self.codes.resize(self.codes.len() + row - self.rows, 0);
        put_varint(&mut self.codes, u64::from(code));
        self.rows = row + 1;
        self.present += 1;
    }

    pub(super) fn null_count(&self, rows: usize) -> usize {
        rows - self.present
    }

    pub(super) fn bounds(&self) -> Result<Option<(&str, &str)>> {
        let (Some((min_s, min_e)), Some((max_s, max_e))) = (self.min_entry, self.max_entry) else {
            return Ok(None);
        };
        Ok(Some((
            std::str::from_utf8(&self.entries[min_s..min_e])
                .map_err(|_| invalid("invalid series UTF-8"))?,
            std::str::from_utf8(&self.entries[max_s..max_e])
                .map_err(|_| invalid("invalid series UTF-8"))?,
        )))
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
        put_u64(out, u64::from(self.distinct) + 1);
        out.push(0);
        out.extend_from_slice(&self.entries);
        out.extend_from_slice(&self.codes);
        out.resize(out.len() + trailing, 0);
        Ok(())
    }

    pub(super) fn clear(&mut self) {
        self.small.clear();
        self.lookup.clear();
        self.entries.clear();
        self.codes.clear();
        self.rows = 0;
        self.present = 0;
        self.distinct = 0;
        self.min_entry = None;
        self.max_entry = None;
    }

    pub(super) fn capacity_bytes(&self) -> usize {
        self.entries.capacity() + self.codes.capacity() + self.lookup.allocation_size()
    }
}

/// A string in the append-only dictionary. Offsets stay valid when the byte
/// buffer reallocates, and the lookup is cleared before the bytes are reused.
#[derive(Clone, Copy)]
struct DictionaryEntry {
    start: usize,
    end: usize,
    code: u32,
}

impl DictionaryEntry {
    fn bytes<'a>(&self, entries: &'a [u8]) -> &'a [u8] {
        &entries[self.start..self.end]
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
    let dictionary = cursor.take(length)?;
    require(
        count <= cursor.remaining(),
        "dictionary code count exceeds payload",
    )?;
    let (values, max_value_bytes) = decode_dictionary_values(dictionary, count)?;
    let slots = values.len() as u64;
    let mut max_code = 0;
    let mut nulls = 0;
    let mut codes = Vec::with_capacity(count);
    cursor.varints(count, |code| {
        max_code = max_code.max(code);
        nulls += usize::from(code == 0);
        codes.push(code as u32);
    })?;
    require(
        count == 0 || (max_code < slots && max_code <= u32::MAX as u64),
        "invalid dictionary code",
    )?;
    cursor.end()?;
    let validity = (nulls > 0).then(|| NullBuffer::from_iter(codes.iter().map(|&code| code != 0)));
    Ok(Dictionary {
        values: Arc::new(values),
        codes: codes.into(),
        validity,
        max_value_bytes,
    })
}

fn decode_dictionary_values(bytes: &[u8], rows: usize) -> Result<(StringArray, usize)> {
    let mut dictionary = Cursor::new(bytes);
    let entries = dictionary.length()?;
    require(entries > 0, "invalid dictionary count")?;
    require(dictionary.u8()? == 0, "dictionary slot zero must be null")?;
    // After the null slot, even an empty string needs a presence byte and a u64 length.
    const ENTRY_OVERHEAD: usize = 1 + size_of::<u64>();
    let string_count = entries - 1;
    require(
        string_count <= rows && string_count <= dictionary.remaining() / ENTRY_OVERHEAD,
        "invalid dictionary count",
    )?;
    let payload_bytes = dictionary.remaining() - string_count * ENTRY_OVERHEAD;
    require(
        payload_bytes <= i32::MAX as usize,
        "dictionary data overflow",
    )?;
    let mut values = StringBuilder::with_capacity(entries, payload_bytes);
    // Keep slot zero so on-disk codes index the Arrow values without remapping.
    values.append_null();
    let mut unique = hashbrown::HashSet::with_capacity(string_count);
    let mut max_value_bytes = 0;
    for _ in 0..string_count {
        require(
            dictionary.u8()? == 1,
            "nonzero dictionary slot must be present",
        )?;
        let value = dictionary.string()?;
        require(unique.insert(value), "duplicate dictionary value")?;
        // A malformed length can consume later entry headers as string data.
        require(
            values.values_slice().len() + value.len() <= i32::MAX as usize,
            "dictionary data overflow",
        )?;
        max_value_bytes = max_value_bytes.max(value.len());
        values.append_value(value);
    }
    dictionary.end()?;
    Ok((values.finish(), max_value_bytes))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn varint_runs_match_single_reads() {
        // Every position of a long value within and across the eight-byte runs.
        for long in [128, 1 << 14, u64::MAX] {
            for at in 0..20 {
                let mut values: Vec<u64> = (0..20).map(|i| i * 6).collect();
                values[at] = long;
                let mut bytes = Vec::new();
                values
                    .iter()
                    .for_each(|&value| put_varint(&mut bytes, value));

                let mut actual = Vec::new();
                let mut cursor = Cursor::new(&bytes);
                cursor.varints(20, |value| actual.push(value)).unwrap();
                cursor.end().unwrap();
                assert_eq!(values, actual);

                let truncated = &bytes[..bytes.len() - 1];
                assert!(Cursor::new(truncated).varints(20, |_| {}).is_err());
            }
        }
        // The tenth byte may only carry the top bit.
        let overflow = [[255; 9].as_slice(), &[2]].concat();
        assert!(Cursor::new(&overflow).varints(1, |_| {}).is_err());
        // Codes beyond the dictionary are refused inside a run as well.
        let mut dictionary = encode_dictionary(&[Some("a"); 16]).unwrap();
        *dictionary.last_mut().unwrap() = 2;
        assert!(decode_dictionary(&dictionary, 16).is_err());
        // So is a code that only becomes valid once truncated to 32 bits.
        dictionary.pop();
        put_varint(&mut dictionary, (1 << 32) + 1);
        assert!(decode_dictionary(&dictionary, 16).is_err());
    }

    #[test]
    fn repeated_value_does_not_grow_full_dictionary() {
        let mut builder = DictionaryBuilder::default();
        builder.append(0, "first");
        // Small micro-blocks stay inline without allocating a hash table.
        assert_eq!(builder.lookup.capacity(), 0);
        for row in 1..SMALL_DICT_LIMIT {
            builder.append(row, &row.to_string());
        }
        assert_eq!(builder.lookup.capacity(), 0);
        // Inserting one more distinct value spills into the hash table.
        builder.append(SMALL_DICT_LIMIT, "spill");
        let capacity = builder.lookup.capacity();
        assert!(capacity > SMALL_DICT_LIMIT);
        for row in (SMALL_DICT_LIMIT + 1)..capacity {
            builder.append(row, &row.to_string());
        }
        assert_eq!(builder.lookup.len(), capacity);
        assert_eq!(builder.append(capacity, "first"), 1);
        assert_eq!(builder.lookup.capacity(), capacity);
        assert_eq!(builder.append(capacity + 1, "new"), capacity as u32 + 1);
        assert!(builder.lookup.capacity() > capacity);
    }

    #[test]
    fn decoded_dictionary_records_max_utf8_value_length() {
        let values = [
            None,
            Some(""),
            Some("abc"),
            Some("é"),
            Some("日本語"),
            Some("abc"),
            Some("é"),
        ];
        let bytes = encode_dictionary(&values).unwrap();
        let dictionary = decode_dictionary(&bytes, values.len()).unwrap();
        assert_eq!(dictionary.max_value_len(), "日本語".len());
        let empty = encode_dictionary(&[None, Some("")]).unwrap();
        assert_eq!(decode_dictionary(&empty, 2).unwrap().max_value_len(), 0);
    }

    #[test]
    fn invalid_dictionary_bound_is_an_error() {
        let mut builder = DictionaryBuilder::default();
        builder.append(0, "a");
        builder.append(1, "b");
        *builder.entries.last_mut().unwrap() = 0xff;
        assert!(builder.bounds().is_err());
    }
}
