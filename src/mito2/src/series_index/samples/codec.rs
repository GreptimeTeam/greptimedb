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

//! Lossless, bounded sample column encodings. Nulls never become NaNs.

use std::ops::Range;
use std::sync::LazyLock;

use datatypes::arrow::array::UInt8Array;

use crate::error::Result;
pub(super) use crate::series_index::columnar::codec::{
    Cursor, PayloadDecoder, decompress, put_u32, put_u64, put_varint,
};
use crate::series_index::format::RegularTimestamps;
use crate::series_index::samples::{GRID_TIME_ENCODING, MAX_ROWS, invalid, require, unsupported};

pub(super) fn zig(x: i64) -> u64 {
    ((x as u64) << 1) ^ ((x >> 63) as u64)
}
pub(super) fn unzig(x: u64) -> u64 {
    (x >> 1) ^ (0u64.wrapping_sub(x & 1))
}

#[cfg(test)]
pub(super) fn encode_time(values: &[i64]) -> (u16, Vec<u8>) {
    let mut out = Vec::new();
    let encoding = append_time(values, &mut out);
    (encoding, out)
}

/// Rows of a grid timestamp block that share a base.
const TIME_RUN: usize = 256;
/// Marks a run whose rows are all on the grid, in place of a bit width.
const ON_GRID: u8 = 0xff;

/// Returns the value that makes up more than half of `values`.
fn majority(values: impl ExactSizeIterator<Item = i64> + Clone) -> Option<i64> {
    let (mut candidate, mut lead) = (0, 0usize);
    for value in values.clone() {
        if lead == 0 {
            candidate = value;
        }
        if value == candidate {
            lead += 1;
        } else {
            lead -= 1;
        }
    }
    let half = values.len() / 2;
    (values.filter(|&value| value == candidate).count() > half).then_some(candidate)
}

/// Returns the median, which is also the value of most entries if there is one.
fn common_value(values: &[i64]) -> i64 {
    majority(values.iter().copied()).unwrap_or_else(|| {
        let mut sorted = [0; TIME_RUN];
        let sorted = &mut sorted[..values.len()];
        sorted.copy_from_slice(values);
        *sorted.select_nth_unstable(values.len() / 2).1
    })
}

/// Appends increasing timestamps as a step and runs of [`TIME_RUN`] rows. A run stores its base,
/// a bitmap of the rows off `base + row * step`, and their bit-packed distances. Appends nothing
/// and returns `false` when this takes more than a byte per row.
fn append_grid_time(values: &[i64], out: &mut Vec<u8>) -> bool {
    let distance = |to: i64, from: i64| to.wrapping_sub(from);
    let mut deltas = [0; TIME_RUN];
    for (delta, pair) in deltas.iter_mut().zip(values.windows(2)) {
        *delta = distance(pair[1], pair[0]);
    }
    let step = common_value(&deltas[..TIME_RUN.min(values.len() - 1)]);
    if step <= 0 {
        return false;
    }
    let start = out.len();
    out.extend(step.to_le_bytes());
    let mut rows = 0;
    for run in values.chunks(TIME_RUN) {
        let mut offsets = [0i64; TIME_RUN];
        for (row, (offset, &value)) in offsets.iter_mut().zip(run).enumerate() {
            *offset = distance(value, run[0]).wrapping_sub(step.wrapping_mul(row as i64));
        }
        let offsets = &mut offsets[..run.len()];
        let common = common_value(offsets);
        let mut bitmap = [0u8; TIME_RUN / 8];
        let (mut min, mut max, mut off_grid) = (i64::MAX, i64::MIN, 0);
        for (row, offset) in offsets.iter_mut().enumerate() {
            *offset = distance(*offset, common);
            if *offset != 0 {
                bitmap[row / 8] |= 1 << (row % 8);
                min = min.min(*offset);
                max = max.max(*offset);
                off_grid += 1;
            }
        }
        let bitmap = &bitmap[..run.len().div_ceil(8)];
        let (bits, size) = if off_grid == 0 {
            (0, 9)
        } else {
            let bits = (64 - (distance(max, min) as u64).leading_zeros()) as usize;
            (bits, 17 + bitmap.len() + (off_grid * bits).div_ceil(8))
        };
        rows += run.len();
        // The slack covers the headers of a short last run.
        let limit = values.len().min(rows + 32);
        if bits > MAX_DELTA_BITS || out.len() - start + size > limit {
            out.truncate(start);
            return false;
        }
        out.extend(run[0].wrapping_add(common).to_le_bytes());
        if off_grid == 0 {
            out.push(ON_GRID);
            continue;
        }
        out.push(bits as u8);
        out.extend(min.to_le_bytes());
        out.extend_from_slice(bitmap);
        pack_bits(
            offsets
                .iter()
                .filter(|&&offset| offset != 0)
                .map(|&offset| distance(offset, min) as u64),
            bits,
            out,
        );
    }
    true
}

fn decode_grid_time(bytes: &[u8], rows: usize) -> Result<Vec<u64>> {
    let mut cursor = Cursor::new(bytes);
    let step = cursor.u64()?;
    require(step as i64 > 0, "invalid sample timestamp step")?;
    let mut values = Vec::with_capacity(rows);
    // Zero bytes behind the longest run keep the eight-byte reads of its last rows in bounds.
    let mut packed = [0u8; TIME_RUN * MAX_DELTA_BITS / 8 + 8];
    for start in (0..rows).step_by(TIME_RUN) {
        let len = TIME_RUN.min(rows - start);
        let base = cursor.u64()?;
        let bits = cursor.u8()?;
        values.extend((0..len as u64).map(|row| base.wrapping_add(step.wrapping_mul(row))));
        if bits == ON_GRID {
            continue;
        }
        let bits = usize::from(bits);
        require(bits <= MAX_DELTA_BITS, "invalid sample timestamp width")?;
        let min = cursor.u64()?;
        let bitmap = cursor.take(len.div_ceil(8))?;
        let off = bitmap
            .iter()
            .map(|byte| byte.count_ones() as usize)
            .sum::<usize>();
        require(
            len.is_multiple_of(8) || bitmap[len / 8] >> (len % 8) == 0,
            "invalid sample timestamp bitmap",
        )?;
        let offsets = cursor.take((off * bits).div_ceil(8))?;
        packed[..offsets.len()].copy_from_slice(offsets);
        let run = &mut values[start..];
        let mut at = 0;
        for (index, &byte) in bitmap.iter().enumerate() {
            let mut byte = byte;
            while byte != 0 {
                let row = index * 8 + byte.trailing_zeros() as usize;
                byte &= byte - 1;
                run[row] = run[row]
                    .wrapping_add(min)
                    .wrapping_add(unpack_bits(&packed, at, bits));
                at += 1;
            }
        }
    }
    cursor.end()?;
    Ok(values)
}

/// Appends values of up to [`MAX_DELTA_BITS`] bits, lowest bit first, padded to a byte.
fn pack_bits(values: impl Iterator<Item = u64>, bits: usize, out: &mut Vec<u8>) {
    let mut pending = 0u64;
    let mut filled = 0;
    for value in values {
        pending |= value << filled;
        filled += bits;
        if filled >= 64 {
            out.extend_from_slice(&pending.to_le_bytes());
            filled -= 64;
            pending = value >> (bits - filled);
        }
    }
    out.extend_from_slice(&pending.to_le_bytes()[..filled.div_ceil(8)]);
}

/// Reads value `index` of up to [`MAX_DELTA_BITS`] bits. `packed` must extend eight bytes past it.
#[inline(always)]
fn unpack_bits(packed: &[u8], index: usize, bits: usize) -> u64 {
    let bit = index * bits;
    let word = packed[bit / 8..]
        .first_chunk()
        .expect("eight padding bytes");
    (u64::from_le_bytes(*word) >> (bit % 8)) & ((1 << bits) - 1)
}

pub(super) fn append_time(values: &[i64], out: &mut Vec<u8>) -> u16 {
    let step = if values.len() == 1 {
        Some(0)
    } else {
        values[1].checked_sub(values[0])
    };
    if let Some(step) = step.filter(|&step| {
        step >= 0
            && values
                .windows(2)
                .all(|v| v[1].checked_sub(v[0]) == Some(step))
    }) {
        out.extend_from_slice(&values[0].to_le_bytes());
        put_u64(out, step as u64);
        1
    } else if append_grid_time(values, out) {
        GRID_TIME_ENCODING
    } else {
        out.extend_from_slice(&values[0].to_le_bytes());
        let mut prior = 0u64;
        for (i, pair) in values.windows(2).enumerate() {
            let delta = (pair[1] as u64).wrapping_sub(pair[0] as u64);
            put_varint(
                out,
                zig(if i == 0 {
                    delta
                } else {
                    delta.wrapping_sub(prior)
                } as i64),
            );
            prior = delta;
        }
        2
    }
}
#[cfg(test)]
pub(super) fn encode_sequence(values: &[u64]) -> (u16, Vec<u8>) {
    let mut out = Vec::new();
    let encoding = append_sequence(values, &mut out);
    (encoding, out)
}

pub(super) fn append_sequence(values: &[u64], out: &mut Vec<u8>) -> u16 {
    out.extend_from_slice(&values[0].to_le_bytes());
    if values.iter().all(|v| *v == values[0]) {
        return 3;
    }
    for pair in values.windows(2) {
        put_varint(out, zig(pair[1].wrapping_sub(pair[0]) as i64));
    }
    4
}
pub(super) fn decode_regular_time(bytes: &[u8], rows: usize) -> Result<RegularTimestamps> {
    require(
        (1..=MAX_ROWS).contains(&rows),
        "invalid samples number count",
    )?;
    let mut cursor = Cursor::new(bytes);
    let first = cursor.u64()? as i64;
    let step = cursor.u64()? as i64;
    require(
        step >= 0 && (rows != 1 || step == 0),
        "invalid sample timestamp step",
    )?;
    let time = RegularTimestamps::new(first, step as u64, rows)
        .ok_or_else(|| invalid("sample timestamp overflow"))?;
    cursor.end()?;
    Ok(time)
}

pub(super) fn decode_numbers(bytes: &[u8], encoding: u16, rows: usize) -> Result<Vec<u64>> {
    if encoding == 1 {
        return Ok(decode_regular_time(bytes, rows)?
            .iter(0..rows)
            .map(|time| time as u64)
            .collect());
    }
    require(
        (1..=MAX_ROWS).contains(&rows),
        "invalid samples number count",
    )?;
    if encoding == GRID_TIME_ENCODING {
        let values = decode_grid_time(bytes, rows)?;
        require(
            values.windows(2).all(|v| (v[0] as i64) <= v[1] as i64),
            "unordered sample timestamps",
        )?;
        return Ok(values);
    }
    if !(1..=4).contains(&encoding) {
        return Err(unsupported("samples number encoding"));
    }
    let mut c = Cursor::new(bytes);
    let first = c.u64()?;
    let mut values = Vec::with_capacity(rows);
    values.push(first);
    if encoding == 3 {
        values.resize(rows, first);
    } else {
        require(
            rows - 1 <= c.remaining(),
            "sample number count exceeds bytes",
        )?;
        let mut previous = first;
        if encoding == 4 {
            c.varints(rows - 1, |value| {
                previous = previous.wrapping_add(unzig(value));
                values.push(previous);
            })?;
        } else {
            let mut delta = 0u64;
            c.varints(rows - 1, |value| {
                delta = delta.wrapping_add(unzig(value));
                previous = previous.wrapping_add(delta);
                values.push(previous);
            })?;
        }
    }
    c.end()?;
    if encoding == 2 {
        require(
            // Without an early exit the comparison vectorizes.
            values
                .windows(2)
                .fold(true, |ordered, v| ordered & ((v[0] as i64) <= v[1] as i64)),
            "unordered sample timestamps",
        )?;
    }
    Ok(values)
}

/// Appends a null-free block as eight consecutive byte planes in little-endian order.
pub(crate) fn append_shuffled_float(values: &[f64], out: &mut Vec<u8>) {
    let start = out.len();
    let rows = values.len();
    out.resize(start + rows * 8, 0);
    let planes = &mut out[start..];
    let (groups, tail) = values.as_chunks::<8>();
    for (i, group) in groups.iter().enumerate() {
        // Transposing an 8x8 byte matrix is its own inverse.
        let words = transpose_byte_planes(group.map(f64::to_bits));
        for (byte, word) in words.iter().enumerate() {
            let at = byte * rows + i * 8;
            planes[at..at + 8].copy_from_slice(&word.to_le_bytes());
        }
    }
    for (row, value) in (rows - tail.len()..).zip(tail) {
        for (byte, bits) in value.to_le_bytes().into_iter().enumerate() {
            planes[byte * rows + row] = bits;
        }
    }
}

/// Reconstructs a contiguous range of Float64 values from the byte planes and returns
/// the number of rows whose values were reconstructed.
pub(crate) fn decode_shuffled_float_counted(
    bytes: &[u8],
    rows: usize,
    selected: Range<usize>,
) -> Result<(Vec<f64>, usize)> {
    require(
        (1..=MAX_ROWS).contains(&rows) && bytes.len() == rows * 8,
        "invalid shuffled samples float body",
    )?;
    require(
        selected.start <= selected.end && selected.end <= rows,
        "invalid shuffled samples float range",
    )?;
    let decoded_rows = selected.len();
    let planes = std::array::from_fn(|byte| {
        let start = byte * rows;
        &bytes[start + selected.start..start + selected.end]
    });
    // Amortize the transpose setup over several groups of eight rows.
    if selected.len() < 32 {
        return Ok((floats_from_planes(planes).collect(), decoded_rows));
    }
    let parts = planes.map(|plane| plane.as_chunks::<8>());
    let [a, b, c, d, e, f, g, h] = parts.map(|(words, _)| words);
    let transpose = |words: [[u8; 8]; 8]| {
        transpose_byte_planes(words.map(u64::from_le_bytes)).map(f64::from_bits)
    };
    let mut values = if selected.len() >= 128 {
        // Flattening the fixed-size groups retains their allocation, including the
        // capacity reserved for the short tail.
        let mut groups = Vec::with_capacity(selected.len().div_ceil(8));
        groups.extend(
            (0..a.len()).map(|i| transpose([a[i], b[i], c[i], d[i], e[i], f[i], g[i], h[i]])),
        );
        groups.into_flattened()
    } else {
        let mut values = Vec::with_capacity(selected.len());
        for (a, b, c, d, e, f, g, h) in itertools::izip!(a, b, c, d, e, f, g, h) {
            values.extend(transpose([*a, *b, *c, *d, *e, *f, *g, *h]));
        }
        values
    };
    values.extend(floats_from_planes(parts.map(|(_, tail)| tail)));
    Ok((values, decoded_rows))
}

#[cfg(test)]
pub(crate) fn decode_shuffled_float(
    bytes: &[u8],
    rows: usize,
    selected: Range<usize>,
) -> Result<Vec<f64>> {
    decode_shuffled_float_counted(bytes, rows, selected).map(|(values, _)| values)
}

fn floats_from_planes([a, b, c, d, e, f, g, h]: [&[u8]; 8]) -> impl Iterator<Item = f64> + '_ {
    itertools::izip!(a, b, c, d, e, f, g, h)
        .map(|(&a, &b, &c, &d, &e, &f, &g, &h)| f64::from_le_bytes([a, b, c, d, e, f, g, h]))
}

/// Transposes eight little-endian byte planes into eight float bit patterns.
fn transpose_byte_planes([a, b, c, d, e, f, g, h]: [u64; 8]) -> [u64; 8] {
    // Interleave groups of one, then two, then four bytes from adjacent planes.
    let (a, b) = interleave_bytes::<8, 0x00ff_00ff_00ff_00ff>(a, b);
    let (c, d) = interleave_bytes::<8, 0x00ff_00ff_00ff_00ff>(c, d);
    let (e, f) = interleave_bytes::<8, 0x00ff_00ff_00ff_00ff>(e, f);
    let (g, h) = interleave_bytes::<8, 0x00ff_00ff_00ff_00ff>(g, h);
    let (a, c) = interleave_bytes::<16, 0x0000_ffff_0000_ffff>(a, c);
    let (b, d) = interleave_bytes::<16, 0x0000_ffff_0000_ffff>(b, d);
    let (e, g) = interleave_bytes::<16, 0x0000_ffff_0000_ffff>(e, g);
    let (f, h) = interleave_bytes::<16, 0x0000_ffff_0000_ffff>(f, h);
    let (a, e) = interleave_bytes::<32, 0x0000_0000_ffff_ffff>(a, e);
    let (b, f) = interleave_bytes::<32, 0x0000_0000_ffff_ffff>(b, f);
    let (c, g) = interleave_bytes::<32, 0x0000_0000_ffff_ffff>(c, g);
    let (d, h) = interleave_bytes::<32, 0x0000_0000_ffff_ffff>(d, h);
    [a, b, c, d, e, f, g, h]
}

fn interleave_bytes<const SHIFT: u32, const MASK: u64>(left: u64, right: u64) -> (u64, u64) {
    let exchanged = ((left >> SHIFT) ^ right) & MASK;
    (left ^ (exchanged << SHIFT), right ^ exchanged)
}

/// Rows of one independently decodable run of a decimal block.
const DECIMAL_RUN: usize = 256;
/// First value, smallest delta and bit width.
const DECIMAL_RUN_HEADER: usize = 17;
/// A block with a constant delta: the exponent and one header.
pub(crate) const LINEAR_DECIMAL_SIZE: usize = 1 + DECIMAL_RUN_HEADER;
/// Widest delta that one unaligned eight-byte read covers at any bit offset.
const MAX_DELTA_BITS: usize = 56;
/// Set beside the exponent when one run with a constant delta covers the whole block.
const LINEAR_BLOCK: u8 = 0x80;
const POWERS_OF_TEN: [f64; 13] = [
    1e0, 1e1, 1e2, 1e3, 1e4, 1e5, 1e6, 1e7, 1e8, 1e9, 1e10, 1e11, 1e12,
];
/// Scaled values below 2^53 are exact.
const MAX_DECIMAL: u64 = 9_000_000_000_000_000;

/// Scales a value to an integer. The flag tells whether dividing restores it bit for bit.
fn scale_decimal(value: f64, scale: f64) -> (i64, bool) {
    let scaled = (value * scale).round();
    let decimal = scaled as i64;
    let restored = (decimal as f64 / scale).to_bits() == value.to_bits();
    (decimal, (scaled.abs() < MAX_DECIMAL as f64) & restored)
}

/// Scales `values` to integers by the smallest power of ten that restores each of them bit for
/// bit. NaNs, infinities and negative zeros have none.
fn scale_decimals(values: &[f64], out: &mut Vec<i64>) -> Option<u8> {
    let mut exponent = 0;
    'exponent: loop {
        let scale = POWERS_OF_TEN[exponent];
        out.clear();
        for group in values.chunks(64) {
            // Without an early exit the group vectorizes.
            let mut restored = true;
            out.extend(group.iter().map(|&value| {
                let (decimal, exact) = scale_decimal(value, scale);
                restored &= exact;
                decimal
            }));
            if !restored {
                let failed = group
                    .iter()
                    .find(|&&value| !scale_decimal(value, scale).1)?;
                // The other exponents that fail for this value need no pass over the block.
                exponent = (exponent + 1..POWERS_OF_TEN.len())
                    .find(|&next| scale_decimal(*failed, POWERS_OF_TEN[next]).1)?;
                continue 'exponent;
            }
        }
        return Some(exponent as u8);
    }
}

fn is_constant(values: &[f64]) -> bool {
    let first = values[0].to_bits();
    // Without an early exit a group vectorizes.
    values.chunks(64).all(|group| {
        group
            .iter()
            .fold(true, |same, value| same & (value.to_bits() == first))
    })
}

fn put_decimal_header(out: &mut Vec<u8>, first: i64, min: i64, bits: usize) {
    out.extend(first.to_le_bytes());
    out.extend(min.to_le_bytes());
    out.push(bits as u8);
}

/// A null-free block as deltas of integers scaled by a power of ten, without the low zero bits that
/// all deltas share. Sizes in whole pages or words have many.
#[derive(Default)]
pub(crate) struct DecimalPacker {
    decimals: Vec<i64>,
    shift: u32,
    /// The packed form up to its deltas: the exponent, the shift and the header of every
    /// [`DECIMAL_RUN`] rows.
    headers: Vec<u8>,
    /// Smallest delta and bit width of each run.
    runs: Vec<(i64, usize)>,
}

impl DecimalPacker {
    /// Prepares a block and returns its packed size, or `None` if some value is no short decimal.
    pub(crate) fn prepare(&mut self, values: &[f64]) -> Option<usize> {
        let headers = &mut self.headers;
        headers.clear();
        self.runs.clear();
        if is_constant(values) {
            let exponent = scale_decimals(&values[..1], &mut self.decimals)?;
            headers.push(exponent | LINEAR_BLOCK);
            put_decimal_header(headers, self.decimals[0], 0, 0);
            return Some(headers.len());
        }
        let exponent = scale_decimals(values, &mut self.decimals)?;
        let decimals = &self.decimals;
        let step = decimals.get(1).map_or(0, |second| second - decimals[0]);
        if decimals.windows(2).all(|pair| pair[1] - pair[0] == step) {
            headers.push(exponent | LINEAR_BLOCK);
            put_decimal_header(headers, decimals[0], step, 0);
            return Some(headers.len());
        }
        // Not zero, as the values differ.
        let used_bits = decimals
            .windows(2)
            .fold(0, |bits, pair| bits | (pair[1] - pair[0]));
        self.shift = used_bits.trailing_zeros();
        headers.extend([exponent, self.shift as u8]);
        let mut packed = 0;
        for run in decimals.chunks(DECIMAL_RUN) {
            // Scaled values stay below 2^53, so their differences cannot overflow.
            let (mut min, mut max) = (i64::MAX, i64::MIN);
            for pair in run.windows(2) {
                let delta = pair[1] - pair[0];
                min = min.min(delta);
                max = max.max(delta);
            }
            if run.len() == 1 {
                (min, max) = (0, 0);
            }
            let bits = (64 - (((max - min) >> self.shift) as u64).leading_zeros()) as usize;
            put_decimal_header(headers, run[0], min >> self.shift, bits);
            packed += ((run.len() - 1) * bits).div_ceil(8);
            self.runs.push((min, bits));
        }
        Some(headers.len() + packed)
    }

    /// Appends the prepared block with its deltas bit-packed above the smallest one of their run.
    pub(crate) fn append(&self, out: &mut Vec<u8>) {
        out.extend_from_slice(&self.headers);
        for (run, &(min, bits)) in self.decimals.chunks(DECIMAL_RUN).zip(&self.runs) {
            pack_bits(
                run.windows(2)
                    .map(|pair| ((pair[1] - pair[0] - min) >> self.shift) as u64),
                bits,
                out,
            );
        }
    }

    /// Appends the prepared block, whose deltas must differ, as byte planes for Zstd: the
    /// exponent, the shift, the number of planes, the first value, then the zigzag deltas from
    /// their lowest byte.
    pub(crate) fn append_planes(&self, out: &mut Vec<u8>) {
        let deltas = self
            .decimals
            .windows(2)
            .map(|pair| zig((pair[1] - pair[0]) >> self.shift));
        let used_bits = deltas.clone().fold(0, |bits, delta| bits | delta);
        let planes = (64 - used_bits.leading_zeros()).div_ceil(8);
        out.extend_from_slice(&self.headers[..2]);
        out.push(planes as u8);
        out.extend(self.decimals[0].to_le_bytes());
        for plane in 0..planes {
            out.extend(deltas.clone().map(|delta| (delta >> (plane * 8)) as u8));
        }
    }
}

/// Reads a run header and refuses values that no encoder writes.
fn decimal_header(cursor: &mut Cursor<'_>) -> Result<(i64, i64, usize)> {
    let first = cursor.u64()? as i64;
    let min = cursor.u64()? as i64;
    let bits = usize::from(cursor.u8()?);
    require(
        first.unsigned_abs() < MAX_DECIMAL
            && min.unsigned_abs() < 2 * MAX_DECIMAL
            && bits <= MAX_DELTA_BITS,
        "invalid decimal samples float header",
    )?;
    Ok((first, min, bits))
}

fn decimal_scale(exponent: u8) -> Result<f64> {
    POWERS_OF_TEN
        .get(usize::from(exponent))
        .copied()
        .ok_or_else(|| invalid("invalid decimal samples float exponent"))
}

/// Reads how many low zero bits the deltas of a block share.
fn decimal_shift(cursor: &mut Cursor<'_>) -> Result<u32> {
    let shift = u32::from(cursor.u8()?);
    require(
        shift < MAX_DELTA_BITS as u32,
        "invalid decimal samples float shift",
    )?;
    Ok(shift)
}

/// Refuses deltas that lose high bits when they are shifted back. `used` has every bit set that
/// one of the zigzag deltas uses.
fn check_shifted_width(used: u64, shift: u32) -> Result<()> {
    require(
        used.leading_zeros() + MAX_DELTA_BITS as u32 >= u64::BITS + shift,
        "decimal samples float delta too wide",
    )
}

/// Appends the `selected` values of a decoded run and checks the range of all of them.
fn append_decimals(
    run: &[i64],
    selected: Range<usize>,
    scale: f64,
    values: &mut Vec<f64>,
) -> Result<()> {
    let largest = run
        .iter()
        .fold(0, |largest, value| value.unsigned_abs().max(largest));
    require(largest < MAX_DECIMAL, "decimal samples float out of range")?;
    let run = &run[selected];
    if scale == 1.0 {
        values.extend(run.iter().map(|&value| value as f64));
    } else {
        values.extend(run.iter().map(|&value| value as f64 / scale));
    }
    Ok(())
}

/// Decodes a contiguous range of a decimal block, reading only the runs it touches, and
/// returns the number of rows whose values were reconstructed.
pub(crate) fn decode_decimal_float_counted(
    bytes: &[u8],
    rows: usize,
    selected: Range<usize>,
) -> Result<(Vec<f64>, usize)> {
    require(
        (1..=MAX_ROWS).contains(&rows),
        "invalid decimal samples float count",
    )?;
    require(
        selected.start <= selected.end && selected.end <= rows,
        "invalid decimal samples float range",
    )?;
    let mut cursor = Cursor::new(bytes);
    let tag = cursor.u8()?;
    let scale = decimal_scale(tag & !LINEAR_BLOCK)?;
    let mut values = Vec::with_capacity(selected.len());
    if tag & LINEAR_BLOCK != 0 {
        let (first, step, bits) = decimal_header(&mut cursor)?;
        let last = i128::from(first) + i128::from(step) * (rows as i128 - 1);
        require(
            bits == 0 && last.unsigned_abs() < u128::from(MAX_DECIMAL),
            "invalid linear samples float",
        )?;
        cursor.end()?;
        let decoded_rows = selected.len();
        values.extend(selected.map(|row| (first + step * row as i64) as f64 / scale));
        return Ok((values, decoded_rows));
    }
    let shift = decimal_shift(&mut cursor)?;
    let mut headers = Cursor::new(cursor.take(rows.div_ceil(DECIMAL_RUN) * DECIMAL_RUN_HEADER)?);
    // Zero bytes behind the longest run keep the eight-byte reads of its last deltas in bounds.
    let mut packed = [0u8; DECIMAL_RUN * MAX_DELTA_BITS / 8 + 8];
    let mut run = [0i64; DECIMAL_RUN];
    let mut decoded_rows = 0usize;
    for start in (0..rows).step_by(DECIMAL_RUN) {
        let end = rows.min(start + DECIMAL_RUN);
        let (mut value, min, bits) = decimal_header(&mut headers)?;
        check_shifted_width(zig(min) | ((1 << bits) - 1), shift)?;
        let deltas = cursor.take(((end - start - 1) * bits).div_ceil(8))?;
        if end <= selected.start || start >= selected.end {
            continue;
        }
        packed[..deltas.len()].copy_from_slice(deltas);
        run[0] = value;
        for (index, slot) in run[1..end - start].iter_mut().enumerate() {
            let delta = min.wrapping_add(unpack_bits(&packed, index, bits) as i64);
            value = value.wrapping_add(delta << shift);
            *slot = value;
        }
        decoded_rows += end - start;
        append_decimals(
            &run[..end - start],
            selected.start.max(start) - start..selected.end.min(end) - start,
            scale,
            &mut values,
        )?;
    }
    cursor.end()?;
    Ok((values, decoded_rows))
}

#[cfg(test)]
pub(crate) fn decode_decimal_float(
    bytes: &[u8],
    rows: usize,
    selected: Range<usize>,
) -> Result<Vec<f64>> {
    decode_decimal_float_counted(bytes, rows, selected).map(|(values, _)| values)
}

/// Decodes a contiguous range of a block of decimal delta planes and returns the number of
/// rows whose values were reconstructed.
pub(crate) fn decode_decimal_planes_counted(
    bytes: &[u8],
    rows: usize,
    selected: Range<usize>,
) -> Result<(Vec<f64>, usize)> {
    require(
        (1..=MAX_ROWS).contains(&rows),
        "invalid decimal samples float count",
    )?;
    require(
        selected.start <= selected.end && selected.end <= rows,
        "invalid decimal samples float range",
    )?;
    let mut cursor = Cursor::new(bytes);
    let scale = decimal_scale(cursor.u8()?)?;
    let shift = decimal_shift(&mut cursor)?;
    let planes = usize::from(cursor.u8()?);
    let mut value = cursor.u64()? as i64;
    require(
        planes <= MAX_DELTA_BITS / 8 && value.unsigned_abs() < MAX_DECIMAL,
        "invalid decimal samples float header",
    )?;
    let deltas = cursor.take(planes * (rows - 1))?;
    cursor.end()?;
    let mut values = Vec::with_capacity(selected.len());
    let mut run = [0i64; DECIMAL_RUN];
    let mut decoded_rows = 0usize;
    for start in (0..selected.end).step_by(DECIMAL_RUN) {
        let end = rows.min(start + DECIMAL_RUN);
        let run = &mut run[..end - start];
        run.fill(0);
        // The first row of the block has no delta.
        let skip = usize::from(start == 0);
        for plane in 0..planes {
            let at = plane * (rows - 1);
            let bytes = &deltas[at + start + skip - 1..at + end - 1];
            for (slot, &byte) in run[skip..].iter_mut().zip(bytes) {
                *slot |= i64::from(byte) << (plane * 8);
            }
        }
        let used = run.iter().fold(0, |used, &delta| used | delta as u64);
        check_shifted_width(used, shift)?;
        for slot in run.iter_mut() {
            value = value.wrapping_add((unzig(*slot as u64) << shift) as i64);
            *slot = value;
        }
        decoded_rows += end - start;
        let first = selected.start.clamp(start, end);
        append_decimals(
            run,
            first - start..selected.end.min(end).max(first) - start,
            scale,
            &mut values,
        )?;
    }
    Ok((values, decoded_rows))
}

#[cfg(test)]
pub(crate) fn decode_decimal_planes(
    bytes: &[u8],
    rows: usize,
    selected: Range<usize>,
) -> Result<Vec<f64>> {
    decode_decimal_planes_counted(bytes, rows, selected).map(|(values, _)| values)
}

pub(super) fn encode_float(values: &[Option<u64>]) -> Vec<u8> {
    let mut out = Vec::new();
    append_float(values, &mut out);
    out
}

pub(super) fn append_float(values: &[Option<u64>], out: &mut Vec<u8>) {
    let nullable = values.iter().any(Option::is_none);
    let bitmap_start = out.len() + 1;
    out.push(u8::from(nullable));
    if nullable {
        out.resize(bitmap_start + values.len().div_ceil(8), 0);
        for (i, value) in values.iter().enumerate() {
            if value.is_some() {
                out[bitmap_start + i / 8] |= 1 << (i % 8);
            }
        }
    }
    let mut previous = None;
    for &value in values.iter().flatten() {
        if let Some(last) = previous {
            put_varint(out, value ^ last);
        } else {
            put_u64(out, value);
        }
        previous = Some(value);
    }
}
pub(super) fn decode_float(bytes: &[u8], rows: usize, nulls: u32) -> Result<Vec<Option<u64>>> {
    require(
        (1..=MAX_ROWS).contains(&rows) && (nulls as usize) < rows,
        "invalid samples float count",
    )?;
    decode_xor(bytes, rows, nulls as usize)
}
/// Decodes an [`encode_float`] body of `rows` values without the block row cap.
///
/// The caller bounds `rows`; allocation is still bounded by `bytes`, because every value takes
/// at least one bitmap bit and every present value at least one byte.
pub(super) fn decode_xor(bytes: &[u8], rows: usize, nulls: usize) -> Result<Vec<Option<u64>>> {
    require(nulls < rows, "invalid samples value count")?;
    let mut c = Cursor::new(bytes);
    let bitmap = match c.u8()? {
        0 => {
            require(nulls == 0, "samples float null count mismatch")?;
            None
        }
        1 => {
            require(nulls > 0, "redundant samples validity bitmap")?;
            let bitmap = c.take(rows.div_ceil(8))?;
            if !rows.is_multiple_of(8) {
                require(
                    bitmap[bitmap.len() - 1] >> (rows % 8) == 0,
                    "nonzero sample validity padding",
                )?;
            }
            let present: u32 = bitmap.iter().map(|b| b.count_ones()).sum();
            require(
                present as usize + nulls == rows,
                "samples validity count mismatch",
            )?;
            Some(bitmap)
        }
        _ => return Err(unsupported("samples validity kind")),
    };
    let first = c.u64()?;
    require(
        rows - nulls - 1 <= c.remaining(),
        "sample float count exceeds bytes",
    )?;
    let mut previous = None;
    let mut out = Vec::with_capacity(rows);
    for i in 0..rows {
        if bitmap.is_none_or(|b| b[i / 8] & (1 << (i % 8)) != 0) {
            let value = match previous {
                None => first,
                Some(last) => last ^ c.varint()?,
            };
            out.push(Some(value));
            previous = Some(value);
        } else {
            out.push(None);
        }
    }
    c.end()?;
    Ok(out)
}
/// Decodes the existing XOR body for a value block with no nulls.
pub(super) fn decode_nonnull_float(bytes: &[u8], rows: usize) -> Result<Vec<f64>> {
    require(
        (1..=MAX_ROWS).contains(&rows),
        "invalid samples value count",
    )?;
    let mut cursor = Cursor::new(bytes);
    require(cursor.u8()? == 0, "invalid null-free sample validity")?;
    let mut value = cursor.u64()?;
    require(
        rows - 1 <= cursor.remaining(),
        "sample float count exceeds bytes",
    )?;
    let mut values = Vec::with_capacity(rows);
    values.push(f64::from_bits(value));
    for _ in 1..rows {
        value ^= cursor.varint()?;
        values.push(f64::from_bits(value));
    }
    cursor.end()?;
    Ok(values)
}

#[cfg(test)]
pub(super) fn encode_operations(values: &[u8]) -> (u16, Vec<u8>) {
    let mut out = Vec::new();
    let encoding = append_operations(values, &mut out);
    (encoding, out)
}

pub(super) fn append_operations(values: &[u8], out: &mut Vec<u8>) -> u16 {
    if values.iter().all(|v| *v == values[0]) {
        out.push(values[0]);
        6
    } else {
        out.extend_from_slice(values);
        7
    }
}
/// Decodes operations, sharing immutable buffers for uniform Put and Delete blocks.
pub(crate) fn decode_operations(bytes: &[u8], encoding: u16, rows: usize) -> Result<UInt8Array> {
    require(
        (1..=MAX_ROWS).contains(&rows),
        "invalid samples operation count",
    )?;
    match encoding {
        6 => {
            require(bytes.len() == 1, "invalid constant sample operation")?;
            let operation = usize::from(bytes[0]);
            require(operation <= 1, "unknown sample operation")?;

            // Bucket sizes keep the shared buffer capacity proportional to the block size.
            const BUCKETS: usize = MAX_ROWS.ilog2() as usize + 1;
            static CONSTANT: LazyLock<[[UInt8Array; BUCKETS]; 2]> = LazyLock::new(|| {
                std::array::from_fn(|operation| {
                    std::array::from_fn(|bucket| {
                        UInt8Array::from_value(operation as u8, 1 << bucket)
                    })
                })
            });
            let bucket = rows.next_power_of_two().trailing_zeros() as usize;
            Ok(CONSTANT[operation][bucket].slice(0, rows))
        }
        7 => {
            require(bytes.len() == rows, "invalid sample operation length")?;
            require(bytes.iter().all(|&v| v <= 1), "unknown sample operation")?;
            Ok(UInt8Array::from(bytes.to_vec()))
        }
        _ => Err(unsupported("samples operation encoding")),
    }
}
