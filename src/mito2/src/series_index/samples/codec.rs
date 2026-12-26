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
use crate::series_index::samples::{MAX_ROWS, invalid, require, unsupported};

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

pub(super) fn append_time(values: &[i64], out: &mut Vec<u8>) -> u16 {
    out.extend_from_slice(&values[0].to_le_bytes());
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
        put_u64(out, step as u64);
        1
    } else {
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

/// Reconstructs a contiguous range of Float64 values from the byte planes.
pub(crate) fn decode_shuffled_float(
    bytes: &[u8],
    rows: usize,
    selected: Range<usize>,
) -> Result<Vec<f64>> {
    require(
        (1..=MAX_ROWS).contains(&rows) && bytes.len() == rows * 8,
        "invalid shuffled samples float body",
    )?;
    require(
        selected.start <= selected.end && selected.end <= rows,
        "invalid shuffled samples float range",
    )?;
    let planes = std::array::from_fn(|byte| {
        let start = byte * rows;
        &bytes[start + selected.start..start + selected.end]
    });
    // Amortize the transpose setup over several groups of eight rows.
    if selected.len() < 32 {
        return Ok(floats_from_planes(planes).collect());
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
    Ok(values)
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
/// Widest delta that one unaligned eight-byte read covers at any bit offset.
const MAX_DELTA_BITS: usize = 56;
/// Set beside the exponent when one run with a constant delta covers the whole block.
const LINEAR_BLOCK: u8 = 0x80;
const POWERS_OF_TEN: [f64; 13] = [
    1e0, 1e1, 1e2, 1e3, 1e4, 1e5, 1e6, 1e7, 1e8, 1e9, 1e10, 1e11, 1e12,
];
/// Scaled values below 2^53 are exact.
const MAX_DECIMAL: u64 = 9_000_000_000_000_000;

/// How the packed form of a block compares with shuffled planes under Zstd.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum DecimalFit {
    /// Some value is no short decimal, or repeated values make the planes much smaller.
    Rejected,
    /// Either form can be the smaller one.
    Unsure,
    Smaller,
}

/// Scales `values` to integers by the smallest power of ten that restores each of them bit for
/// bit. NaNs, infinities and negative zeros have none.
fn scale_decimals(values: &[f64], out: &mut Vec<i64>) -> Option<u8> {
    'exponent: for (exponent, scale) in POWERS_OF_TEN.into_iter().enumerate() {
        out.clear();
        for &value in values {
            let scaled = (value * scale).round();
            if scaled.is_nan() || scaled.abs() >= MAX_DECIMAL as f64 {
                return None;
            }
            let decimal = scaled as i64;
            if (decimal as f64 / scale).to_bits() != value.to_bits() {
                continue 'exponent;
            }
            out.push(decimal);
        }
        return Some(exponent as u8);
    }
    None
}

fn put_decimal_header(out: &mut Vec<u8>, first: i64, min: i64, bits: usize) {
    out.extend(first.to_le_bytes());
    out.extend(min.to_le_bytes());
    out.push(bits as u8);
}

/// Replaces `out` with a null-free block as bit-packed deltas of integers scaled by a power of
/// ten: the exponent, then the header of every [`DECIMAL_RUN`] rows, then their deltas above the
/// smallest one. `out` is complete unless the block is rejected.
///
/// Zstd spends a few bytes on each change of the value and next to nothing on repeats, while
/// packing spends the widest delta of a run on every row. The packed size per change therefore
/// tells which form is smaller, without compressing the block.
pub(crate) fn pack_decimal_float(
    values: &[f64],
    decimals: &mut Vec<i64>,
    out: &mut Vec<u8>,
) -> DecimalFit {
    out.clear();
    let Some(exponent) = scale_decimals(values, decimals) else {
        return DecimalFit::Rejected;
    };
    let step = decimals.get(1).map_or(0, |second| second - decimals[0]);
    if decimals.windows(2).all(|pair| pair[1] - pair[0] == step) {
        out.push(exponent | LINEAR_BLOCK);
        put_decimal_header(out, decimals[0], step, 0);
        return DecimalFit::Smaller;
    }
    out.push(exponent);
    let mut packed = 0;
    let mut changes = 0;
    let mut widths = Vec::with_capacity(decimals.len().div_ceil(DECIMAL_RUN));
    for run in decimals.chunks(DECIMAL_RUN) {
        // Scaled values stay below 2^53, so their differences cannot overflow.
        let (mut min, mut max) = (i64::MAX, i64::MIN);
        for pair in run.windows(2) {
            let delta = pair[1] - pair[0];
            min = min.min(delta);
            max = max.max(delta);
            changes += usize::from(delta != 0);
        }
        if run.len() == 1 {
            (min, max) = (0, 0);
        }
        let bits = (64 - ((max - min) as u64).leading_zeros()) as usize;
        put_decimal_header(out, run[0], min, bits);
        packed += ((run.len() - 1) * bits).div_ceil(8);
        widths.push((min, bits));
    }
    let size = out.len() + packed;
    if size > 4 * changes + 32 {
        return DecimalFit::Rejected;
    }
    out.reserve(packed);
    for (run, (min, bits)) in decimals.chunks(DECIMAL_RUN).zip(widths) {
        let mut pending = 0u128;
        let mut filled = 0;
        for pair in run.windows(2) {
            pending |= u128::from((pair[1] - pair[0] - min) as u64) << filled;
            filled += bits;
            while filled >= 8 {
                out.push(pending as u8);
                pending >>= 8;
                filled -= 8;
            }
        }
        if filled > 0 {
            out.push(pending as u8);
        }
    }
    if size > changes + changes / 2 + 32 {
        DecimalFit::Unsure
    } else {
        DecimalFit::Smaller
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

/// Decodes a contiguous range of a decimal block, reading only the runs it touches.
pub(crate) fn decode_decimal_float(
    bytes: &[u8],
    rows: usize,
    selected: Range<usize>,
) -> Result<Vec<f64>> {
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
    let scale = *POWERS_OF_TEN
        .get(usize::from(tag & !LINEAR_BLOCK))
        .ok_or_else(|| invalid("invalid decimal samples float exponent"))?;
    let mut values = Vec::with_capacity(selected.len());
    if tag & LINEAR_BLOCK != 0 {
        let (first, step, bits) = decimal_header(&mut cursor)?;
        let last = i128::from(first) + i128::from(step) * (rows as i128 - 1);
        require(
            bits == 0 && last.unsigned_abs() < u128::from(MAX_DECIMAL),
            "invalid linear samples float",
        )?;
        cursor.end()?;
        values.extend(selected.map(|row| (first + step * row as i64) as f64 / scale));
        return Ok(values);
    }
    let mut headers = Cursor::new(cursor.take(rows.div_ceil(DECIMAL_RUN) * DECIMAL_RUN_HEADER)?);
    // Zero bytes behind the longest run keep the eight-byte reads of its last deltas in bounds.
    let mut packed = [0u8; DECIMAL_RUN * MAX_DELTA_BITS / 8 + 8];
    let mut run = [0i64; DECIMAL_RUN];
    for start in (0..rows).step_by(DECIMAL_RUN) {
        let end = rows.min(start + DECIMAL_RUN);
        let (mut value, min, bits) = decimal_header(&mut headers)?;
        let deltas = cursor.take(((end - start - 1) * bits).div_ceil(8))?;
        if end <= selected.start || start >= selected.end {
            continue;
        }
        packed[..deltas.len()].copy_from_slice(deltas);
        let mask = (1u64 << bits) - 1;
        run[0] = value;
        for (index, slot) in run[1..end - start].iter_mut().enumerate() {
            let bit = index * bits;
            let word = packed[bit / 8..].first_chunk().copied().unwrap_or_default();
            let delta = (u64::from_le_bytes(word) >> (bit % 8)) & mask;
            value = value.wrapping_add(min).wrapping_add(delta as i64);
            *slot = value;
        }
        let run = &run[selected.start.max(start) - start..selected.end.min(end) - start];
        if scale == 1.0 {
            values.extend(run.iter().map(|&value| value as f64));
        } else {
            values.extend(run.iter().map(|&value| value as f64 / scale));
        }
    }
    cursor.end()?;
    Ok(values)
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
