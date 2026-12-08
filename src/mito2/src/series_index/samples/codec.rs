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
        let mut delta = 0u64;
        for i in 1..rows {
            let next = unzig(c.varint()?);
            delta = if encoding == 4 || i == 1 {
                next
            } else {
                delta.wrapping_add(next)
            };
            previous = previous.wrapping_add(delta);
            values.push(previous);
        }
    }
    c.end()?;
    if encoding == 2 {
        require(
            values.windows(2).all(|v| (v[0] as i64) <= v[1] as i64),
            "unordered sample timestamps",
        )?;
    }
    Ok(values)
}

/// Appends a null-free block as eight consecutive byte planes in little-endian order.
pub(crate) fn append_shuffled_float(values: &[Option<u64>], out: &mut Vec<u8>) {
    out.reserve(values.len() * 8);
    for byte in 0..8 {
        out.extend(
            values
                .iter()
                .flatten()
                .map(|value| value.to_le_bytes()[byte]),
        );
    }
}

/// Reconstructs the selected Float64 values from the byte planes.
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
    #[cfg(target_arch = "x86_64")]
    {
        let parts = planes.map(|plane| plane.as_chunks::<16>());
        let [a, b, c, d, e, f, g, h] = parts.map(|(words, _)| words);
        let mut values: Vec<f64> = Vec::with_capacity(selected.len());
        let groups = values.spare_capacity_mut().as_chunks_mut::<16>().0;
        for (a, b, c, d, e, f, g, h, output) in itertools::izip!(a, b, c, d, e, f, g, h, groups) {
            transpose_sixteen_rows([a, b, c, d, e, f, g, h], output);
        }
        // SAFETY: The planes all have the same length, and the reserved
        // capacity is at least that length. The loop initialized all full groups.
        unsafe { values.set_len(a.len() * 16) };
        values.extend(floats_from_planes(parts.map(|(_, tail)| tail)));
        Ok(values)
    }
    #[cfg(not(target_arch = "x86_64"))]
    {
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
}

fn floats_from_planes([a, b, c, d, e, f, g, h]: [&[u8]; 8]) -> impl Iterator<Item = f64> + '_ {
    itertools::izip!(a, b, c, d, e, f, g, h)
        .map(|(&a, &b, &c, &d, &e, &f, &g, &h)| f64::from_le_bytes([a, b, c, d, e, f, g, h]))
}

#[cfg(target_arch = "x86_64")]
fn transpose_sixteen_rows(planes: [&[u8; 16]; 8], output: &mut [std::mem::MaybeUninit<f64>; 16]) {
    use std::arch::x86_64::*;

    // SAFETY: SSE2 is part of the x86-64 baseline. Each unaligned load
    // reads one 16-byte array. Eight stores of two values each cover the
    // output array without overlap. Every bit pattern is a valid f64.
    unsafe {
        let [a, b, c, d, e, f, g, h] = planes.map(|bytes| _mm_loadu_si128(bytes.as_ptr().cast()));
        let interleave = |ab, cd, ef, gh| {
            let lo = _mm_unpacklo_epi16(ab, cd);
            let hi = _mm_unpackhi_epi16(ab, cd);
            let lo_other = _mm_unpacklo_epi16(ef, gh);
            let hi_other = _mm_unpackhi_epi16(ef, gh);
            [
                _mm_unpacklo_epi32(lo, lo_other),
                _mm_unpackhi_epi32(lo, lo_other),
                _mm_unpacklo_epi32(hi, hi_other),
                _mm_unpackhi_epi32(hi, hi_other),
            ]
        };
        let [r0, r1, r2, r3] = interleave(
            _mm_unpacklo_epi8(a, b),
            _mm_unpacklo_epi8(c, d),
            _mm_unpacklo_epi8(e, f),
            _mm_unpacklo_epi8(g, h),
        );
        let [r4, r5, r6, r7] = interleave(
            _mm_unpackhi_epi8(a, b),
            _mm_unpackhi_epi8(c, d),
            _mm_unpackhi_epi8(e, f),
            _mm_unpackhi_epi8(g, h),
        );
        for (i, values) in [r0, r1, r2, r3, r4, r5, r6, r7].into_iter().enumerate() {
            _mm_storeu_si128(output.as_mut_ptr().add(i * 2).cast(), values);
        }
    }
}

/// Transposes eight little-endian byte planes into eight float bit patterns.
#[cfg(not(target_arch = "x86_64"))]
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

#[cfg(not(target_arch = "x86_64"))]
fn interleave_bytes<const SHIFT: u32, const MASK: u64>(left: u64, right: u64) -> (u64, u64) {
    let exchanged = ((left >> SHIFT) ^ right) & MASK;
    (left ^ (exchanged << SHIFT), right ^ exchanged)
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
