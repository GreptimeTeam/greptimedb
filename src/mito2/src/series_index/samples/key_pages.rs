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

//! Independent 64 KiB frames for the logical key stream within one group.

use crate::error::Result;
use crate::series_index::samples::{invalid, require};

pub(super) const PAGE_BYTES: usize = 64 * 1024;

/// A u32 stored length per frame precedes the concatenated frames.
/// Equal stored and logical lengths identify raw frames.
pub(super) fn encode(keys: &[u8], compressor: &mut zstd::bulk::Compressor<'_>) -> Result<Vec<u8>> {
    let count = keys.len().div_ceil(PAGE_BYTES);
    let mut bytes = vec![0; count * 4];
    for (i, raw) in keys.chunks(PAGE_BYTES).enumerate() {
        let compressed = compressor
            .compress(raw)
            .map_err(|e| invalid(format!("sample key compression: {e}")))?;
        let stored = if compressed.len() < raw.len() {
            &compressed
        } else {
            raw
        };
        bytes[i * 4..i * 4 + 4].copy_from_slice(&(stored.len() as u32).to_le_bytes());
        bytes.extend_from_slice(stored);
    }
    Ok(bytes)
}

pub(super) fn offsets(
    directory: &[u8],
    logical: u64,
    physical: std::ops::Range<u64>,
) -> Result<Vec<u64>> {
    let mut offsets = Vec::with_capacity(directory.len() / 4 + 1);
    let mut position = physical
        .start
        .checked_add(directory.len() as u64)
        .ok_or_else(|| invalid("key directory overflow"))?;
    let mut remaining = logical;
    offsets.push(position);
    let (entries, trailing) = directory.as_chunks::<4>();
    require(trailing.is_empty(), "truncated key page directory entry")?;
    for &entry in entries {
        let size = u64::from(u32::from_le_bytes(entry));
        let decoded = remaining.min(PAGE_BYTES as u64);
        require(
            size > 0 && size <= decoded,
            "invalid stored key frame length",
        )?;
        remaining -= decoded;
        position = position
            .checked_add(size)
            .filter(|p| *p <= physical.end)
            .ok_or_else(|| invalid("key frame outside group"))?;
        offsets.push(position);
    }
    require(
        remaining == 0 && position == physical.end,
        "invalid key page directory",
    )?;
    Ok(offsets)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn raw_key_frame_has_only_length_and_payload() {
        let expected = include_bytes!(
            "../../../../../tests/compatibility/wire/mito_columnar_samples/raw-key-frame.bin"
        );
        let encoded = encode(b"abc", &mut zstd::bulk::Compressor::new(1).unwrap()).unwrap();
        assert_eq!(encoded, expected);
        assert_eq!(offsets(&expected[..4], 3, 0..7).unwrap(), [4, 7]);
        assert!(offsets(&[4, 0, 0, 0], 3, 0..7).is_err());
        assert!(offsets(&expected[..4], 3, 0..6).is_err());
    }
}
