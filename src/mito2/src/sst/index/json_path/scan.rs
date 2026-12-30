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

//! Structural scan of a Variant value for JSON path index registration.

use index::json_path::{Builder, Edge};
use parquet::variant::VariantMetadata;

use crate::sst::index::json_path::{EdgeCache, MAX_PATH_DEPTH, MAX_ROW_VISITS};

const PRIMITIVE: u8 = 0;
const OBJECT: u8 = 2;
const ARRAY: u8 = 3;
// Highest `VariantPrimitiveType` discriminant in parquet-variant 59.2.
const MAX_PRIMITIVE_TYPE: u8 = 20;

/// The last fully validated Variant metadata dictionary of a batch.
///
/// Consecutive rows often carry byte-identical dictionaries. Validation is
/// linear in the dictionary size, so reuse the cached validated dictionary when
/// the bytes match. Only metadata accepted by [`VariantMetadata::try_new`] is
/// cached; malformed bytes are rejected without touching the entry.
#[derive(Default)]
pub(super) struct MetadataCache<'a> {
    last: Option<(&'a [u8], VariantMetadata<'a>)>,
}

impl<'a> MetadataCache<'a> {
    fn get(&mut self, bytes: &'a [u8]) -> Option<VariantMetadata<'a>> {
        if let Some((cached, dictionary)) = &self.last
            && *cached == bytes
        {
            return Some(dictionary.clone());
        }
        let dictionary = VariantMetadata::try_new(bytes).ok()?;
        if !dictionary.is_fully_validated() {
            return None;
        }
        self.last = Some((bytes, dictionary.clone()));
        Some(dictionary)
    }
}

/// Registers the object keys and array elements of one Variant row without
/// decoding scalar values. Returns `None` for unsupported structure, when the root
/// is not an object, or the walk exceeds the depth, visit or builder limits.
pub(super) fn scan<'a>(
    metadata: &'a [u8],
    value: &[u8],
    builder: &mut Builder,
    cache: &mut EdgeCache<'a>,
    dictionaries: &mut MetadataCache<'a>,
) -> Option<()> {
    let header = *value.first()?;
    if header & 0x03 != OBJECT {
        return None;
    }
    let metadata = dictionaries.get(metadata)?;
    let mut scanner = Scanner {
        metadata,
        builder,
        cache,
        visits: 0,
    };
    scanner.value(value, 0, 0)
}

struct Scanner<'a, 'b> {
    metadata: VariantMetadata<'a>,
    builder: &'b mut Builder,
    cache: &'b mut EdgeCache<'a>,
    visits: usize,
}

impl Scanner<'_, '_> {
    fn value(&mut self, value: &[u8], node: u32, depth: usize) -> Option<()> {
        if depth > MAX_PATH_DEPTH {
            return None;
        }
        self.visits = self.visits.checked_add(1)?;
        if self.visits > MAX_ROW_VISITS {
            return None;
        }
        let header = *value.first()?;
        match header & 0x03 {
            OBJECT => self.object(value, header, node, depth),
            ARRAY => self.array(value, header, node, depth),
            PRIMITIVE if header >> 2 > MAX_PRIMITIVE_TYPE => None,
            _ => Some(()),
        }
    }

    fn object(&mut self, value: &[u8], header: u8, node: u32, depth: usize) -> Option<()> {
        // In `header >> 2`: low two bits are offset size - 1, next two are field id
        // size - 1, and bit 4 makes the element count four bytes.
        let bits = header >> 2;
        let offset_size = usize::from(bits & 0x03) + 1;
        let id_size = usize::from((bits >> 2) & 0x03) + 1;
        let count_size = if bits & 0x10 != 0 { 4 } else { 1 };
        let count = read_uint(value, 1, count_size)?;
        let ids_start = 1 + count_size;
        let ids_end = ids_start.checked_add(count.checked_mul(id_size)?)?;
        let offsets_end = ids_end.checked_add(count.checked_add(1)?.checked_mul(offset_size)?)?;
        let ids = value.get(ids_start..ids_end)?;
        let offsets = value.get(ids_end..offsets_end)?;
        let data_size = read_uint(offsets, count.checked_mul(offset_size)?, offset_size)?;
        let data = value.get(offsets_end..offsets_end.checked_add(data_size)?)?;
        // Field offsets are not necessarily monotonic, so every value starts at its own offset.
        for i in 0..count {
            let id = read_uint(ids, i.checked_mul(id_size)?, id_size)?;
            let offset = read_uint(offsets, i.checked_mul(offset_size)?, offset_size)?;
            let name = self.metadata.get(id).ok()?;
            let child = self.cache.field(self.builder, node, id, name)?;
            self.value(data.get(offset..)?, child, depth + 1)?;
        }
        Some(())
    }

    fn array(&mut self, value: &[u8], header: u8, node: u32, depth: usize) -> Option<()> {
        // In `header >> 2`: low two bits are offset size - 1, and bit 2 makes the
        // element count four bytes.
        let bits = header >> 2;
        let offset_size = usize::from(bits & 0x03) + 1;
        let count_size = if bits & 0x04 != 0 { 4 } else { 1 };
        let count = read_uint(value, 1, count_size)?;
        let offsets_start = 1 + count_size;
        let offsets_end =
            offsets_start.checked_add(count.checked_add(1)?.checked_mul(offset_size)?)?;
        let offsets = value.get(offsets_start..offsets_end)?;
        if read_uint(offsets, 0, offset_size)? != 0 {
            return None;
        }
        let data_size = read_uint(offsets, count.checked_mul(offset_size)?, offset_size)?;
        let data = value.get(offsets_end..offsets_end.checked_add(data_size)?)?;
        if count == 0 {
            return Some(());
        }
        let element = self.builder.child(node, Edge::ArrayElement)?;
        for i in 0..count {
            let start = read_uint(offsets, i.checked_mul(offset_size)?, offset_size)?;
            let end = read_uint(
                offsets,
                i.checked_add(1)?.checked_mul(offset_size)?,
                offset_size,
            )?;
            self.value(data.get(start..end)?, element, depth + 1)?;
        }
        Some(())
    }
}

/// Reads a one- to four-byte little-endian unsigned integer.
fn read_uint(bytes: &[u8], offset: usize, width: usize) -> Option<usize> {
    let end = offset.checked_add(width)?;
    let mut raw = [0u8; 4];
    raw.get_mut(..width)?
        .copy_from_slice(bytes.get(offset..end)?);
    usize::try_from(u32::from_le_bytes(raw)).ok()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn metadata_cache_reuses_only_equal_validated_dictionaries() {
        let first = [0x01, 0x01, 0x00, 0x01, b'a'];
        let same = [0x01, 0x01, 0x00, 0x01, b'a'];
        let other = [0x01, 0x01, 0x00, 0x01, b'b'];
        let malformed = [0x01, 0x01, 0x00, 0x01, 0xff];
        let mut cache = MetadataCache::default();

        assert_eq!(cache.get(&first).unwrap().get(0).unwrap(), "a");
        assert!(cache.last.as_ref().unwrap().0.as_ptr() == first.as_ptr());

        // Equal bytes at another address reuse the entry without replacing it.
        assert_eq!(cache.get(&same).unwrap().get(0).unwrap(), "a");
        assert!(cache.last.as_ref().unwrap().0.as_ptr() == first.as_ptr());

        // Different bytes are validated and replace the entry.
        assert_eq!(cache.get(&other).unwrap().get(0).unwrap(), "b");
        assert!(cache.last.as_ref().unwrap().0.as_ptr() == other.as_ptr());

        // Malformed metadata is rejected without replacing the cached entry.
        assert!(cache.get(&malformed).is_none());
        assert!(cache.last.as_ref().unwrap().0.as_ptr() == other.as_ptr());
    }
}
