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

//! Frequent Items over canonical column keys. Lookups borrow the caller's key.

use std::borrow::Borrow;
use std::hash::{Hash, Hasher};
use std::sync::Arc;

use datasketches::codec::{SketchBytes, SketchSlice};
use datasketches::error::{Error, ErrorKind};
use datasketches::frequencies::ErrorType;
use datasketches::frequencies::{FrequentItemValue, FrequentItemsSketch};
use datasketches::hash::value::raw_bytes;
use ref_cast::RefCast;
use snafu::ResultExt;

use crate::error::InvalidInputSnafu;
use crate::value;

/// A key retained by a frequency sketch. Candidate rows can share its allocation.
#[derive(Clone, Debug, Eq, PartialEq)]
struct Item(Arc<[u8]>);

/// Borrowed lookup key with the same raw-byte hash as a retained item.
#[repr(transparent)]
#[derive(Eq, PartialEq, RefCast)]
struct ItemRef([u8]);

impl ItemRef {
    /// Borrows an encoded column key for a lookup or weighted update.
    fn from_bytes(bytes: &[u8]) -> &Self {
        Self::ref_cast(bytes)
    }
}

impl Hash for ItemRef {
    fn hash<H: Hasher>(&self, state: &mut H) {
        raw_bytes::from_slice(&self.0).hash(state)
    }
}

impl Borrow<ItemRef> for Item {
    fn borrow(&self) -> &ItemRef {
        ItemRef::from_bytes(&self.0)
    }
}

impl ToOwned for ItemRef {
    type Owned = Item;

    fn to_owned(&self) -> Item {
        Item(Arc::from(&self.0))
    }
}

impl Hash for Item {
    fn hash<H: Hasher>(&self, state: &mut H) {
        ItemRef::from_bytes(&self.0).hash(state)
    }
}

impl FrequentItemValue for Item {
    fn serialize_size(item: &Self) -> usize {
        size_of::<u64>() + item.0.len()
    }

    fn serialize_value(&self, output: &mut SketchBytes) {
        value::write_item(&self.0, output);
    }

    fn deserialize_value(input: &mut SketchSlice<'_>) -> Result<Self, Error> {
        value::read_item(input).map(Self)
    }
}

/// Weighted frequency estimates over encoded keys. Repeated keys are looked up by reference.
#[derive(Debug, Clone)]
pub struct FrequentItemsState(FrequentItemsSketch<Item>);

impl FrequentItemsState {
    /// Creates an empty state with the requested maximum map size.
    pub fn new(capacity: usize) -> crate::Result<Self> {
        FrequentItemsSketch::new(capacity)
            .map(Self)
            .map_err(Into::into)
            .context(InvalidInputSnafu)
    }

    /// Configured maximum map size.
    pub fn capacity(&self) -> usize {
        self.0.max_map_size()
    }

    /// Total represented weight.
    pub fn total_weight(&self) -> u64 {
        self.0.total_weight()
    }

    /// Number of retained keys.
    pub fn num_retained(&self) -> usize {
        self.0.num_retained()
    }

    /// Maximum additive estimation error.
    pub fn maximum_error(&self) -> u64 {
        self.0.maximum_error()
    }

    /// Estimates map and retained key allocations using the largest observed key length.
    pub fn estimated_size(&self, max_key_size: usize) -> usize {
        self.0.estimated_size().saturating_add(
            self.num_retained()
                .saturating_mul(max_key_size.saturating_add(2 * size_of::<usize>())),
        )
    }

    /// Lower and upper frequency bounds for the key.
    pub fn bounds(&self, value: &[u8]) -> (u64, u64) {
        let key = ItemRef::from_bytes(value);
        (self.0.lower_bound(key), self.0.upper_bound(key))
    }

    /// Candidate keys and their frequency bounds, including all possible frequent items.
    pub fn candidates(&self) -> impl Iterator<Item = (Arc<[u8]>, u64, u64)> {
        self.0
            .frequent_items(ErrorType::NoFalseNegatives)
            .into_iter()
            .map(|row| {
                (
                    Arc::clone(&row.item().0),
                    row.lower_bound(),
                    row.upper_bound(),
                )
            })
    }
}

impl crate::SketchState for FrequentItemsState {
    type Input<'a> = &'a [u8];

    #[inline]
    fn update_repeated(&mut self, key: &[u8], weight: u64) -> crate::Result<()> {
        crate::check_weight(self.total_weight(), weight)?;
        self.0
            .update_with_weight_ref(ItemRef::from_bytes(key), weight);
        Ok(())
    }

    #[inline]
    fn merge(&mut self, other: &Self) -> crate::Result<()> {
        crate::check_weight(self.total_weight(), other.total_weight())?;
        self.0.merge(&other.0);
        Ok(())
    }

    fn encode(&self) -> crate::Result<Vec<u8>> {
        Ok(encode(&self.0))
    }

    fn decode(bytes: &[u8]) -> crate::Result<Self> {
        decode(bytes)
            .map(Self)
            .map_err(Into::into)
            .context(InvalidInputSnafu)
    }
}

// DataSketches Frequent Items v1 preamble (datasketches-rust 8ea7899).
// The current map size controls allocation on restore, independently of the counts.
const LG_MAX_MAP_SIZE_OFFSET: usize = 3;
const LG_CUR_MAP_SIZE_OFFSET: usize = 4;
const EMPTY_HEADER_LEN: usize = 8;
const NONEMPTY_HEADER_LEN: usize = 32;
const ACTIVE_ITEMS_OFFSET: usize = 8;
// Each retained entry has a u64 weight and a u64 key length before its key bytes.
const MIN_ENTRY_LEN: usize = 2 * size_of::<u64>();

/// Serializes only enough hash slots to restore the retained items.
fn encode(state: &FrequentItemsSketch<Item>) -> Vec<u8> {
    let mut image = state.serialize();
    image[LG_CUR_MAP_SIZE_OFFSET] = restore_lg_size(state.num_retained() as u32);
    image
}

/// Restores a native or compact Frequent Items image using only the slots needed
/// for its retained keys.
fn decode(bytes: &[u8]) -> Result<FrequentItemsSketch<Item>, Error> {
    if bytes.len() <= EMPTY_HEADER_LEN {
        // Upstream validates empty images and restores them at the minimum capacity.
        return FrequentItemsSketch::<Item>::deserialize(bytes);
    }
    let invalid = || Error::new(ErrorKind::InvalidData, "invalid frequent-items map size");
    let (header, entries) = bytes
        .split_at_checked(NONEMPTY_HEADER_LEN)
        .ok_or_else(invalid)?;
    let count = u32::from_le_bytes(
        *header[ACTIVE_ITEMS_OFFSET..]
            .first_chunk()
            .ok_or_else(invalid)?,
    );
    let required = restore_lg_size(count);
    let current = header[LG_CUR_MAP_SIZE_OFFSET];
    if count as usize > entries.len() / MIN_ENTRY_LEN
        || current < required
        || current > header[LG_MAX_MAP_SIZE_OFFSET]
    {
        return Err(invalid());
    }
    if current == required {
        return FrequentItemsSketch::<Item>::deserialize(bytes);
    }
    // A purge can leave a valid, sparsely occupied map. Keep its maximum size
    // and weights, but avoid allocating its historical capacity for a few keys.
    let mut compact = bytes.to_vec();
    compact[LG_CUR_MAP_SIZE_OFFSET] = required;
    FrequentItemsSketch::<Item>::deserialize(&compact)
}

fn restore_lg_size(count: u32) -> u8 {
    (u64::from(count) * 4)
        .div_ceil(3)
        .max(8)
        .next_power_of_two()
        .ilog2() as u8
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn restores_compact_map_with_weighted_keys() {
        let mut state = FrequentItemsSketch::<Item>::new(64).unwrap();
        let key = ItemRef::from_bytes(b"a\0b");
        state.update_with_weight_ref(key, 7);
        let bytes = encode(&state);
        assert_eq!(
            bytes,
            [
                4, 1, 10, 6, 3, 0, 0, 0, // v1 preamble, max 64 slots, current 8 slots
                1, 0, 0, 0, 0, 0, 0, 0, // retained items and reserved field
                7, 0, 0, 0, 0, 0, 0, 0, // stream weight
                0, 0, 0, 0, 0, 0, 0, 0, // error offset
                7, 0, 0, 0, 0, 0, 0, 0, // item weight
                3, 0, 0, 0, 0, 0, 0, 0, b'a', 0, b'b',
            ]
        );
        let restored = decode(&bytes).unwrap();
        assert_eq!(restored.max_map_size(), 64);
        assert_eq!(
            (restored.lower_bound(key), restored.upper_bound(key)),
            (7, 7)
        );
        assert!(decode(&bytes[..bytes.len() - 1]).is_err());
    }

    #[test]
    fn reads_native_image_after_purge() {
        let mut state = FrequentItemsSketch::<Item>::new(64).unwrap();
        for i in 0..49u64 {
            state.update_ref(ItemRef::from_bytes(&i.to_be_bytes()));
        }
        let key = ItemRef::from_bytes(b"kept");
        state.update_ref(key);
        let native = state.serialize();
        assert_eq!(native[LG_CUR_MAP_SIZE_OFFSET], 6);
        let restored = decode(&native).unwrap();
        assert_eq!(restored.serialize(), encode(&state));
        assert_eq!(restored.lower_bound(key), state.lower_bound(key));
        assert_eq!(restored.upper_bound(key), state.upper_bound(key));
        assert_eq!(
            FrequentItemsSketch::<Item>::deserialize(&encode(&state))
                .unwrap()
                .total_weight(),
            state.total_weight()
        );
    }

    #[test]
    fn rejects_invalid_native_capacities() {
        let mut state = FrequentItemsSketch::<Item>::new(64).unwrap();
        for i in 0..7u8 {
            state.update_ref(ItemRef::from_bytes(&[i]));
        }
        let mut image = state.serialize();
        for invalid_size in [2, 3, 7] {
            image[LG_CUR_MAP_SIZE_OFFSET] = invalid_size;
            assert!(decode(&image).is_err());
        }
        image[LG_CUR_MAP_SIZE_OFFSET] = 30;
        image[LG_MAX_MAP_SIZE_OFFSET] = 30;
        assert_eq!(
            decode(&image).unwrap().serialize()[LG_CUR_MAP_SIZE_OFFSET],
            4
        );
    }
}
