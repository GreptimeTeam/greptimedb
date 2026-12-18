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

//! The exact series identity that SSTs already store.
//!
//! `tsid` is a hash, so two distinct series can share one [`MetricSeriesId`]. The
//! sparse primary key stored by the SST is exact, so every place that decides
//! whether two rows belong to the same series decides it on [`ExactSeriesKey`].

use std::cmp::Ordering;
use std::collections::HashMap;
use std::fmt;
use std::hash::{Hash, Hasher};

use bytes::Bytes;
use datatypes::arrow::buffer::Buffer;
use mito_codec::row_converter::SparseOffsetsCache;
use mito_codec::row_converter::sparse::SparsePrimaryKeyView;
use snafu::ResultExt;
use store_api::storage::ColumnId;

use crate::error::{DecodeSnafu, Result};
use crate::series_index::MetricSeriesId;

/// The exact identity of one series: its canonical sparse primary-key bytes.
///
/// The key is the SST's own encoding of
/// `(table_id, tsid, label column-id/value pairs sorted by name, non-null only)`,
/// as produced by [`mito_codec::row_converter::sparse::SparsePrimaryKeyCodec`]. No
/// second label encoding exists: callers hand in the bytes they read from the SST.
///
/// # Ordering
///
/// Identity and order are both defined on the encoded bytes only:
///
/// * `PartialEq`/`Hash` use the bytes, so two keys are the same series iff their
///   encodings are equal.
/// * `Ord` is byte-lexicographic. The reserved `table_id`/`tsid` prefix is fixed
///   width and order preserving, so this order groups every key that shares one
///   [`MetricSeriesId`] together and sorts those groups by `MetricSeriesId`.
///   Inside one group it orders by the encoded `(column_id, value)` label sequence.
///
/// This is also the order SSTs store rows in, so artifact writers receive input in
/// key order and can reject regressions instead of guessing.
///
/// `id` is always derived from `key` and never participates in comparison: every
/// comparison below reads `key` only.
///
/// # Assumptions
///
/// This is *storage* identity, not Prometheus label-set identity. It relies on the
/// existing sparse format's invariants, none of which it redefines:
///
/// * `tsid` is a stable hash for a label set within one logical table; a rebuild of
///   the same rows writes the same `tsid`.
/// * Column IDs are stable for a region, so the encoded `(column_id, value)` pairs
///   identify the same labels over time. Re-creating a region with different IDs
///   changes the key bytes.
/// * Labels are encoded in the codec's canonical order (sorted by column name), and
///   null labels are omitted while empty strings are encoded. This type never
///   normalizes either case.
///
/// Equal keys therefore mean "the same series as far as this database stores it".
/// They are not claimed to be equal to any Prometheus series identity.
#[derive(Clone)]
pub(crate) struct ExactSeriesKey {
    /// Order-preserving `(table_id, tsid)` prefix decoded from `key`.
    id: MetricSeriesId,
    /// Canonical sparse primary-key encoding of the whole series.
    key: Bytes,
}

impl ExactSeriesKey {
    /// Wraps one encoded sparse primary key after validating its framing.
    ///
    /// # Length
    ///
    /// This entry point deliberately has no length cap, and neither does any other:
    /// key length is bounded by the containers that store a key (one key per block,
    /// plus the descriptor, page, and column limits), and a cap enforced on only one
    /// entry point would let a writer publish a key another one refuses. Long labels
    /// are real data — a single 8 KiB label already encodes to a larger sparse key —
    /// so framing validation is the only requirement here.
    pub(crate) fn from_sparse_key(key: &[u8], offsets: &mut SparseOffsetsCache) -> Result<Self> {
        let mut view = SparsePrimaryKeyView::new(key, offsets).context(DecodeSnafu)?;
        // `new` validates the reserved prefix only; walk the labels so a truncated or
        // trailing-garbage key cannot become an identity that happens to share a prefix.
        view.visit_label_ids(|_| Ok(())).context(DecodeSnafu)?;
        Ok(Self::from_view(&view, key))
    }

    /// Constructs an identity from bytes already encoded or validated at the source.
    pub(crate) fn from_prevalidated_sparse_key(key: &[u8]) -> Option<Self> {
        let (table_id, tsid) =
            mito_codec::row_converter::sparse::read_prevalidated_series_ids(key)?;
        Some(Self {
            id: MetricSeriesId { table_id, tsid },
            key: Bytes::copy_from_slice(key),
        })
    }

    /// Wraps an exact key with the ID stored alongside it by the IPC writer.
    pub(crate) fn from_ipc_directory(id: MetricSeriesId, key: Bytes) -> Self {
        Self { id, key }
    }

    /// The reserved `(table_id, tsid)` prefix. It is a coarse bucket, not identity.
    pub(crate) fn id(&self) -> MetricSeriesId {
        self.id
    }

    /// The canonical bytes; the only thing that decides identity.
    pub(crate) fn bytes(&self) -> &[u8] {
        self.key.as_ref()
    }

    /// Shares the canonical key bytes with Arrow output.
    pub(crate) fn buffer(&self) -> Buffer {
        Buffer::from(self.key.clone())
    }

    /// Builds the key from a view already validated against `key`.
    fn from_view(view: &SparsePrimaryKeyView<'_, '_>, key: &[u8]) -> Self {
        Self {
            id: MetricSeriesId {
                table_id: view.table_id(),
                tsid: view.tsid(),
            },
            key: Bytes::copy_from_slice(key),
        }
    }
}

// Only `key` participates in identity. `id` is a prefix function of `key`, so a
// future field cannot accidentally join (or reorder) the identity.

impl PartialEq for ExactSeriesKey {
    fn eq(&self, other: &Self) -> bool {
        self.bytes() == other.bytes()
    }
}

impl Eq for ExactSeriesKey {}

impl PartialOrd for ExactSeriesKey {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for ExactSeriesKey {
    fn cmp(&self, other: &Self) -> Ordering {
        self.bytes().cmp(other.bytes())
    }
}

impl fmt::Debug for ExactSeriesKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ExactSeriesKey")
            .field("id", &self.id)
            .field("key", &Hex(self.bytes()))
            .finish()
    }
}

/// Lets a map keyed by the exact key be probed with the raw canonical bytes it was
/// built from, so hot loops do not allocate a key per row. `Ord`/`Eq` are byte
/// comparisons, which is exactly `[u8]`'s order, so the borrow is consistent.
impl std::borrow::Borrow<[u8]> for ExactSeriesKey {
    fn borrow(&self) -> &[u8] {
        self.bytes()
    }
}

impl Hash for ExactSeriesKey {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.bytes().hash(state);
    }
}

/// Prints at most [`HEX_LIMIT`] bytes of a key, so logs stay bounded.
struct Hex<'a>(&'a [u8]);

const HEX_LIMIT: usize = 64;

impl fmt::Debug for Hex<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        for byte in self.0.iter().take(HEX_LIMIT) {
            write!(f, "{byte:02x}")?;
        }
        if self.0.len() > HEX_LIMIT {
            write!(f, "...({} bytes)", self.0.len())?;
        }
        Ok(())
    }
}

/// Maps tag column IDs to their positions in schema order.
pub(crate) enum TagOrdinals {
    /// Direct lookup with at most two slots per tag.
    Dense {
        /// Lowest tag ID, used as the offset for slot zero.
        first: ColumnId,
        /// Schema ordinals indexed by ID minus `first`. Holes contain `u32::MAX`.
        slots: Vec<u32>,
    },
    /// Store only present IDs when a dense lookup would be too large.
    Sparse(HashMap<ColumnId, usize>),
}

impl TagOrdinals {
    pub(crate) fn new(ids: impl ExactSizeIterator<Item = ColumnId> + Clone) -> Self {
        let first = ids.clone().min().unwrap_or(0);
        let span = u64::from(ids.clone().max().unwrap_or(0) - first) + 1;
        // The full u32 ID range would need 2^32 slots.
        let span_fits = span <= u32::MAX as u64;
        // The last zero-based ordinal must stay below the u32::MAX hole marker.
        let ordinals_fit = ids.len() <= u32::MAX as usize;
        // Fall back to the map if more than half the slots would be empty.
        if !span_fits || !ordinals_fit || span > 2 * ids.len() as u64 {
            return Self::Sparse(ids.enumerate().map(|(i, id)| (id, i)).collect());
        }
        let mut slots = vec![u32::MAX; span as usize];
        for (i, id) in ids.enumerate() {
            slots[(id - first) as usize] = i as u32;
        }
        Self::Dense { first, slots }
    }

    #[inline]
    pub(crate) fn get(&self, id: ColumnId) -> Option<usize> {
        match self {
            Self::Dense { first, slots } => {
                let value = *slots.get(id.checked_sub(*first)? as usize)?;
                (value != u32::MAX).then_some(value as usize)
            }
            Self::Sparse(map) => map.get(&id).copied(),
        }
    }
}

/// Visit projected labels without allocating a string per occurrence.
pub(crate) fn visit_series_labels(
    view: &mut SparsePrimaryKeyView<'_, '_>,
    ordinals: &TagOrdinals,
    buf: &mut Vec<u8>,
    mut visit: impl FnMut(usize, &str),
) -> Result<()> {
    view.visit_labels(|id, label| {
        if let Some(ordinal) = ordinals.get(id)
            && let Some(value) = label.decode(buf)?
        {
            visit(ordinal, value);
        }
        Ok(())
    })
    .context(DecodeSnafu)
}

#[cfg(test)]
mod tests {
    use store_api::codec::PrimaryKeyEncoding;

    use super::*;
    use crate::test_util::sst_util::{new_sparse_primary_key, sst_region_metadata_with_encoding};

    fn metadata() -> std::sync::Arc<store_api::metadata::RegionMetadata> {
        std::sync::Arc::new(sst_region_metadata_with_encoding(
            PrimaryKeyEncoding::Sparse,
        ))
    }

    fn key(tags: &[&str], table_id: u32, tsid: u64) -> Vec<u8> {
        new_sparse_primary_key(tags, &metadata(), table_id, tsid)
    }

    #[test]
    fn identity_is_the_exact_key_not_the_tsid() {
        let mut offsets = SparseOffsetsCache::new();
        let first =
            ExactSeriesKey::from_sparse_key(&key(&["host-020078", "z"], 1, 7), &mut offsets)
                .unwrap();
        let partner =
            ExactSeriesKey::from_sparse_key(&key(&["host-029838", "z"], 1, 7), &mut offsets)
                .unwrap();
        assert_eq!(first.id(), partner.id());
        assert_ne!(first, partner);
        assert_ne!(first.bytes(), partner.bytes());
        let same = ExactSeriesKey::from_sparse_key(&key(&["host-020078", "z"], 1, 7), &mut offsets)
            .unwrap();
        assert_eq!(first, same);
    }

    #[test]
    fn order_groups_equal_identifiers_and_sorts_groups_by_identifier() {
        let mut offsets = SparseOffsetsCache::new();
        let mut keys = Vec::new();
        for (table_id, tsid, label) in [
            (1, 2, "b"),
            (1, 2, "a"),
            (1, 3, "a"),
            (2, 1, "a"),
            (1, 2, "c"),
        ] {
            keys.push(
                ExactSeriesKey::from_sparse_key(&key(&[label, "z"], table_id, tsid), &mut offsets)
                    .unwrap(),
            );
        }
        let mut sorted = keys.clone();
        sorted.sort();
        // Byte order sorts by (table_id, tsid) first, then by the encoded labels, and
        // every key sharing an identifier stays adjacent.
        let ids: Vec<_> = sorted.iter().map(|key| key.id()).collect();
        assert_eq!(
            ids,
            vec![
                MetricSeriesId {
                    table_id: 1,
                    tsid: 2
                },
                MetricSeriesId {
                    table_id: 1,
                    tsid: 2
                },
                MetricSeriesId {
                    table_id: 1,
                    tsid: 2
                },
                MetricSeriesId {
                    table_id: 1,
                    tsid: 3
                },
                MetricSeriesId {
                    table_id: 2,
                    tsid: 1
                },
            ]
        );
        // Ordering is decided on the encoded bytes alone.
        for pair in keys.windows(2) {
            assert_eq!(pair[0].cmp(&pair[1]), pair[0].bytes().cmp(pair[1].bytes()));
        }
        assert!(sorted.is_sorted());
    }

    #[test]
    fn long_keys_are_identity_not_an_error() {
        let mut offsets = SparseOffsetsCache::new();
        // One 8 KiB label already encodes to a sparse key past 8 KiB. Both entry points
        // must accept it: the containers that store a key bound its length, and a cap on
        // one entry point alone would publish keys another refuses.
        let label = "x".repeat(8 * 1024);
        let encoded = key(&[&label, "z"], 1, 7);
        assert!(encoded.len() > 8 * 1024, "{}", encoded.len());
        let exact = ExactSeriesKey::from_sparse_key(&encoded, &mut offsets).unwrap();
        assert_eq!(encoded, exact.bytes());
        let tag_columns = TagOrdinals::new([0, 1].into_iter());
        let mut view = SparsePrimaryKeyView::new(&encoded, &mut offsets).unwrap();
        let mut tags = [None, None];
        visit_series_labels(
            &mut view,
            &tag_columns,
            &mut Vec::new(),
            |ordinal, value| {
                tags[ordinal] = Some(value.to_owned());
            },
        )
        .unwrap();
        assert_eq!(Some(label), tags[0]);
    }

    #[test]
    fn dense_ordinals_preserve_schema_order_and_holes() {
        let map = TagOrdinals::new([7, 4, 6].into_iter());
        assert!(matches!(map, TagOrdinals::Dense { .. }));
        assert_eq!(map.get(7), Some(0));
        assert_eq!(map.get(4), Some(1));
        assert_eq!(map.get(6), Some(2));
        for id in [3, 5, 8] {
            assert_eq!(map.get(id), None);
        }

        let high = TagOrdinals::new([u32::MAX, u32::MAX - 1].into_iter());
        assert!(matches!(high, TagOrdinals::Dense { .. }));
        assert_eq!(high.get(u32::MAX), Some(0));
        assert_eq!(high.get(u32::MAX - 1), Some(1));
    }

    #[test]
    fn tag_ordinals_allow_at_most_two_slots_per_tag() {
        let dense = TagOrdinals::new([0, 3].into_iter());
        assert!(matches!(dense, TagOrdinals::Dense { .. }));
        assert_eq!(dense.get(3), Some(1));

        let sparse = TagOrdinals::new([0, 4].into_iter());
        assert!(matches!(sparse, TagOrdinals::Sparse(_)));
        assert_eq!(sparse.get(0), Some(0));
        assert_eq!(sparse.get(1), None);
        assert_eq!(sparse.get(4), Some(1));
    }

    #[test]
    fn sparse_and_empty_ordinals_do_not_allocate_by_max_id() {
        let map = TagOrdinals::new([7, u32::MAX, 0].into_iter());
        assert!(matches!(map, TagOrdinals::Sparse(_)));
        assert_eq!(map.get(7), Some(0));
        assert_eq!(map.get(u32::MAX), Some(1));
        assert_eq!(map.get(0), Some(2));
        assert_eq!(map.get(6), None);
        assert_eq!(TagOrdinals::new([].into_iter()).get(0), None);
    }

    #[test]
    fn malformed_keys_are_rejected() {
        let mut offsets = SparseOffsetsCache::new();
        assert!(ExactSeriesKey::from_sparse_key(&[], &mut offsets).is_err());
        assert!(ExactSeriesKey::from_sparse_key(&[0; 13], &mut offsets).is_err());
        let good = key(&["a", "b"], 1, 1);
        assert!(ExactSeriesKey::from_sparse_key(&good[..good.len() - 1], &mut offsets).is_err());
        assert_eq!(
            ExactSeriesKey::from_prevalidated_sparse_key(&good)
                .unwrap()
                .id(),
            MetricSeriesId {
                table_id: 1,
                tsid: 1
            }
        );
    }
}
