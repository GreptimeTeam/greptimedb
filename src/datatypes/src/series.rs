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

pub mod aggregate_state;
pub mod frame;
pub mod histogram;
pub mod raw;
pub mod samples;
pub mod time;

#[cfg(test)]
mod tests;

use std::any::Any;
use std::sync::{Arc, OnceLock};

use arrow::array::{Array, ArrayRef, DictionaryArray, StringArray, UInt32Array};
use arrow::buffer::{Buffer, OffsetBuffer};
use arrow::datatypes::UInt32Type;
use twox_hash::XxHash3_128;

use crate::error::{InvalidSeriesSnafu, Result};

/// Ordering guarantee within one stream and each of its output partitions.
///
/// Every series has strictly increasing sample positions, including across chunks; positions
/// are raw timestamps or, for evaluated series, current-stage evaluation times or grid positions.
/// They need not all be explicit times on the grid. Within one series or producer fragment,
/// no mode permits duplicate positions. `Interleaved` permits A1, B1, A2; only the latter two modes
/// keep each series contiguous. `KeyThenTime` also orders by this stream's series identity, then time:
/// raw streams use the complete bound-compatible identity (not just a TSID or hash), while
/// evaluated streams use current name/label identity, not storage primary keys or object address/hash.
/// This ordering is not a query-global ordering, partition-ownership rule, or finality guarantee.
///
/// A raw frame adapter accepts only a subset of `Interleaved`: it transports independently closed
/// producer fragment chains in sequence, allowing the same key and overlapping timestamps in
/// different fragment chains. Finality closes a fragment, not necessarily the logical series. The
/// adapter rejects switching keys before a chain closes; it does not support arbitrary multiplexing
/// of open chains, even though the general ordering permits it.
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize, Hash)]
pub enum SeriesOrdering {
    /// Series chunks may interleave; positions within each series remain strictly increasing.
    Interleaved,
    /// Each series is contiguous; distinct series need not be ordered.
    Contiguous,
    /// Series are ordered by stream identity and then by strictly increasing position.
    KeyThenTime,
}

/// A label with shared UTF-8 name and value strings.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize, Hash)]
pub struct Label {
    /// Label name.
    pub name: Arc<str>,
    /// Label value.
    pub value: Arc<str>,
}

/// The label that stands for the labels a scan read but did not keep. Its value is the sum of their
/// [`label_digest`]s, as [`omitted_labels_value`] writes it.
///
/// Native PromQL reserves this name for the scan digest.
pub const OMITTED_LABELS_DIGEST: &str = "__omitted_labels_digest";

/// The digest of one label. The digest of a label set is the wrapping sum of those of its labels,
/// so a set can be digested in parts and in any order.
pub fn label_digest(name: &str, value: &str) -> u128 {
    let seed = XxHash3_128::oneshot(name.as_bytes()) as u64;
    XxHash3_128::oneshot_with_seed(seed, value.as_bytes())
}

/// The value of [`OMITTED_LABELS_DIGEST`] for labels that sum to `digest`.
///
/// A digest leaves empty values out, so a series that has one gives its `series_id`. It then stays
/// apart from the series without that label, and still compares equal to it.
pub fn omitted_labels_value(digest: u128, series_id: Option<u64>) -> String {
    match series_id {
        Some(id) => format!("{digest:032x} {id}"),
        None => format!("{digest:032x}"),
    }
}

/// Reads only what [`omitted_labels_value`] writes. Any other value is that of an ordinary label.
fn parse_omitted_labels_digest(value: &str) -> Option<u128> {
    let (digest, id) = match value.split_once(' ') {
        Some((digest, id)) => (digest, Some(id.parse().ok()?)),
        None => (value, None),
    };
    let digest = u128::from_str_radix(digest, 16).ok()?;
    (omitted_labels_value(digest, id) == value).then_some(digest)
}

/// The PromQL-visible labels of one series: an optional metric name (`__name__`)
/// plus its name-sorted ordinary labels.
///
/// The metric name is only the `__name__` value (see [`Self::name`]); this type is
/// the whole label set a PromQL series shows. It is neither a canonical
/// matching/grouping identity nor a storage identity (read key / primary key).
#[derive(Clone)]
pub struct SeriesLabels {
    name: Option<Arc<str>>,
    tags: LabelStorage,
}

impl serde::Serialize for SeriesLabels {
    fn serialize<S: serde::Serializer>(
        &self,
        serializer: S,
    ) -> std::result::Result<S::Ok, S::Error> {
        (&self.name, self.tags()).serialize(serializer)
    }
}
impl<'de> serde::Deserialize<'de> for SeriesLabels {
    fn deserialize<D: serde::Deserializer<'de>>(
        deserializer: D,
    ) -> std::result::Result<Self, D::Error> {
        let (name, tags): (Option<Arc<str>>, Vec<Label>) =
            serde::Deserialize::deserialize(deserializer)?;
        Self::try_new(name, tags).map_err(serde::de::Error::custom)
    }
}

/// The label names a scan binds, sorted and unique. Batches refer to a label by its position here,
/// so the batches of a scan share one list however many labels each of them has.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LabelNames(Arc<[Arc<str>]>);

impl LabelNames {
    /// Rejects names that are not sorted and unique, and `__name__`, which is the metric name.
    pub fn try_new(names: Vec<Arc<str>>) -> Result<Self> {
        if names.iter().any(|name| name.as_ref() == "__name__")
            || names.windows(2).any(|pair| pair[0] >= pair[1])
        {
            return invalid_series("invalid batch label names");
        }
        Ok(Self(names.into()))
    }

    fn position(&self, label: &str) -> Option<usize> {
        self.0
            .binary_search_by(|name| name.as_ref().cmp(label))
            .ok()
    }
}

/// One label column of a batch: plain strings, or `UInt32` keys into them.
struct LabelColumn {
    name: u32,
    keys: Option<UInt32Array>,
    values: StringArray,
}

impl LabelColumn {
    fn try_new(name: u32, array: &ArrayRef) -> Option<Self> {
        let array = array.as_any();
        if let Some(values) = array.downcast_ref::<StringArray>() {
            return Some(Self {
                name,
                keys: None,
                values: values.clone(),
            });
        }
        let dict = array.downcast_ref::<DictionaryArray<UInt32Type>>()?;
        Some(Self {
            name,
            keys: Some(dict.keys().clone()),
            values: dict
                .values()
                .as_any()
                .downcast_ref::<StringArray>()?
                .clone(),
        })
    }

    /// The slot in `values` of a row that has this label.
    fn slot(&self, row: usize) -> Option<usize> {
        let slot = match &self.keys {
            Some(keys) if keys.is_null(row) => return None,
            Some(keys) => keys.value(row) as usize,
            None => row,
        };
        (!self.values.is_null(slot)).then_some(slot)
    }

    /// The rows that have this label, each with its slot in `values`. Visits only valid rows.
    fn slots(&self) -> impl Iterator<Item = (usize, usize)> + '_ {
        let (nulls, rows) = match &self.keys {
            Some(keys) => (keys.nulls(), keys.len()),
            None => (self.values.nulls(), self.values.len()),
        };
        let all = if nulls.is_none() { 0..rows } else { 0..0 };
        nulls
            .into_iter()
            .flat_map(|nulls| nulls.valid_indices())
            .chain(all)
            .filter_map(|row| Some((row, self.slot(row)?)))
    }

    fn null_count(&self) -> usize {
        match &self.keys {
            Some(keys) => keys.null_count(),
            None => self.values.null_count(),
        }
    }

    fn memory_size(&self) -> usize {
        self.values.get_array_memory_size()
            + self
                .keys
                .as_ref()
                .map_or(0, |keys| keys.get_array_memory_size())
    }
}

/// The labels of a batch.
enum BatchLayout {
    /// The columns that have a value in some row, by position in the names.
    Columnar(Vec<LabelColumn>),
    /// Only the labels that exist. A physical table can have thousands of labels of which a series
    /// has a few, and a key per row and column would then take most of the memory.
    SparseRows {
        /// The end of each row in `cells`.
        row_ends: Vec<u32>,
        /// The name and the slot in `values` of each label, by name within a row.
        cells: Vec<(u32, u32)>,
        values: StringArray,
    },
}

/// Shared, bounded series metadata and the owner of its memory reservation.
pub struct SeriesLabelBatch {
    names: LabelNames,
    rows: usize,
    layout: BatchLayout,
    _owner: Arc<dyn Any + Send + Sync>,
}

impl std::fmt::Debug for SeriesLabelBatch {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SeriesLabelBatch")
            .field("rows", &self.rows)
            .field("names", &self.names)
            .finish_non_exhaustive()
    }
}

impl SeriesLabelBatch {
    /// Creates a batch of `rows` series from label columns, each with its position in `names`.
    ///
    /// Columns use plain or UInt32 dictionary-encoded UTF-8. Null keys and values are absent
    /// labels, as is every name without a column. The owner must account for the retained buffers.
    pub fn try_new(
        names: LabelNames,
        rows: usize,
        columns: Vec<(usize, ArrayRef)>,
        owner: Arc<dyn Any + Send + Sync>,
    ) -> Result<Self> {
        let mut labels = Vec::with_capacity(columns.len());
        for (name, array) in &columns {
            if *name >= names.0.len() || array.len() != rows {
                return invalid_series("invalid batch label mapping");
            }
            let Some(column) = LabelColumn::try_new(*name as u32, array) else {
                return invalid_series("invalid batch label mapping");
            };
            if column.null_count() < rows {
                labels.push(column);
            }
        }
        labels.sort_unstable_by_key(|column| column.name);
        if labels.windows(2).any(|pair| pair[0].name == pair[1].name) {
            return invalid_series("duplicate batch label column");
        }
        let layout = match try_build_sparse_rows(&labels, rows) {
            Some(layout) => layout,
            None => BatchLayout::Columnar(labels),
        };
        Ok(Self {
            names,
            rows,
            layout,
            _owner: owner,
        })
    }

    /// A batch whose rows end at `row_ends` in `cells`, which are sorted by name within a row and
    /// point into `values`.
    fn from_cells(
        names: LabelNames,
        row_ends: Vec<u32>,
        cells: Vec<(u32, u32)>,
        values: StringArray,
        owner: Arc<dyn Any + Send + Sync>,
    ) -> Self {
        Self {
            names,
            rows: row_ends.len(),
            layout: BatchLayout::SparseRows {
                row_ends,
                cells,
                values,
            },
            _owner: owner,
        }
    }

    /// Estimates retained buffers and one row view per batch row, including lazy
    /// owned-label materialization. Shared buffers are conservatively counted per
    /// array. Additional independent views of a row need their own reservation. The names,
    /// which batches share, and their copies in each [`LocalLabels`] are not included.
    /// This is a reservation estimate, not an allocator-exact accounting contract.
    pub fn estimated_size(&self) -> usize {
        let arc_header = 2 * std::mem::size_of::<usize>();
        let row_views = self
            .rows
            .saturating_mul(std::mem::size_of::<BatchLabels>() + 2 * arc_header);
        let mut bytes = self.shared_size().saturating_add(row_views);
        for row in 0..self.rows {
            for (_, value) in self.labels(row) {
                // Vec-to-Arc conversion may temporarily retain both label arrays.
                bytes = bytes
                    .saturating_add(2 * std::mem::size_of::<Label>())
                    .saturating_add(value.len())
                    .saturating_add(arc_header + std::mem::align_of::<usize>());
            }
        }
        bytes
    }

    /// The part of [`Self::estimated_size`] that the rows share.
    fn shared_size(&self) -> usize {
        let arc_header = 2 * std::mem::size_of::<usize>();
        let retained = match &self.layout {
            BatchLayout::Columnar(columns) => columns.iter().fold(0, |bytes: usize, column| {
                bytes
                    .saturating_add(std::mem::size_of::<LabelColumn>())
                    .saturating_add(column.memory_size())
            }),
            BatchLayout::SparseRows {
                row_ends,
                cells,
                values,
            } => std::mem::size_of_val(row_ends.as_slice())
                .saturating_add(std::mem::size_of_val(cells.as_slice()))
                .saturating_add(values.get_array_memory_size()),
        };
        retained.saturating_add(std::mem::size_of::<Self>() + arc_header)
    }

    fn value(&self, name: usize, row: usize) -> Option<&str> {
        let name = name as u32;
        match &self.layout {
            BatchLayout::Columnar(columns) => {
                let index = columns
                    .binary_search_by_key(&name, |column| column.name)
                    .ok()?;
                let column = &columns[index];
                column.slot(row).map(|slot| column.values.value(slot))
            }
            BatchLayout::SparseRows {
                row_ends,
                cells,
                values,
            } => {
                let cells = &cells[row_range(row_ends, row)];
                let index = cells.binary_search_by_key(&name, |cell| cell.0).ok()?;
                Some(values.value(cells[index].1 as usize))
            }
        }
    }

    /// The labels of a row in name order, each with its position in the names.
    fn labels(&self, row: usize) -> impl Iterator<Item = (usize, &str)> {
        let (columns, sparse) = match &self.layout {
            BatchLayout::Columnar(columns) => (columns.as_slice(), None),
            BatchLayout::SparseRows {
                row_ends,
                cells,
                values,
            } => (&[][..], Some((&cells[row_range(row_ends, row)], values))),
        };
        let columns = columns.iter().filter_map(move |column| {
            let slot = column.slot(row)?;
            Some((column.name as usize, column.values.value(slot)))
        });
        let sparse = sparse.into_iter().flat_map(|(cells, values)| {
            cells
                .iter()
                .map(|(name, slot)| (*name as usize, values.value(*slot as usize)))
        });
        columns.chain(sparse)
    }
}

fn row_range(ends: &[u32], row: usize) -> std::ops::Range<usize> {
    let start = if row == 0 { 0 } else { ends[row - 1] as usize };
    start..ends[row] as usize
}

/// Gathers the labels of each row when they take at most half the memory of a key per row and
/// column. Otherwise the columns keep sharing their dictionaries.
fn try_build_sparse_rows(columns: &[LabelColumn], rows: usize) -> Option<BatchLayout> {
    /// Buffers and array headers that a column has besides its keys.
    const COLUMN_OVERHEAD: usize = 256;
    let count = columns
        .iter()
        .map(|column| rows - column.null_count())
        .sum::<usize>();
    let column_bytes = columns.len() * (rows * std::mem::size_of::<u32>() + COLUMN_OVERHEAD);
    // Rows copy the values, which columns share with the cache of the scan.
    let value_bytes = columns
        .iter()
        .map(|column| {
            column
                .values
                .offsets()
                .last()
                .zip(column.values.offsets().first())
        })
        .map(|ends| ends.map_or(0, |(last, first)| (last - first) as usize))
        .sum::<usize>();
    let row_bytes = count * std::mem::size_of::<(u32, u32)>() + value_bytes;
    if 2 * row_bytes > column_bytes || count > i32::MAX as usize {
        return None;
    }
    // Counts shifted by one row become the start, and then the end, of each row.
    let mut ends = vec![0_u32; rows + 1];
    for column in columns {
        for (row, _) in column.slots() {
            ends[row + 1] += 1;
        }
    }
    for row in 0..rows {
        ends[row + 1] += ends[row];
    }
    let mut cells = vec![(0, 0); ends[rows] as usize];
    let mut offsets = vec![0_i32];
    let mut bytes = Vec::new();
    let mut slots = Vec::new();
    for column in columns {
        slots.clear();
        slots.resize(column.values.len(), None);
        for (row, slot) in column.slots() {
            let value = match slots[slot] {
                Some(value) => value,
                None => {
                    let value = (offsets.len() - 1) as u32;
                    bytes.extend_from_slice(column.values.value(slot).as_bytes());
                    offsets.push(i32::try_from(bytes.len()).ok()?);
                    slots[slot] = Some(value);
                    value
                }
            };
            let next = &mut ends[row];
            cells[*next as usize] = (column.name, value);
            *next += 1;
        }
    }
    ends.truncate(rows);
    bytes.shrink_to_fit();
    offsets.shrink_to_fit();
    let values = StringArray::try_new(
        OffsetBuffer::new(offsets.into()),
        Buffer::from_vec(bytes),
        None,
    )
    .ok()?;
    Some(BatchLayout::SparseRows {
        row_ends: ends,
        cells,
        values,
    })
}

/// One reader's copy of the metric name and the label names, so that it does not share them with
/// other readers.
///
/// Operators clone the labels of every series they pass on, and each clone counts references to
/// these names. Partitions of a query that count on the same names wait for each other's cache
/// lines.
#[derive(Default)]
pub struct LocalLabels {
    name: Option<Arc<str>>,
    /// The names last seen and the copy of them.
    names: Option<(LabelNames, LabelNames)>,
}

impl LocalLabels {
    /// Returns `labels` with this reader's names. The row view and its materialized labels stay
    /// shared, and have the names of the reader that materializes them first. Labels that are not
    /// views of a batch keep their tags.
    pub fn localize(&mut self, labels: &SeriesLabels) -> SeriesLabels {
        let name = labels.name.as_ref().map(|name| match &self.name {
            Some(local) if local == name => local.clone(),
            _ => self.name.insert(Arc::from(name.as_ref())).clone(),
        });
        let tags = match &labels.tags {
            LabelStorage::Batch { names, row } => LabelStorage::Batch {
                names: self.localize_names(names),
                row: row.clone(),
            },
            LabelStorage::Owned(tags) => LabelStorage::Owned(tags.clone()),
        };
        SeriesLabels { name, tags }
    }

    /// The batches of a scan share one list, so a pointer comparison usually finds the copy.
    fn localize_names(&mut self, names: &LabelNames) -> LabelNames {
        match &self.names {
            Some((seen, local)) if Arc::ptr_eq(&seen.0, &names.0) || seen == names => local.clone(),
            _ => {
                let copy = names.0.iter().map(|name| Arc::from(name.as_ref()));
                let local = LabelNames(copy.collect());
                self.names.insert((names.clone(), local)).1.clone()
            }
        }
    }
}

#[derive(Clone, Debug)]
enum LabelStorage {
    Owned(Arc<[Label]>),
    Batch {
        /// Equal to the names of the row's batch.
        names: LabelNames,
        row: Arc<BatchLabels>,
    },
}

#[derive(Debug)]
struct BatchLabels {
    batch: Arc<SeriesLabelBatch>,
    row: usize,
    // Existing consumers requesting owned labels share one lazy materialization.
    materialized: OnceLock<Arc<[Label]>>,
}

impl BatchLabels {
    /// The label array this row materializes to, shared by every reader that needs owned labels.
    fn materialized(&self, names: &LabelNames) -> &Arc<[Label]> {
        self.materialized.get_or_init(|| {
            self.batch
                .labels(self.row)
                .map(|(name, value)| Label {
                    name: names.0[name].clone(),
                    value: Arc::from(value),
                })
                .collect()
        })
    }
}

impl PartialEq for SeriesLabels {
    fn eq(&self, other: &Self) -> bool {
        if self.name != other.name {
            return false;
        }
        if let (LabelStorage::Batch { row: a, .. }, LabelStorage::Batch { row: b, .. }) =
            (&self.tags, &other.tags)
            && Arc::ptr_eq(a, b)
        {
            return true;
        }
        match (self.owned_tags(), other.owned_tags()) {
            (Some(a), Some(b)) => a == b,
            _ => self.iter_tags().eq(other.iter_tags()),
        }
    }
}
impl Eq for SeriesLabels {}

impl std::fmt::Debug for SeriesLabels {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        /// The labels of a series, as a map.
        struct Tags<'a>(&'a SeriesLabels);
        impl std::fmt::Debug for Tags<'_> {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.debug_map().entries(self.0.iter_tags()).finish()
            }
        }
        f.debug_struct("SeriesLabels")
            .field("name", &self.name)
            .field("tags", &Tags(self))
            .finish()
    }
}

impl std::hash::Hash for SeriesLabels {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        std::hash::Hash::hash(&self.name, state);
        self.iter_tags()
            .for_each(|tag| std::hash::Hash::hash(&tag, state));
    }
}

impl SeriesLabels {
    /// Creates a metric name, sorting labels and rejecting duplicates or `__name__` tags.
    pub fn try_new(name: Option<Arc<str>>, mut tags: Vec<Label>) -> Result<Self> {
        tags.sort_unstable_by(|a, b| a.name.cmp(&b.name));
        if tags.iter().any(|tag| tag.name.as_ref() == "__name__") {
            return invalid_series("__name__ must be stored as the metric name");
        }
        if tags.windows(2).any(|pair| pair[0].name == pair[1].name) {
            return invalid_series("duplicate label name");
        }
        Ok(Self {
            name,
            tags: LabelStorage::Owned(tags.into()),
        })
    }

    /// Returns the metric name, if present.
    pub fn name(&self) -> Option<&str> {
        self.name.as_deref()
    }

    /// Returns the bytes of the metric name and ordinary label strings.
    pub fn logical_byte_size(&self) -> usize {
        self.name().map_or(0, str::len) + self.tag_sizes().1
    }

    /// The ordinary labels by name. Unlike [`Self::tags`], a view of a batch keeps no copy of them.
    pub fn iter_tags(&self) -> impl Iterator<Item = (&str, &str)> {
        let (owned, view) = match &self.tags {
            LabelStorage::Owned(tags) => (&tags[..], None),
            LabelStorage::Batch { names, row } => (&[][..], Some((names, row))),
        };
        let owned = owned
            .iter()
            .map(|tag| (tag.name.as_ref(), tag.value.as_ref()));
        let view = view.into_iter().flat_map(|(names, row)| {
            row.batch
                .labels(row.row)
                .map(|(name, value)| (names.0[name].as_ref(), value))
        });
        owned.chain(view)
    }

    /// The label array, unless this is a view that nothing has expanded.
    fn owned_tags(&self) -> Option<&[Label]> {
        match &self.tags {
            LabelStorage::Owned(tags) => Some(tags),
            LabelStorage::Batch { row, .. } => row.materialized.get().map(|tags| &tags[..]),
        }
    }

    /// Copies the ordinary labels that `keep` accepts, sharing the strings that are already owned.
    pub fn kept_tags(&self, keep: impl Fn(&str, &str) -> bool) -> Vec<Label> {
        match (self.owned_tags(), &self.tags) {
            (None, LabelStorage::Batch { names, row }) => (row.batch.labels(row.row))
                .filter(|(name, value)| keep(&names.0[*name], value))
                .map(|(name, value)| Label {
                    name: names.0[name].clone(),
                    value: Arc::from(value),
                })
                .collect(),
            (tags, _) => (tags.unwrap_or_default().iter())
                .filter(|tag| keep(&tag.name, &tag.value))
                .cloned()
                .collect(),
        }
    }

    /// The bytes that every view of the batch behind these labels keeps, its label names among them.
    /// Zero for owned labels.
    pub fn batch_size(&self) -> usize {
        let LabelStorage::Batch { row, .. } = &self.tags else {
            return 0;
        };
        let name = std::mem::size_of::<Arc<str>>() + 2 * std::mem::size_of::<usize>();
        let names = row.batch.names.0.iter().map(|text| name + text.len());
        row.batch.shared_size() + names.sum::<usize>()
    }

    /// The number of ordinary labels and the bytes of their names and values.
    pub fn tag_sizes(&self) -> (usize, usize) {
        self.iter_tags()
            .fold((0, 0), |(count, bytes), (name, value)| {
                (count + 1, bytes + name.len() + value.len())
            })
    }

    /// The digest of the labels whose names pass `included`, `__name__` among them. Empty values are
    /// absent labels, as in Prometheus.
    ///
    /// Two label sets are equal when their digests are. [`OMITTED_LABELS_DIGEST`] adds the digest of the
    /// labels it stands for, so a series that keeps only some labels has the digest of them all.
    pub fn digest(&self, included: impl Fn(&str) -> bool) -> u128 {
        let mut digest = 0_u128;
        let mut add = |name: &str, value: &str| {
            if value.is_empty() || !included(name) {
                return;
            }
            let label = match name {
                OMITTED_LABELS_DIGEST => parse_omitted_labels_digest(value),
                _ => None,
            };
            digest = digest.wrapping_add(label.unwrap_or_else(|| label_digest(name, value)));
        };
        if let Some(name) = self.name() {
            add("__name__", name);
        }
        self.iter_tags().for_each(|(name, value)| add(name, value));
        digest
    }

    /// Returns ordinary labels sorted by name.
    pub fn tags(&self) -> &[Label] {
        match &self.tags {
            LabelStorage::Owned(tags) => tags,
            LabelStorage::Batch { names, row } => row.materialized(names),
        }
    }

    /// Returns these labels with their label array shared rather than borrowed from a scan batch.
    ///
    /// A [`SeriesLabels::from_batch`] view keeps the whole [`SeriesLabelBatch`] alive for as long
    /// as the view is. A value that outlives the scan that produced it - a group key, a series an
    /// operator retains - should hold the materialized label array instead, so the batch can be
    /// released while the value is still alive. Owned labels share their array either way.
    pub fn detached(&self) -> Self {
        let tags = match &self.tags {
            LabelStorage::Owned(tags) => Arc::clone(tags),
            LabelStorage::Batch { names, row } => Arc::clone(row.materialized(names)),
        };
        Self {
            name: self.name.clone(),
            tags: LabelStorage::Owned(tags),
        }
    }

    /// Creates a shared row view without encoding keys or allocating owned label strings.
    pub fn from_batch(
        name: Option<Arc<str>>,
        batch: Arc<SeriesLabelBatch>,
        row: usize,
    ) -> Result<Self> {
        if row >= batch.rows {
            return invalid_series("series label row out of bounds");
        }
        Ok(Self {
            name,
            tags: LabelStorage::Batch {
                names: batch.names.clone(),
                row: Arc::new(BatchLabels {
                    batch,
                    row,
                    materialized: OnceLock::new(),
                }),
            },
        })
    }

    /// Returns a label value, distinguishing absence from an empty value.
    pub fn get(&self, label: &str) -> Option<&str> {
        if label == "__name__" {
            self.name()
        } else if let LabelStorage::Batch { names, row } = &self.tags {
            row.batch.value(names.position(label)?, row.row)
        } else {
            self.tags()
                .binary_search_by(|tag| tag.name.as_ref().cmp(label))
                .ok()
                .map(|index| self.tags()[index].value.as_ref())
        }
    }

    /// Sets the metric name or an ordinary label, preserving other shared labels.
    pub fn set(&mut self, label: &str, value: Arc<str>) -> Result<()> {
        if label == "__name__" {
            self.name = Some(value);
            return Ok(());
        }
        match self
            .tags()
            .binary_search_by(|tag| tag.name.as_ref().cmp(label))
        {
            Ok(index) => {
                let mut tags = self.tags().to_vec();
                tags[index].value = value;
                self.tags = LabelStorage::Owned(tags.into());
            }
            Err(index) => {
                let mut tags = self.tags().to_vec();
                tags.insert(
                    index,
                    Label {
                        name: Arc::from(label),
                        value,
                    },
                );
                self.tags = LabelStorage::Owned(tags.into());
            }
        }
        Ok(())
    }

    /// Removes a label or clears the metric name.
    pub fn remove(&mut self, label: &str) {
        if label == "__name__" {
            self.name = None;
        } else if let Ok(index) = self
            .tags()
            .binary_search_by(|tag| tag.name.as_ref().cmp(label))
        {
            let mut tags = self.tags().to_vec();
            tags.remove(index);
            self.tags = LabelStorage::Owned(tags.into());
        }
    }

    /// Keeps only the named labels and metric name.
    pub fn keep_only(&mut self, labels: &[&str]) {
        if !labels.contains(&"__name__") {
            self.name = None;
        }
        // Nothing to drop leaves the shared label array as the answer, so scan once and
        // return instead of building a copy of it only to throw that copy away.
        if !self.iter_tags().any(|(name, _)| !labels.contains(&name)) {
            return;
        }
        let kept = self.kept_tags(|name, _| labels.contains(&name));
        self.tags = LabelStorage::Owned(kept.into());
    }

    /// Removes the selected labels and metric name.
    pub fn remove_all(&mut self, labels: &[&str]) {
        if labels.contains(&"__name__") {
            self.name = None;
        }
        // As in `keep_only`: with no selected label present the existing array is already
        // the result, so keep sharing it rather than cloning it into a discarded vector.
        if !self.iter_tags().any(|(name, _)| labels.contains(&name)) {
            return;
        }
        let kept = self.kept_tags(|name, _| !labels.contains(&name));
        self.tags = LabelStorage::Owned(kept.into());
    }
}

fn invalid_series<T>(reason: &str) -> Result<T> {
    InvalidSeriesSnafu {
        reason: reason.to_string(),
    }
    .fail()
}
