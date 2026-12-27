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

use arrow::array::{Array, DictionaryArray, StringArray};
use arrow::datatypes::UInt32Type;
use arrow::record_batch::RecordBatch;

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

/// The PromQL-visible labels of one series: an optional metric name (`__name__`)
/// plus its name-sorted ordinary labels.
///
/// The metric name is only the `__name__` value (see [`Self::name`]); this type is
/// the whole label set a PromQL series shows. It is neither a canonical
/// matching/grouping identity nor a storage identity (read key / primary key).
#[derive(Clone, Debug)]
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

/// Shared, bounded series metadata and the owner of its memory reservation.
/// Labels use plain or UInt32 dictionary-encoded UTF-8. Null keys and values are absent.
pub struct SeriesLabelBatch {
    batch: RecordBatch,
    columns: Vec<(Arc<str>, usize)>,
    _owner: Arc<dyn Any + Send + Sync>,
}

impl std::fmt::Debug for SeriesLabelBatch {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SeriesLabelBatch")
            .field("rows", &self.batch.num_rows())
            .field("columns", &self.columns)
            .finish_non_exhaustive()
    }
}

impl SeriesLabelBatch {
    /// Validates mappings once. The owner must account for the retained backing buffers.
    pub fn try_new(
        batch: RecordBatch,
        mut columns: Vec<(Arc<str>, usize)>,
        owner: Arc<dyn Any + Send + Sync>,
    ) -> Result<Self> {
        columns.sort_unstable_by(|a, b| a.0.cmp(&b.0));
        if columns.iter().any(|(name, index)| {
            name.as_ref() == "__name__"
                || batch.columns().get(*index).is_none_or(|array| {
                    let array = array.as_any();
                    !array.is::<StringArray>()
                        && array
                            .downcast_ref::<DictionaryArray<UInt32Type>>()
                            .is_none_or(|dict| !dict.values().as_any().is::<StringArray>())
                })
        }) || columns.windows(2).any(|p| p[0].0 == p[1].0)
        {
            return invalid_series("invalid batch label mapping");
        }
        Ok(Self {
            batch,
            columns,
            _owner: owner,
        })
    }

    /// Estimates retained buffers and two row views per batch row, the shared one and the one
    /// [`LocalLabels`] makes from it, including lazy owned-label materialization of one of
    /// them. The names [`LocalLabels`] copies once per reader are not included. Shared buffers
    /// are conservatively counted per array. Additional independent views of a row need their
    /// own reservation.
    /// This is a reservation estimate, not an allocator-exact accounting contract.
    pub fn estimated_size(&self) -> usize {
        let arc_header = 2 * std::mem::size_of::<usize>();
        let row_views = self
            .batch
            .num_rows()
            .saturating_mul(2 * (std::mem::size_of::<BatchLabels>() + arc_header));
        let mut bytes = self
            .batch
            .get_array_memory_size()
            .saturating_add(std::mem::size_of::<Self>() + arc_header)
            .saturating_add(
                self.columns
                    .capacity()
                    .saturating_mul(std::mem::size_of::<(Arc<str>, usize)>()),
            )
            .saturating_add(row_views);
        for (name, column) in &self.columns {
            bytes = bytes.saturating_add(name.len() + arc_header);
            for row in 0..self.batch.num_rows() {
                if let Some(value) = self.value(*column, row) {
                    // Vec-to-Arc conversion may temporarily retain both label arrays.
                    bytes = bytes
                        .saturating_add(2 * std::mem::size_of::<Label>())
                        .saturating_add(value.len())
                        .saturating_add(arc_header + std::mem::align_of::<usize>());
                }
            }
        }
        bytes.saturating_add(self.batch.num_rows().saturating_mul(arc_header))
    }

    fn value(&self, column: usize, row: usize) -> Option<&str> {
        let array = self.batch.column(column).as_any();
        let (strings, row) = if let Some(strings) = array.downcast_ref::<StringArray>() {
            (strings, row)
        } else {
            let dict = array.downcast_ref::<DictionaryArray<UInt32Type>>()?;
            let key = dict.key(row)?;
            (dict.values().as_any().downcast_ref::<StringArray>()?, key)
        };
        (!strings.is_null(row)).then(|| strings.value(row))
    }
}

/// Copies the metric name and the label names of batch-backed series that one reader returns, so
/// that it does not share them with other readers.
///
/// Operators clone the labels of every series they pass on, and each clone counts references to
/// these names. Partitions of a query that count on the same names wait for each other's cache
/// lines.
#[derive(Default)]
pub struct LocalLabels {
    /// The shared metric name seen last, and its copy.
    name: Option<(Arc<str>, Arc<str>)>,
    /// The shared batches seen so far, and their copies, which share the label values.
    batches: Vec<(Arc<SeriesLabelBatch>, Arc<SeriesLabelBatch>)>,
}

impl LocalLabels {
    /// Returns labels equal to `labels` that refer to this reader's names. Labels that are not
    /// views of a batch keep their tags.
    pub fn localize(&mut self, labels: &SeriesLabels) -> SeriesLabels {
        let name = labels.name.as_ref().map(|name| match &self.name {
            Some((shared, local)) if Arc::ptr_eq(shared, name) => local.clone(),
            _ => {
                let local: Arc<str> = Arc::from(name.as_ref());
                self.name = Some((name.clone(), local.clone()));
                local
            }
        });
        let tags = match &labels.tags {
            LabelStorage::Batch(view) => LabelStorage::Batch(Arc::new(BatchLabels {
                batch: self.local_batch(&view.batch),
                row: view.row,
                materialized: OnceLock::new(),
            })),
            LabelStorage::Owned(tags) => LabelStorage::Owned(tags.clone()),
        };
        SeriesLabels { name, tags }
    }

    fn local_batch(&mut self, shared: &Arc<SeriesLabelBatch>) -> Arc<SeriesLabelBatch> {
        // Neighbouring series are mostly rows of the same batch, the newest one.
        if let Some((_, local)) = self
            .batches
            .iter()
            .rev()
            .find(|(known, _)| Arc::ptr_eq(known, shared))
        {
            return local.clone();
        }
        let local = Arc::new(SeriesLabelBatch {
            batch: shared.batch.clone(),
            columns: shared
                .columns
                .iter()
                .map(|(name, column)| (Arc::from(name.as_ref()), *column))
                .collect(),
            _owner: shared._owner.clone(),
        });
        self.batches.push((shared.clone(), local.clone()));
        local
    }
}

#[derive(Clone, Debug)]
enum LabelStorage {
    Owned(Arc<[Label]>),
    Batch(Arc<BatchLabels>),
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
    fn materialized(&self) -> &Arc<[Label]> {
        self.materialized.get_or_init(|| {
            self.batch
                .columns
                .iter()
                .filter_map(|(name, column)| {
                    self.batch.value(*column, self.row).map(|value| Label {
                        name: name.clone(),
                        value: Arc::from(value),
                    })
                })
                .collect::<Vec<_>>()
                .into()
        })
    }
}

impl PartialEq for SeriesLabels {
    fn eq(&self, other: &Self) -> bool {
        if self.name != other.name {
            return false;
        }
        if let (LabelStorage::Batch(a), LabelStorage::Batch(b)) = (&self.tags, &other.tags)
            && Arc::ptr_eq(a, b)
        {
            return true;
        }
        self.tags() == other.tags()
    }
}
impl Eq for SeriesLabels {}

impl std::hash::Hash for SeriesLabels {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        std::hash::Hash::hash(&self.name, state);
        std::hash::Hash::hash(self.tags(), state);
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
        let name_bytes = self.name().map_or(0, str::len);
        match &self.tags {
            LabelStorage::Owned(tags) => tags.iter().fold(name_bytes, |bytes, tag| {
                bytes
                    .saturating_add(tag.name.len())
                    .saturating_add(tag.value.len())
            }),
            LabelStorage::Batch(labels) => {
                labels
                    .batch
                    .columns
                    .iter()
                    .fold(name_bytes, |bytes, (name, column)| {
                        labels
                            .batch
                            .value(*column, labels.row)
                            .map_or(bytes, |value| {
                                bytes.saturating_add(name.len()).saturating_add(value.len())
                            })
                    })
            }
        }
    }

    /// Returns ordinary labels sorted by name.
    pub fn tags(&self) -> &[Label] {
        match &self.tags {
            LabelStorage::Owned(tags) => tags,
            LabelStorage::Batch(labels) => labels.materialized(),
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
            LabelStorage::Batch(labels) => Arc::clone(labels.materialized()),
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
        if row >= batch.batch.num_rows() {
            return invalid_series("series label row out of bounds");
        }
        Ok(Self {
            name,
            tags: LabelStorage::Batch(Arc::new(BatchLabels {
                batch,
                row,
                materialized: OnceLock::new(),
            })),
        })
    }

    /// Returns a label value, distinguishing absence from an empty value.
    pub fn get(&self, label: &str) -> Option<&str> {
        if label == "__name__" {
            self.name()
        } else if let LabelStorage::Batch(labels) = &self.tags {
            let i = labels
                .batch
                .columns
                .binary_search_by(|(name, _)| name.as_ref().cmp(label))
                .ok()?;
            labels.batch.value(labels.batch.columns[i].1, labels.row)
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
        if !self
            .tags()
            .iter()
            .any(|tag| !labels.contains(&tag.name.as_ref()))
        {
            return;
        }
        let kept: Vec<_> = self
            .tags()
            .iter()
            .filter(|tag| labels.contains(&tag.name.as_ref()))
            .cloned()
            .collect();
        self.tags = LabelStorage::Owned(kept.into());
    }

    /// Removes the selected labels and metric name.
    pub fn remove_all(&mut self, labels: &[&str]) {
        if labels.contains(&"__name__") {
            self.name = None;
        }
        // As in `keep_only`: with no selected label present the existing array is already
        // the result, so keep sharing it rather than cloning it into a discarded vector.
        if !self
            .tags()
            .iter()
            .any(|tag| labels.contains(&tag.name.as_ref()))
        {
            return;
        }
        let kept: Vec<_> = self
            .tags()
            .iter()
            .filter(|tag| !labels.contains(&tag.name.as_ref()))
            .cloned()
            .collect();
        self.tags = LabelStorage::Owned(kept.into());
    }
}

fn invalid_series<T>(reason: &str) -> Result<T> {
    InvalidSeriesSnafu {
        reason: reason.to_string(),
    }
    .fail()
}
