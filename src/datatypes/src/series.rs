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

use arrow::array::{Array, StringArray};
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

/// The wire label carrying a series' hidden storage identity through evaluated frames.
///
/// It is not a PromQL label: [`SeriesLabels::tags`], [`SeriesLabels::get`] and every label
/// operation treat it as absent. It stays with the series only so internal routing and merging can
/// keep stored series whose visible labels are equal apart.
pub const HIDDEN_SERIES_IDENTITY_LABEL: &str = "__greptime_hidden_series_identity";

/// The PromQL-visible labels of one series: an optional metric name (`__name__`)
/// plus its name-sorted ordinary labels.
///
/// The metric name is only the `__name__` value (see [`Self::name`]); this type is
/// the whole label set a PromQL series shows. It is neither a canonical
/// matching/grouping identity nor a storage identity (read key / primary key).
/// [`Self::hidden_identity`] carries the storage identity internally without
/// entering the visible labels.
#[derive(Clone, Debug)]
pub struct SeriesLabels {
    name: Option<Arc<str>>,
    tags: LabelStorage,
    hidden_identity: Option<Arc<str>>,
}

impl serde::Serialize for SeriesLabels {
    fn serialize<S: serde::Serializer>(
        &self,
        serializer: S,
    ) -> std::result::Result<S::Ok, S::Error> {
        match &self.hidden_identity {
            None => (&self.name, self.tags()).serialize(serializer),
            Some(hidden) => {
                let mut tags = self.tags().to_vec();
                tags.push(Label {
                    name: Arc::from(HIDDEN_SERIES_IDENTITY_LABEL),
                    value: Arc::clone(hidden),
                });
                (&self.name, tags).serialize(serializer)
            }
        }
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
/// Columns map logical label names to UTF-8 arrays; null labels are absent.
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
                || batch
                    .columns()
                    .get(*index)
                    .is_none_or(|a| !a.as_any().is::<StringArray>())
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

    /// Estimates retained buffers and one row view per batch row, including lazy
    /// owned-label materialization. Shared buffers are conservatively counted per
    /// array. Additional independent views of a row need their own reservation.
    /// This is a reservation estimate, not an allocator-exact accounting contract.
    pub fn estimated_size(&self) -> usize {
        let arc_header = 2 * std::mem::size_of::<usize>();
        let row_views = self
            .batch
            .num_rows()
            .saturating_mul(std::mem::size_of::<BatchLabels>() + arc_header);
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
        let strings = self
            .batch
            .column(column)
            .as_any()
            .downcast_ref::<StringArray>()?;
        (!strings.is_null(row)).then(|| strings.value(row))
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
        if self.name != other.name || self.hidden_identity != other.hidden_identity {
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
        std::hash::Hash::hash(&self.hidden_identity, state);
        std::hash::Hash::hash(self.tags(), state);
    }
}

impl SeriesLabels {
    /// Creates a metric name, sorting labels and rejecting duplicates or `__name__` tags.
    ///
    /// A reserved [`HIDDEN_SERIES_IDENTITY_LABEL`] tag is lifted into the hidden identity and
    /// never becomes a visible label.
    pub fn try_new(name: Option<Arc<str>>, mut tags: Vec<Label>) -> Result<Self> {
        tags.sort_unstable_by(|a, b| a.name.cmp(&b.name));
        if tags.iter().any(|tag| tag.name.as_ref() == "__name__") {
            return invalid_series("__name__ must be stored as the metric name");
        }
        if tags.windows(2).any(|pair| pair[0].name == pair[1].name) {
            return invalid_series("duplicate label name");
        }
        let hidden_identity = tags
            .iter()
            .find(|tag| tag.name.as_ref() == HIDDEN_SERIES_IDENTITY_LABEL)
            .map(|tag| Arc::clone(&tag.value));
        if hidden_identity.is_some() {
            tags.retain(|tag| tag.name.as_ref() != HIDDEN_SERIES_IDENTITY_LABEL);
        }
        Ok(Self {
            name,
            tags: LabelStorage::Owned(tags.into()),
            hidden_identity,
        })
    }

    /// Returns the metric name, if present.
    pub fn name(&self) -> Option<&str> {
        self.name.as_deref()
    }

    /// Returns the hidden storage identity carried for internal routing, never a PromQL label.
    pub fn hidden_identity(&self) -> Option<&str> {
        self.hidden_identity.as_deref()
    }

    /// Sets or clears the hidden storage identity.
    pub fn set_hidden_identity(&mut self, value: Option<Arc<str>>) {
        self.hidden_identity = value;
    }

    /// Returns whether any labels or the hidden identity are present.
    pub(crate) fn stored_tag_count(&self) -> usize {
        self.tags().len() + usize::from(self.hidden_identity.is_some())
    }

    /// Iterates the visible tags followed by the hidden identity tag, as stored on the wire.
    pub(crate) fn stored_tags(&self) -> impl Iterator<Item = (&str, &str)> {
        self.tags()
            .iter()
            .map(|tag| (tag.name.as_ref(), tag.value.as_ref()))
            .chain(
                self.hidden_identity
                    .as_deref()
                    .map(|hidden| (HIDDEN_SERIES_IDENTITY_LABEL, hidden)),
            )
    }

    /// Returns the bytes of the metric name, ordinary label strings and the hidden identity.
    pub fn logical_byte_size(&self) -> usize {
        let hidden_bytes = self.hidden_identity.as_deref().map_or(0, |hidden| {
            HIDDEN_SERIES_IDENTITY_LABEL
                .len()
                .saturating_add(hidden.len())
        });
        let base = self.name().map_or(0, str::len).saturating_add(hidden_bytes);
        match &self.tags {
            LabelStorage::Owned(tags) => tags.iter().fold(base, |bytes, tag| {
                bytes
                    .saturating_add(tag.name.len())
                    .saturating_add(tag.value.len())
            }),
            LabelStorage::Batch(labels) => {
                labels
                    .batch
                    .columns
                    .iter()
                    .fold(base, |bytes, (name, column)| {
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
            hidden_identity: self.hidden_identity.clone(),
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
            hidden_identity: None,
        })
    }

    /// Returns a label value, distinguishing absence from an empty value.
    pub fn get(&self, label: &str) -> Option<&str> {
        if label == HIDDEN_SERIES_IDENTITY_LABEL {
            return None;
        }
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
        if label == HIDDEN_SERIES_IDENTITY_LABEL {
            return Ok(());
        }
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
        if label == HIDDEN_SERIES_IDENTITY_LABEL {
            return;
        }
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
