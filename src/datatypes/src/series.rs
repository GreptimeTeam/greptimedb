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
/// Columns map logical label names to UTF-8 arrays; null labels are absent.
pub struct SeriesLabelBatch {
    columns: Vec<(Arc<str>, StringArray)>,
    rows: usize,
    row_sizes: Box<[LabelRowSize]>,
    estimated_size: usize,
    _owner: Arc<dyn Any + Send + Sync>,
}

#[derive(Clone, Copy, Default)]
struct LabelRowSize {
    text: usize,
    tags: usize,
}

impl std::fmt::Debug for SeriesLabelBatch {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SeriesLabelBatch")
            .field("rows", &self.rows)
            .field("labels", &self.columns.len())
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
        if columns.iter().any(|(name, _)| name.as_ref() == "__name__")
            || columns.windows(2).any(|p| p[0].0 == p[1].0)
        {
            return invalid_series("invalid batch label mapping");
        }

        let mut labels = Vec::with_capacity(columns.len());
        let rows = batch.num_rows();
        let mut row_sizes = if columns.is_empty() {
            Box::default()
        } else {
            vec![LabelRowSize::default(); rows].into_boxed_slice()
        };
        let arc_header = 2 * std::mem::size_of::<usize>();
        let mut estimated_size = (std::mem::size_of::<Self>() + arc_header)
            .saturating_add(
                labels
                    .capacity()
                    .saturating_mul(std::mem::size_of::<(Arc<str>, StringArray)>()),
            )
            .saturating_add(std::mem::size_of_val(row_sizes.as_ref()))
            .saturating_add(
                row_sizes
                    .len()
                    .saturating_mul(std::mem::size_of::<BatchLabels>() + 2 * arc_header),
            );
        for (name, index) in columns {
            let Some(strings) = batch
                .columns()
                .get(index)
                .and_then(|column| column.as_any().downcast_ref::<StringArray>())
            else {
                return invalid_series("invalid batch label mapping");
            };
            estimated_size = estimated_size
                .saturating_add(strings.get_buffer_memory_size())
                .saturating_add(name.len() + arc_header);
            for (size, value) in row_sizes.iter_mut().zip(strings) {
                if let Some(value) = value {
                    size.text = size
                        .text
                        .saturating_add(name.len())
                        .saturating_add(value.len());
                    size.tags += 1;
                    // Vec-to-Arc conversion may temporarily retain both label arrays.
                    estimated_size = estimated_size
                        .saturating_add(2 * std::mem::size_of::<Label>())
                        .saturating_add(value.len())
                        .saturating_add(arc_header + std::mem::align_of::<usize>());
                }
            }
            labels.push((name, strings.clone()));
        }
        Ok(Self {
            columns: labels,
            rows,
            row_sizes,
            estimated_size,
            _owner: owner,
        })
    }

    /// Estimates retained buffers and one row view per batch row, including lazy
    /// owned-label materialization. Shared buffers are conservatively counted per
    /// array. Additional independent views of a row need their own reservation.
    /// This is a reservation estimate, not an allocator-exact accounting contract.
    pub fn estimated_size(&self) -> usize {
        self.estimated_size
    }
}

fn batch_label_value(strings: &StringArray, row: usize) -> Option<&str> {
    (!strings.is_null(row)).then(|| strings.value(row))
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
    fn select_tags(&self, keep: impl Fn(&str, &str) -> bool) -> Vec<Label> {
        self.batch
            .columns
            .iter()
            .filter_map(|(name, column)| {
                let value = batch_label_value(column, self.row)?;
                keep(name, value).then(|| Label {
                    name: name.clone(),
                    value: Arc::from(value),
                })
            })
            .collect()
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
                name_bytes.saturating_add(labels.batch.row_sizes[labels.row].text)
            }
        }
    }

    /// Counts ordinary labels without materializing a batch-backed row.
    pub fn tag_count(&self) -> usize {
        match &self.tags {
            LabelStorage::Owned(tags) => tags.len(),
            LabelStorage::Batch(labels) => labels.batch.row_sizes[labels.row].tags,
        }
    }

    /// Estimates the strings and tag entries retained by an owned label set.
    pub fn logical_owned_bytes(&self) -> usize {
        self.logical_byte_size().saturating_add(
            self.tag_count()
                .saturating_mul(std::mem::size_of::<Label>()),
        )
    }

    /// Returns ordinary labels sorted by name.
    pub fn tags(&self) -> &[Label] {
        match &self.tags {
            LabelStorage::Owned(tags) => tags,
            LabelStorage::Batch(labels) => labels
                .materialized
                .get_or_init(|| labels.select_tags(|_, _| true).into()),
        }
    }

    /// Clones only matching ordinary labels, without materializing the rest of a batch row.
    pub fn select_tags(&self, keep: impl Fn(&str, &str) -> bool) -> Vec<Label> {
        let tags = match &self.tags {
            LabelStorage::Owned(tags) => tags,
            LabelStorage::Batch(labels) => match labels.materialized.get() {
                Some(tags) => tags,
                None => return labels.select_tags(keep),
            },
        };
        tags.iter()
            .filter(|tag| keep(&tag.name, &tag.value))
            .cloned()
            .collect()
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
        if batch.columns.is_empty() {
            return Self::try_new(name, Vec::new());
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
            batch_label_value(&labels.batch.columns[i].1, labels.row)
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
        let kept: Vec<_> = self
            .tags()
            .iter()
            .filter(|tag| labels.contains(&tag.name.as_ref()))
            .cloned()
            .collect();
        if kept.len() != self.tags().len() {
            self.tags = LabelStorage::Owned(kept.into());
        }
    }

    /// Removes the selected labels and metric name.
    pub fn remove_all(&mut self, labels: &[&str]) {
        if labels.contains(&"__name__") {
            self.name = None;
        }
        let kept: Vec<_> = self
            .tags()
            .iter()
            .filter(|tag| !labels.contains(&tag.name.as_ref()))
            .cloned()
            .collect();
        if kept.len() != self.tags().len() {
            self.tags = LabelStorage::Owned(kept.into());
        }
    }
}

fn invalid_series<T>(reason: &str) -> Result<T> {
    InvalidSeriesSnafu {
        reason: reason.to_string(),
    }
    .fail()
}
