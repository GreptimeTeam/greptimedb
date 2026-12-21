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

#[cfg(test)]
mod tests;

use arrow::buffer::{Buffer, ScalarBuffer};
use snafu::OptionExt;

use crate::error::{InvalidSeriesSnafu, Result};
use crate::series::samples::{SeriesFields, SeriesSchema};
use crate::series::{SeriesLabels, invalid_series};

/// Identifies one series in a physical metric region.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, serde::Serialize, serde::Deserialize,
)]
pub struct MetricSeriesId {
    /// Logical table ID inside the physical metric region.
    pub table_id: u32,
    /// Time-series ID inside the logical table.
    pub tsid: u64,
}

/// The stable identity of a stored series across regions. Labels are carried separately.
///
/// | Source | Identity | Stream ordering |
/// | --- | --- | --- |
/// | Narthex | Metric | KeyThenTime |
/// | Metric-engine Parquet | PrimaryKey | KeyThenTime |
/// | Ordinary Mito | PrimaryKey | KeyThenTime |
/// | File engine | PrimaryKey | Contiguous |
///
/// All regions and transports must use the same variant for one series. Variants
/// compare unequal even for matching IDs. Narthex assumes TSIDs are unique within a table.
///
/// A hash of an ordinary primary key would lose its ordering. Ordered inputs let
/// repartitioning release a series as soon as all inputs have passed its key.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SeriesIdentity {
    /// Original storage key or file-engine grouping key.
    PrimaryKey(Buffer),
    /// The table and series ID pair uniquely identifies a Narthex series.
    Metric(MetricSeriesId),
}

impl From<Buffer> for SeriesIdentity {
    fn from(value: Buffer) -> Self {
        Self::PrimaryKey(value)
    }
}

impl Ord for SeriesIdentity {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        match (self, other) {
            (Self::Metric(a), Self::Metric(b)) => a.cmp(b),
            (Self::PrimaryKey(a), Self::PrimaryKey(b)) => a.as_slice().cmp(b.as_slice()),
            (Self::Metric(_), _) => std::cmp::Ordering::Greater,
            (_, Self::Metric(_)) => std::cmp::Ordering::Less,
        }
    }
}

impl PartialOrd for SeriesIdentity {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

impl std::hash::Hash for SeriesIdentity {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        match self {
            Self::Metric(id) => id.hash(state),
            Self::PrimaryKey(key) => key.as_slice().hash(state),
        }
    }
}

impl SeriesIdentity {
    /// Returns the encoded key for sources that bind labels through a key decoder.
    pub fn primary_key(&self) -> Option<&Buffer> {
        match self {
            Self::PrimaryKey(key) => Some(key),
            Self::Metric(_) => None,
        }
    }

    /// Identity payload size excluding padding and shared backing storage.
    pub fn logical_byte_size(&self) -> usize {
        match self {
            Self::PrimaryKey(key) => key.len(),
            Self::Metric(_) => size_of::<u32>() + size_of::<u64>(),
        }
    }

    /// Size of the backing allocation pinned by this identity.
    pub fn retained_bytes(&self) -> usize {
        self.primary_key()
            .map_or(0, |key| key.capacity().max(key.len()))
    }
}

/// Strictly increasing source timestamps for a raw series chunk, in the unit of the source's time
/// index.
///
/// Its private buffer ensures timestamps are validated once at construction. Direct
/// construction is intentionally unavailable:
///
/// ```compile_fail
/// use arrow::buffer::ScalarBuffer;
/// use datatypes::series::raw::RawTimestamps;
///
/// let timestamps = RawTimestamps {
///     values: ScalarBuffer::from(vec![1_i64, 2]),
/// };
/// ```
#[derive(Clone, Debug)]
pub struct RawTimestamps {
    values: ScalarBuffer<i64>,
}

impl RawTimestamps {
    /// Validates and wraps strictly increasing timestamps; an empty wrapper is valid.
    pub fn try_new(values: ScalarBuffer<i64>) -> Result<Self> {
        if values.windows(2).any(|pair| pair[0] >= pair[1]) {
            return invalid_series("raw timestamps must be strictly increasing");
        }
        Ok(Self { values })
    }

    /// Returns the underlying timestamp buffer.
    pub fn as_buffer(&self) -> &ScalarBuffer<i64> {
        &self.values
    }

    /// Returns the number of timestamps.
    pub fn len(&self) -> usize {
        self.values.len()
    }

    /// Returns whether there are no timestamps.
    pub fn is_empty(&self) -> bool {
        self.values.is_empty()
    }

    /// Returns the timestamp at `index`, or `None` when out of bounds.
    pub fn timestamp(&self, index: usize) -> Option<i64> {
        self.values.get(index).copied()
    }

    /// Returns a zero-copy slice, reporting overflowing or out-of-range bounds as an error.
    pub fn slice(&self, offset: usize, len: usize) -> Result<Self> {
        let end = offset
            .checked_add(len)
            .with_context(|| InvalidSeriesSnafu {
                reason: "raw timestamps slice bounds overflow".to_string(),
            })?;
        if end > self.len() {
            return invalid_series("raw timestamps slice is out of bounds");
        }
        Ok(Self {
            values: self.values.slice(offset, len),
        })
    }
}

impl AsRef<[i64]> for RawTimestamps {
    fn as_ref(&self) -> &[i64] {
        &self.values
    }
}

/// One raw source batch, with fields aligned to its timestamps.
///
/// `metric: None` means labels have not yet been attached to this chunk. It
/// does not mean the metric name is absent. An explicit `Some(metric)` is always complete.
///
/// Public fields allow direct access and construction, which bypasses the checks in
/// [`RawSeriesChunk::try_new`]; callers crossing a trust boundary must validate input.
#[derive(Clone, Debug)]
pub struct RawSeriesChunk {
    /// Source identity, including the table ID for Narthex. Fragments of one
    /// series read from different regions carry the same identity; only a stream declaring a
    /// label decode specification requires a label-bearing key.
    pub identity: SeriesIdentity,
    /// Key-bound sources defer label decoding. Intermediate Narthex merge chunks
    /// also omit labels until the prepared reader attaches them from discovery.
    pub metric: Option<SeriesLabels>,
    /// Source timestamps aligned with every field.
    pub time: RawTimestamps,
    /// Field values aligned with the source timestamps.
    pub fields: SeriesFields,
    /// Whether this is the final chunk for this series in the input stream exposing it.
    /// Merge code must recompute finalization globally across all relevant inputs before
    /// downstream finalization.
    pub is_last: bool,
}

impl RawSeriesChunk {
    /// Creates a nonempty chunk after checking its time axis and schema alignment.
    ///
    /// Validation is local to this chunk and does not verify ordering between chunks.
    pub fn try_new(
        schema: &SeriesSchema,
        identity: impl Into<SeriesIdentity>,
        metric: Option<SeriesLabels>,
        time: RawTimestamps,
        fields: SeriesFields,
        is_last: bool,
    ) -> Result<Self> {
        if schema.eval_grid.is_some() {
            return invalid_series("raw series schema cannot have an evaluation grid");
        }
        if fields.len() != schema.fields.len() {
            return invalid_series("raw series field count does not match schema");
        }
        if fields.iter().any(|field| field.len() != time.len()) {
            return invalid_series("raw series field length does not match time axis");
        }
        if time.is_empty() {
            return invalid_series("raw series chunks must not be empty");
        }
        Ok(Self {
            identity: identity.into(),
            metric,
            time,
            fields,
            is_last,
        })
    }
}
