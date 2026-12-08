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

//! Reader and writer interfaces for native series and samples files.

use std::collections::{BTreeSet, HashSet};
use std::ops::Range;
use std::sync::{Arc, OnceLock};

use api::v1::SemanticType;
use async_trait::async_trait;
use common_recordbatch::filter::SimpleFilterEvaluator;
use datatypes::arrow::buffer::ScalarBuffer;
use datatypes::arrow::datatypes::{Field, SchemaRef};
use datatypes::arrow::record_batch::RecordBatch;
use futures::{TryStreamExt, stream::BoxStream};
use store_api::metadata::RegionMetadata;
use store_api::storage::consts::ReservedColumnId;

use crate::error::{InvalidRecordBatchSnafu, Result};
use crate::series_index::MetricSeriesId;
use crate::series_index::artifact::ArtifactMetadata;
use crate::series_index::identity::ExactSeriesKey;
use crate::sst::PARQUET_FIELD_ID_KEY;

/// Writers own partial outputs until finish succeeds; abort removes every partial object.
/// A failed finish must clean up its output before returning; implementations also own
/// cleanup on cancellation while a writer is live.
#[async_trait]
pub(crate) trait FormatWriter: Send {
    async fn write(&mut self, batch: &RecordBatch) -> Result<()>;
    async fn finish(self: Box<Self>) -> Result<ArtifactMetadata>;
    async fn abort(self: Box<Self>) -> Result<()>;
}

/// A read has independent traversal state and pins its immutable artifact.
#[derive(Debug, Clone, Default)]
pub(crate) struct SeriesReadRequest {
    pub(crate) projection: Vec<String>,
    pub(crate) table_id: Option<u32>,
    pub(crate) ids: Option<BTreeSet<MetricSeriesId>>,
    /// Already selected keys in exact key order. Sample fallback can skip their label decoding.
    pub(crate) discovered_keys: Option<Arc<[ExactSeriesKey]>>,
    /// Predicates the reader applies to select rows, including when mask caching is disabled.
    pub(crate) filters: Vec<SimpleFilterEvaluator>,
    /// Original expressions in filter order, used for structural mask-cache identity.
    pub(crate) filter_exprs: std::sync::Arc<[datafusion::logical_expr::Expr]>,
}

pub(crate) trait FormatReader: Send + Sync {
    fn schema(&self) -> SchemaRef;
    fn read(&self, request: SeriesReadRequest) -> Result<BoxStream<'static, Result<RecordBatch>>>;
}

/// Selection in the stored timestamp unit. No visibility filtering is implicit.
#[derive(Debug, Clone, Default)]
pub(crate) struct SamplesReadRequest {
    /// Native scans account transient read buffers against their query pool.
    pub(crate) memory_pool: Option<Arc<dyn datafusion::execution::memory_pool::MemoryPool>>,
    pub(crate) projection: Vec<String>,
    pub(crate) table_id: Option<u32>,
    /// Allow the reader to return multiple series with an Arrow key dictionary.
    pub(crate) page_batches: bool,
    /// Exact selection. A block whose key is absent here is never read, even when its
    /// coarse `(table_id, tsid)` is present.
    pub(crate) keys: Option<Arc<SampleKeySelection>>,
    /// Inclusive timestamp spans where multiple inputs may contain versions of one sample.
    /// Absent when the complete set of inputs or their timestamp bounds is unknown.
    pub(crate) sequence_ties: Option<Arc<SequenceTieRanges>>,
    /// The raw merge resolves compressed sequences when live inputs can tie.
    pub(crate) defer_sequences: bool,
    pub(crate) start: Option<i64>,
    pub(crate) end: Option<i64>,
}

/// Non-overlapping, ordered spans where at least two input ranges overlap, in the
/// stored timestamp unit. The raw LastRow merge compares sequences only on timestamp ties.
#[derive(Debug)]
pub(crate) struct SequenceTieRanges {
    overlaps: Vec<(i64, i64)>,
}

impl SequenceTieRanges {
    pub(crate) fn allocation_bytes(sources: usize) -> Option<usize> {
        let events = sources
            .checked_mul(2)?
            .checked_mul(std::mem::size_of::<(i64, bool)>())?;
        let overlaps = sources.checked_mul(std::mem::size_of::<(i64, i64)>())?;
        events
            .checked_add(overlaps)?
            .checked_add(std::mem::size_of::<Self>())
    }

    pub(crate) fn try_from_sources(
        ranges: impl IntoIterator<Item = Option<(i64, i64)>, IntoIter: ExactSizeIterator>,
    ) -> Option<Self> {
        let ranges = ranges.into_iter();
        let sources = ranges.len();
        let mut events = Vec::with_capacity(sources.checked_mul(2)?);
        for range in ranges {
            let (start, end) = range?;
            if start > end {
                return None;
            }
            // Starts sort ahead of ends at the same timestamp: both bounds are inclusive.
            events.push((start, false));
            events.push((end, true));
        }
        events.sort_unstable();
        let mut overlaps = Vec::with_capacity(sources);
        let mut active = 0usize;
        let mut overlap_start = 0;
        for (timestamp, closes) in events {
            if closes {
                if active == 2 {
                    overlaps.push((overlap_start, timestamp));
                }
                active -= 1;
            } else {
                active += 1;
                if active == 2 {
                    overlap_start = timestamp;
                }
            }
        }
        overlaps.shrink_to_fit();
        Some(Self { overlaps })
    }

    pub(crate) fn try_from_file_ranges(
        ranges: impl IntoIterator<
            Item = Option<(common_time::Timestamp, common_time::Timestamp)>,
            IntoIter: ExactSizeIterator,
        >,
        unit: common_time::timestamp::TimeUnit,
        reservation: &datafusion::execution::memory_pool::MemoryReservation,
    ) -> Option<Self> {
        let ranges = ranges.into_iter();
        let bytes = Self::allocation_bytes(ranges.len())?;
        reservation.try_grow(bytes).ok()?;
        let ties = Self::try_from_sources(ranges.map(|range| {
            let (first, last) = range?;
            (first.unit() == unit && last.unit() == unit).then_some((first.value(), last.value()))
        }));
        reservation.shrink(bytes - ties.as_ref().map_or(0, Self::retained_bytes));
        ties
    }

    pub(crate) fn retained_bytes(&self) -> usize {
        std::mem::size_of::<Self>() + self.overlaps.capacity() * std::mem::size_of::<(i64, i64)>()
    }

    pub(crate) fn may_tie(&self, start: i64, end: i64) -> bool {
        let index = self.overlaps.partition_point(|range| range.1 < start);
        self.overlaps.get(index).is_some_and(|range| range.0 <= end)
    }
}

/// The exact and coarse keys a query shares among its sample readers.
#[derive(Debug)]
pub(crate) struct SampleKeySelection {
    keys: BTreeSet<ExactSeriesKey>,
    /// Sorted, distinct series IDs for probing the bounds of sample files and pages.
    ids: Box<[MetricSeriesId]>,
}

impl FromIterator<ExactSeriesKey> for SampleKeySelection {
    fn from_iter<T: IntoIterator<Item = ExactSeriesKey>>(keys: T) -> Self {
        let keys: BTreeSet<_> = keys.into_iter().collect();
        let mut ids: Vec<_> = keys.iter().map(ExactSeriesKey::id).collect();
        ids.sort_unstable();
        ids.dedup();
        Self {
            keys,
            ids: ids.into_boxed_slice(),
        }
    }
}

impl SampleKeySelection {
    pub(crate) fn keys(&self) -> &BTreeSet<ExactSeriesKey> {
        &self.keys
    }

    pub(crate) fn ids(&self) -> &[MetricSeriesId] {
        &self.ids
    }
}

/// Series blocks carry a key once. Page batches carry keys in the Arrow dictionary.
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum SamplesBatch {
    Series {
        batch: RecordBatch,
        key: ExactSeriesKey,
    },
    Page(RecordBatch),
}

impl SamplesBatch {
    pub(crate) fn batch_mut(&mut self) -> &mut RecordBatch {
        match self {
            Self::Series { batch, .. } | Self::Page(batch) => batch,
        }
    }

    pub(crate) fn into_key(self) -> Option<ExactSeriesKey> {
        match self {
            Self::Series { key, .. } => Some(key),
            Self::Page(_) => None,
        }
    }

    #[cfg(test)]
    pub(crate) fn key(&self) -> &ExactSeriesKey {
        match self {
            Self::Series { key, .. } => key,
            Self::Page(_) => panic!("expected a series sample batch"),
        }
    }
}

impl std::ops::Deref for SamplesBatch {
    type Target = RecordBatch;

    fn deref(&self) -> &RecordBatch {
        match self {
            Self::Series { batch, .. } | Self::Page(batch) => batch,
        }
    }
}

/// Sequences needed to order Put rows that overlap another input.
pub(crate) enum PutSequence {
    Constant(u64),
    PerRow(ScalarBuffer<u64>),
    Deferred(Arc<DeferredPutSequence>),
}

/// Compressed sequence data owned by one live merge input. Reserve the encoded
/// data and decoded workspace before handing the block to the raw merge.
pub(crate) struct DeferredPutSequence {
    decode: Box<dyn Fn() -> Result<ScalarBuffer<u64>> + Send + Sync>,
    values: OnceLock<ScalarBuffer<u64>>,
    pub(crate) reserved_bytes: usize,
}

impl DeferredPutSequence {
    pub(crate) fn new(
        reserved_bytes: usize,
        decode: impl Fn() -> Result<ScalarBuffer<u64>> + Send + Sync + 'static,
    ) -> Self {
        Self {
            decode: Box::new(decode),
            values: OnceLock::new(),
            reserved_bytes,
        }
    }

    /// Called by the merge stream when a second cursor might tie with this one.
    pub(crate) fn resolve(&self) -> Result<bool> {
        if self.values.get().is_none() {
            return Ok(self.values.set((self.decode)()?).is_ok());
        }
        Ok(false)
    }

    pub(crate) fn values(&self) -> Option<&ScalarBuffer<u64>> {
        self.values.get()
    }
}

/// One ordered range of timestamps decoded from a regular sample block.
#[derive(Clone, Copy)]
pub(crate) struct RegularTimestamps {
    first: i64,
    step: u64,
    rows: usize,
}

impl RegularTimestamps {
    pub(crate) fn new(first: i64, step: u64, rows: usize) -> Option<Self> {
        let offset = i128::from(step).checked_mul(rows.checked_sub(1)? as i128)?;
        let last = i128::from(first).checked_add(offset)?;
        i64::try_from(last).ok()?;
        Some(Self { first, step, rows })
    }

    pub(crate) fn timestamp(self, index: usize) -> i64 {
        debug_assert!(index < self.rows);
        self.first
            .wrapping_add(self.step.wrapping_mul(index as u64) as i64)
    }

    fn below(self, bound: i64) -> usize {
        if bound <= self.first {
            0
        } else if bound > self.timestamp(self.rows - 1) {
            self.rows
        } else {
            // The first/last checks establish a positive step and an unsigned distance.
            (bound.wrapping_sub(self.first) as u64).div_ceil(self.step) as usize
        }
    }

    pub(crate) fn strictly_increasing(self) -> bool {
        self.rows <= 1 || self.step != 0
    }

    pub(crate) fn iter(self, range: Range<usize>) -> impl ExactSizeIterator<Item = i64> {
        debug_assert!(range.end <= self.rows && range.start <= range.end);
        let step = self.step as i64;
        let mut previous = self
            .first
            .wrapping_add(step.wrapping_mul(range.start as i64))
            .wrapping_sub(step);
        range.map(move |_| {
            previous = previous.wrapping_add(step);
            previous
        })
    }
}

#[derive(Clone)]
pub(crate) enum SampleTimestamps {
    Explicit(ScalarBuffer<i64>),
    Regular(RegularTimestamps),
}

impl SampleTimestamps {
    pub(crate) fn view(&self) -> SampleTimeView<'_> {
        match self {
            Self::Explicit(time) => SampleTimeView::Explicit(time),
            Self::Regular(time) => SampleTimeView::Regular(*time),
        }
    }

    pub(crate) fn len(&self) -> usize {
        self.view().len()
    }

    pub(crate) fn buffer_capacity(&self) -> usize {
        match self {
            Self::Explicit(time) => time.inner().capacity(),
            Self::Regular(_) => 0,
        }
    }

    /// The raw reader clips out empty blocks before it slices a timestamp run.
    pub(crate) fn slice(self, selected: Range<usize>) -> Self {
        debug_assert!(!selected.is_empty());
        match self {
            Self::Explicit(time) => Self::Explicit(time.slice(selected.start, selected.len())),
            Self::Regular(time) => Self::Regular(RegularTimestamps {
                first: time.timestamp(selected.start),
                step: time.step,
                rows: selected.len(),
            }),
        }
    }
}

#[derive(Clone, Copy)]
pub(crate) enum SampleTimeView<'a> {
    Explicit(&'a [i64]),
    Regular(RegularTimestamps),
}

impl SampleTimeView<'_> {
    pub(crate) fn len(self) -> usize {
        match self {
            Self::Explicit(time) => time.len(),
            Self::Regular(time) => time.rows,
        }
    }

    pub(crate) fn timestamp(self, index: usize) -> i64 {
        match self {
            Self::Explicit(time) => time[index],
            Self::Regular(time) => time.timestamp(index),
        }
    }

    pub(crate) fn below(self, bound: i64) -> usize {
        match self {
            Self::Explicit(time) => time.partition_point(|&timestamp| timestamp < bound),
            Self::Regular(time) => time.below(bound),
        }
    }

    pub(crate) fn strictly_increasing(self, range: Range<usize>) -> bool {
        match self {
            Self::Explicit(time) => time[range].windows(2).all(|pair| pair[0] < pair[1]),
            Self::Regular(time) => range.len() <= 1 || time.strictly_increasing(),
        }
    }

    pub(crate) fn append(self, range: Range<usize>, output: &mut Vec<i64>) {
        match self {
            Self::Explicit(time) => output.extend_from_slice(&time[range]),
            Self::Regular(time) => output.extend(time.iter(range)),
        }
    }
}

/// Strictly increasing millisecond timestamps and non-null Float64 Put values.
pub(crate) struct FloatPutBlock {
    pub(crate) time: SampleTimestamps,
    pub(crate) values: ScalarBuffer<f64>,
    pub(crate) sequence: PutSequence,
}

/// Sample batches, typed Put blocks, or keys from a discovery scan.
pub(crate) enum MergeSamples {
    Key(ExactSeriesKey),
    Batch(SamplesBatch),
    FloatPut {
        key: ExactSeriesKey,
        block: FloatPutBlock,
    },
}

pub(crate) trait SamplesFormatReader: Send + Sync {
    fn supports_page_batches(&self) -> bool {
        false
    }

    fn schema(&self) -> SchemaRef;
    fn read(&self, request: SamplesReadRequest)
    -> Result<BoxStream<'static, Result<SamplesBatch>>>;

    /// Reads candidate series keys without applying sample row visibility.
    fn read_series_keys(
        &self,
        table_id: Option<u32>,
        memory_pool: Option<Arc<dyn datafusion::execution::memory_pool::MemoryPool>>,
    ) -> Result<BoxStream<'static, Result<ExactSeriesKey>>> {
        let stream = self.read(SamplesReadRequest {
            table_id,
            memory_pool,
            ..Default::default()
        })?;
        Ok(Box::pin(stream.and_then(|batch| async move {
            batch
                .into_key()
                .ok_or_else(|| invalid("expected a series discovery key"))
        })))
    }

    /// Allows typed Put output when `allow_float_put` is set. By default, wraps `read()` as `Batch`.
    fn read_for_merge(
        &self,
        request: SamplesReadRequest,
        _allow_float_put: bool,
    ) -> Result<BoxStream<'static, Result<MergeSamples>>> {
        Ok(Box::pin(self.read(request)?.map_ok(MergeSamples::Batch)))
    }
}

/// Reads a column ID from an artifact schema field.
pub(crate) fn field_id(field: &Field) -> Result<u32> {
    field
        .metadata()
        .get(PARQUET_FIELD_ID_KEY)
        .and_then(|id| id.parse().ok())
        .ok_or_else(|| invalid(format!("missing column ID for {}", field.name())))
}

/// Checks whether a series index contains exactly the current non-reserved tags.
pub(crate) fn validate_series_schema(schema: &SchemaRef, metadata: &RegionMetadata) -> Result<()> {
    let mut ids = HashSet::new();
    for field in schema.fields().iter().skip(3) {
        let id = field_id(field)?;
        let column = metadata
            .column_by_id(id)
            .ok_or_else(|| invalid("series tag absent from scan schema"))?;
        if column.semantic_type != SemanticType::Tag || column.column_schema.name != *field.name() {
            return Err(invalid("series tag schema changed; rebuild series indexes"));
        }
        ids.insert(id);
    }
    if metadata
        .primary_key_columns()
        .any(|c| !ReservedColumnId::is_reserved(c.column_id) && !ids.contains(&c.column_id))
    {
        return Err(invalid(
            "series index is missing scan tags; rebuild series indexes",
        ));
    }
    Ok(())
}

fn invalid(reason: impl Into<String>) -> crate::error::Error {
    InvalidRecordBatchSnafu {
        reason: reason.into(),
    }
    .build()
}

#[cfg(test)]
mod tests {

    #[test]
    fn sequence_tie_ranges_keep_closed_bounds_and_require_known_sources() {
        let ties = super::SequenceTieRanges::try_from_sources([
            Some((i64::MIN, -2)),
            Some((-5, 8)),
            Some((-2, -2)),
            Some((9, 10)),
            Some((11, i64::MAX)),
            Some((i64::MAX, i64::MAX)),
        ])
        .unwrap();
        assert!(ties.may_tie(-10, -5));
        assert!(ties.may_tie(-2, -2));
        assert!(ties.may_tie(i64::MAX, i64::MAX));
        assert!(!ties.may_tie(i64::MIN, -6));
        assert!(!ties.may_tie(-1, i64::MAX - 1));
        assert!(super::SequenceTieRanges::try_from_sources([Some((0, 1)), None]).is_none());
        assert!(super::SequenceTieRanges::try_from_sources([Some((2, 1))]).is_none());
    }
    use datatypes::arrow::datatypes::{DataType, Schema};
    use datatypes::prelude::DataType as _;
    use store_api::codec::PrimaryKeyEncoding;

    use super::*;
    use crate::test_util::sst_util::sst_region_metadata_with_encoding;

    #[test]
    fn series_schema_requires_current_tags() {
        let metadata = sst_region_metadata_with_encoding(PrimaryKeyEncoding::Sparse);
        let mut fields = vec![
            Field::new("__table_id", DataType::UInt32, false),
            Field::new("__tsid", DataType::UInt64, false),
            Field::new("__row_count", DataType::UInt64, false),
        ];
        fields.extend(
            metadata
                .column_metadatas
                .iter()
                .filter(|c| {
                    c.semantic_type == SemanticType::Tag
                        && !ReservedColumnId::is_reserved(c.column_id)
                })
                .map(|c| {
                    crate::sst::with_field_id(
                        Field::new(
                            &c.column_schema.name,
                            c.column_schema.data_type.as_arrow_type(),
                            true,
                        ),
                        c.column_id,
                    )
                }),
        );
        let validate =
            |fields: Vec<Field>| validate_series_schema(&Arc::new(Schema::new(fields)), &metadata);
        validate(fields.clone()).unwrap();
        let index = 3;
        let mut missing = fields.clone();
        missing.remove(index);
        assert!(validate(missing).is_err());
        let mut renamed = fields.clone();
        renamed[index] = renamed[index].clone().with_name("renamed");
        assert!(validate(renamed).is_err());
        let mut replaced = fields.clone();
        replaced[index] = crate::sst::with_field_id(replaced[index].clone(), 100);
        assert!(validate(replaced).is_err());
        let mut reordered = fields.clone();
        reordered[index..].reverse();
        validate(reordered).unwrap();
    }
    #[test]
    fn sequence_elision_requires_matching_units_and_a_scan_reservation() {
        use std::sync::Arc;

        use common_time::Timestamp;
        use common_time::timestamp::TimeUnit;
        use datafusion::execution::memory_pool::{GreedyMemoryPool, MemoryConsumer, MemoryPool};

        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(1024));
        let reservation = MemoryConsumer::new("ties").register(&pool);
        let millis = Some((Timestamp::new_millisecond(1), Timestamp::new_millisecond(2)));
        let micros = Some((
            Timestamp::new_microsecond(1500),
            Timestamp::new_microsecond(2500),
        ));
        assert!(
            super::SequenceTieRanges::try_from_file_ranges(
                [millis, micros],
                TimeUnit::Millisecond,
                &reservation
            )
            .is_none()
        );
        assert_eq!(reservation.size(), 0);
        let small_pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(1));
        let small = MemoryConsumer::new("ties").register(&small_pool);
        assert!(
            super::SequenceTieRanges::try_from_file_ranges(
                [millis, millis],
                TimeUnit::Millisecond,
                &small
            )
            .is_none()
        );
        assert_eq!(small.size(), 0);
        let ties = super::SequenceTieRanges::try_from_file_ranges(
            [millis, millis],
            TimeUnit::Millisecond,
            &reservation,
        )
        .unwrap();
        assert!(ties.may_tie(1, 1));
        assert_eq!(reservation.size(), ties.retained_bytes());
    }
}
