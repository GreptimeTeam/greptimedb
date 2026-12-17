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

use std::collections::{BTreeSet, HashMap, HashSet};
use std::ops::Range;
use std::sync::Arc;

use api::v1::SemanticType;
use async_trait::async_trait;
use common_recordbatch::filter::SimpleFilterEvaluator;
use datatypes::arrow::buffer::ScalarBuffer;
use datatypes::arrow::datatypes::{Field, Schema, SchemaRef};
use datatypes::arrow::record_batch::RecordBatch;
use futures::{TryStreamExt, stream::BoxStream};
use store_api::metadata::RegionMetadata;
use store_api::storage::consts::ReservedColumnId;

use crate::error::{InvalidRecordBatchSnafu, Result};
use crate::series_index::MetricSeriesId;
use crate::series_index::identity::ExactSeriesKey;
use crate::sst::PARQUET_FIELD_ID_KEY;

/// Writers own partial outputs until finish succeeds; abort removes every partial object.
/// A failed finish must clean up its output before returning; implementations also own
/// cleanup on cancellation while a writer is live.
#[async_trait]
pub(crate) trait FormatWriter: Send {
    type Output;

    async fn write(&mut self, batch: &RecordBatch) -> Result<()>;
    async fn finish(self: Box<Self>) -> Result<Self::Output>;
    async fn abort(self: Box<Self>) -> Result<()>;
}

/// Exact table IDs admitted by a `__table_id` restriction (`=`, positive `IN`, or an
/// equality disjunction).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) enum TableIdSelection {
    #[default]
    Unrestricted,
    /// Admits no table ID.
    Empty,
    /// A single admitted table ID.
    Singleton(u32),
    /// Sorted, distinct IDs; at least two.
    Multiple(Box<[u32]>),
}

impl TableIdSelection {
    pub(crate) fn only(ids: impl IntoIterator<Item = u32>) -> Self {
        let mut ids: Vec<_> = ids.into_iter().collect();
        ids.sort_unstable();
        ids.dedup();
        match ids.len() {
            0 => Self::Empty,
            1 => Self::Singleton(ids[0]),
            _ => Self::Multiple(ids.into_boxed_slice()),
        }
    }

    pub(crate) fn singleton(table_id: u32) -> Self {
        Self::Singleton(table_id)
    }

    pub(crate) fn is_unrestricted(&self) -> bool {
        matches!(self, Self::Unrestricted)
    }

    pub(crate) fn as_singleton(&self) -> Option<u32> {
        match self {
            Self::Singleton(table_id) => Some(*table_id),
            _ => None,
        }
    }

    pub(crate) fn contains(&self, table_id: u32) -> bool {
        match self {
            Self::Unrestricted => true,
            Self::Empty => false,
            Self::Singleton(id) => *id == table_id,
            Self::Multiple(ids) => ids.binary_search(&table_id).is_ok(),
        }
    }

    /// Whether the inclusive table-ID span covers at least one admitted ID.
    pub(crate) fn intersects(&self, first: u32, last: u32) -> bool {
        if first > last {
            return false;
        }
        match self {
            Self::Unrestricted => true,
            Self::Empty => false,
            Self::Singleton(id) => first <= *id && *id <= last,
            Self::Multiple(ids) => {
                let index = ids.partition_point(|&id| id < first);
                ids.get(index).is_some_and(|&id| id <= last)
            }
        }
    }
}

/// A read has independent traversal state and pins its immutable artifact.
#[derive(Debug, Clone, Default)]
pub(crate) struct SeriesReadRequest {
    pub(crate) projection: Vec<String>,
    pub(crate) table_ids: TableIdSelection,
    pub(crate) ids: Option<BTreeSet<MetricSeriesId>>,
    /// Already selected keys in exact key order. Sample fallback can skip their label decoding.
    pub(crate) discovered_keys: Option<Arc<[ExactSeriesKey]>>,
    /// Predicates the reader applies to select rows, including when mask caching is disabled.
    pub(crate) filters: Vec<SimpleFilterEvaluator>,
    /// Original expressions in filter order, used for structural mask-cache identity.
    pub(crate) filter_exprs: std::sync::Arc<[datafusion::logical_expr::Expr]>,
    /// Scan range `[start, end)`. Readers with per-series time bounds skip series that
    /// have no sample in it; others ignore it.
    pub(crate) time_range: Option<common_time::range::TimestampRange>,
}

impl SeriesReadRequest {
    pub(crate) fn table_unrestricted(&self) -> bool {
        self.table_ids.is_unrestricted()
    }

    pub(crate) fn includes_table(&self, table_id: u32) -> bool {
        self.table_ids.contains(table_id)
    }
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
    pub(crate) table_ids: TableIdSelection,
    /// Allow the reader to return multiple series with an Arrow key dictionary.
    pub(crate) page_batches: bool,
    /// Exact selection. A block whose key is absent here is never read, even when its
    /// coarse `(table_id, tsid)` is present.
    pub(crate) keys: Option<Arc<SampleKeySelection>>,
    pub(crate) start: Option<i64>,
    pub(crate) end: Option<i64>,
}

impl SamplesReadRequest {
    pub(crate) fn table_unrestricted(&self) -> bool {
        self.table_ids.is_unrestricted()
    }

    pub(crate) fn includes_table(&self, table_id: u32) -> bool {
        self.table_ids.contains(table_id)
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
        table_ids: TableIdSelection,
        memory_pool: Option<Arc<dyn datafusion::execution::memory_pool::MemoryPool>>,
    ) -> Result<BoxStream<'static, Result<ExactSeriesKey>>> {
        let stream = self.read(SamplesReadRequest {
            table_ids,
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

/// Keeps the first position per name to avoid quadratic schema lookups.
pub(crate) fn column_positions(schema: &Schema) -> HashMap<&str, usize> {
    let mut positions = HashMap::with_capacity(schema.fields().len());
    for (index, field) in schema.fields().iter().enumerate() {
        positions.entry(field.name().as_str()).or_insert(index);
    }
    positions
}

/// Reads a column ID from an artifact schema field.
pub(crate) fn field_id(field: &Field) -> Result<u32> {
    field
        .metadata()
        .get(PARQUET_FIELD_ID_KEY)
        .and_then(|id| id.parse().ok())
        .ok_or_else(|| invalid(format!("missing column ID for {}", field.name())))
}

/// Checks whether a series index contains exactly the current non-reserved tags, each once.
///
/// Discovery re-encodes series keys from these tags without validating them again.
pub(crate) fn validate_series_schema(schema: &SchemaRef, metadata: &RegionMetadata) -> Result<()> {
    let mut ids = HashSet::new();
    for field in schema.fields().iter().skip(3) {
        let id = field_id(field)?;
        if ReservedColumnId::is_reserved(id) || !ids.insert(id) {
            return Err(invalid("duplicate or reserved series tag"));
        }
        let column = metadata
            .column_by_id(id)
            .ok_or_else(|| invalid("series tag absent from scan schema"))?;
        if column.semantic_type != SemanticType::Tag || column.column_schema.name != *field.name() {
            return Err(invalid("series tag schema changed; rebuild series indexes"));
        }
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
    use datatypes::arrow::datatypes::{DataType, Schema};
    use datatypes::prelude::DataType as _;
    use store_api::codec::PrimaryKeyEncoding;
    use store_api::metric_engine_consts::{
        DATA_SCHEMA_TABLE_ID_COLUMN_NAME, DATA_SCHEMA_TSID_COLUMN_NAME,
    };

    use super::*;
    use crate::test_util::sst_util::sst_region_metadata_with_encoding;

    #[test]
    fn column_positions_keep_first_match() {
        let schema = Arc::new(Schema::new(vec![
            Field::new(DATA_SCHEMA_TABLE_ID_COLUMN_NAME, DataType::UInt32, false),
            Field::new(DATA_SCHEMA_TSID_COLUMN_NAME, DataType::UInt64, false),
            Field::new("tag_b", DataType::Utf8, true),
            Field::new("tag_a", DataType::Utf8, true),
            Field::new("tag_b", DataType::Utf8, true),
        ]));
        let positions = column_positions(&schema);
        for field in schema.fields() {
            assert_eq!(
                positions.get(field.name().as_str()),
                schema.index_of(field.name()).ok().as_ref(),
                "{}",
                field.name()
            );
        }
    }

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
        // Discovery encodes keys from these fields without validating them again.
        let mut duplicated = fields.clone();
        duplicated.push(fields[index].clone());
        assert!(validate(duplicated).is_err());
    }
}
