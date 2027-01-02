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

//! Scanner-wide columnar candidates and independent, lazy sample reads.

mod candidates;
mod labels;
pub(crate) mod narthex;
#[cfg(test)]
mod tests;

use std::collections::{HashMap, HashSet, VecDeque};
use std::ops::Range;
use std::sync::Arc;
use std::time::Instant;

use api::v1::{OpType, SemanticType};
use common_error::ext::BoxedError;
use common_recordbatch::filter::SimpleFilterEvaluator;
use datafusion::execution::memory_pool::{MemoryConsumer, MemoryPool, MemoryReservation};
use datafusion_common::tree_node::TreeNode;
use datafusion_expr::{Expr, utils::split_conjunction};
use datatypes::arrow::array::{
    Array, ArrayRef, BinaryArray, BooleanArray, DictionaryArray, StringArray,
    StringDictionaryBuilder, UInt8Array, UInt32Array, UInt64Array,
};

use datatypes::arrow::compute::{cast, filter_record_batch, max, min, take};
use datatypes::arrow::datatypes::{DataType, Field, Schema, SchemaRef, TimeUnit, UInt32Type};
use datatypes::arrow::record_batch::RecordBatch;
use datatypes::series::raw::{RawSeriesChunk, SeriesIdentity};
use datatypes::series::{
    LabelNames, LocalLabels, SeriesLabelBatch, SeriesLabels, SeriesOrdering, label_digest,
    unread_labels_value,
};
use datatypes::value::Value;
use futures::stream::BoxStream;
use futures::{StreamExt, TryStreamExt};
#[cfg(test)]
use mito_codec::row_converter::SparsePrimaryKeyCodec;
use snafu::{IntoError, ResultExt};
use store_api::memory_pool::is_unbounded;
use store_api::metric_engine_consts::{
    DATA_SCHEMA_TABLE_ID_COLUMN_NAME, DATA_SCHEMA_TSID_COLUMN_NAME,
};
use store_api::region_engine::{
    PartitionRange, PreparedSeriesSource, RawLabelSource, SendableRawSeriesStream, SeriesInfo,
};
use store_api::storage::consts::{
    OP_TYPE_COLUMN_NAME, PRIMARY_KEY_COLUMN_NAME, ReservedColumnId, SEQUENCE_COLUMN_NAME,
};
use store_api::storage::{SequenceRange, TimeSeriesRowSelector};
use table::predicate::Predicate;
use tokio::sync::OnceCell;

pub(crate) use labels::PreparedLabelReader;

use crate::error::{
    ComputeArrowSnafu, Error, InvalidRecordBatchSnafu, NewRecordBatchSnafu, Result,
};
use crate::metrics::columnar_timer;
use crate::read::flat_merge::raw_output::{RawInput, RawInputStream, merge_raw_float};
use crate::read::range_cache::implied_time_range_from_exprs;
use crate::read::scan_region::{ScanInput, StreamContext};
use crate::read::scan_util::{
    FileScanMetrics, PartitionMetrics, PreparationMetrics, SamplesReadMetrics,
};
use crate::read::seq_scan::{FlatDedupMode, SeqScan};
use crate::read::series_scan::{RawScanPreparation, raw};
use crate::read::stream::ScanBatch;
use crate::read::{BoxedRecordBatchStream, ScannerMetrics};
use crate::region::options::MergeMode;
use crate::series_index::columnar::reader::READ_AHEAD_PERMITS;
use crate::series_index::format::{
    self, DiscoveredSeries, FormatReader, MergeSamples, SampleSelection, SamplesBatch,
    SamplesFormatReader, SamplesReadRequest, SeriesReadRequest, TableIdSelection,
};
use crate::series_index::samples::{SampleIds, encode_metric_prefix, series_id};
use crate::series_index::{MetricSeriesId, ROW_COUNT_COLUMN};
use crate::sst::file::FileTimeRange;
use crate::sst::parquet::flat_format::time_index_column_index;

fn invalid(reason: impl Into<String>) -> Error {
    InvalidRecordBatchSnafu {
        reason: reason.into(),
    }
    .build()
}

/// Errors are shared too: a failed execution must not restart discovery in another partition.
#[derive(Default)]
pub(crate) struct Preparation {
    source: OnceCell<std::result::Result<Arc<PreparedData>, Arc<Error>>>,
}

impl Preparation {
    pub(crate) async fn prepare_batches(
        &self,
        context: Arc<StreamContext>,
        ranges: Vec<PartitionRange>,
        metrics: PartitionMetrics,
        scan_pool: Arc<dyn MemoryPool>,
    ) -> Result<Arc<ColumnarPreparedSource>> {
        let source = self
            .acquire(metrics, |metrics| {
                let raw = RawScanPreparation {
                    schema: Arc::new(datatypes::series::samples::SeriesSchema {
                        fields: Vec::new().into(),
                        eval_grid: None,
                    }),
                    fields: Vec::new(),
                    predicates: Vec::new(),
                };
                PreparedData::prepare(
                    context,
                    ranges,
                    RawLabelSource::Explicit,
                    raw,
                    metrics,
                    scan_pool,
                )
            })
            .await?;
        if !matches!(source.data.labels, RawLabelSource::Explicit) {
            return Err(invalid("cannot change prepared output representation"));
        }
        Ok(source)
    }

    pub(crate) async fn prepare(
        &self,
        context: Arc<StreamContext>,
        ranges: Vec<PartitionRange>,
        labels: RawLabelSource,
        raw: RawScanPreparation,
        metrics: PartitionMetrics,
        scan_pool: Arc<dyn MemoryPool>,
    ) -> std::result::Result<Arc<dyn PreparedSeriesSource>, BoxedError> {
        metrics.on_first_poll();
        let expected = labels.clone();
        let source = self
            .acquire(metrics, |metrics| {
                PreparedData::prepare(context, ranges, labels, raw, metrics, scan_pool)
            })
            .await
            .map_err(BoxedError::new)?;
        if !same_labels(&source.data.labels, &expected) {
            return Err(BoxedError::new(invalid(
                "label binding changed after series preparation",
            )));
        }
        Ok(source)
    }

    async fn acquire<F>(
        &self,
        metrics: PartitionMetrics,
        prepare: impl FnOnce(PartitionMetrics) -> F,
    ) -> Result<Arc<ColumnarPreparedSource>>
    where
        F: Future<Output = Result<PreparedData>>,
    {
        // Acquisition includes waiting for another partition's discovery.
        let mut acquire = PreparationMetrics::for_scan(Some(&metrics));
        let _timer = columnar_timer(&mut acquire.data.columnar_prepare_acquire_wall);
        let data = self
            .source
            .get_or_init(|| async {
                prepare(metrics.clone())
                    .await
                    .map(Arc::new)
                    .map_err(Arc::new)
            })
            .await
            .as_ref()
            .map_err(|error| crate::error::ScanSeriesSnafu.into_error(error.clone()))?;
        Ok(Arc::new(ColumnarPreparedSource {
            data: data.clone(),
            metrics,
        }))
    }
}

pub(super) fn same_labels(left: &RawLabelSource, right: &RawLabelSource) -> bool {
    match (left, right) {
        (
            RawLabelSource::PrimaryKey {
                metric_name: a,
                physical_metadata: am,
                logical_tags: at,
            },
            RawLabelSource::PrimaryKey {
                metric_name: b,
                physical_metadata: bm,
                logical_tags: bt,
            },
        ) => {
            a == b
                && Arc::ptr_eq(am, bm)
                && at.len() == bt.len()
                && at
                    .iter()
                    .zip(bt.iter())
                    .all(|(a, b)| a.column_id == b.column_id && a.name == b.name)
        }
        _ => false,
    }
}

fn table_id_selection_from_values(values: &[Value]) -> Option<TableIdSelection> {
    let mut table_ids = Vec::with_capacity(values.len());
    for value in values {
        match value {
            Value::UInt32(table_id) => table_ids.push(*table_id),
            _ => return None,
        }
    }
    Some(TableIdSelection::only(table_ids))
}

/// Hashing and weighing a mask-cache key walks the predicate tree for every block.
/// Skip mask caching for large `IN` lists while retaining the filter.
const PREFILTER_CACHE_MAX_LIST_LITERALS: usize = 1024;

/// Whether `expr` holds, at any depth, an `IN` list past [`PREFILTER_CACHE_MAX_LIST_LITERALS`].
fn contains_long_in_list(expr: &Expr) -> bool {
    expr.exists(|node| {
        Ok(matches!(node, Expr::InList(list) if list.list.len() > PREFILTER_CACHE_MAX_LIST_LITERALS))
    })
    .unwrap_or(true)
}

/// Pushes the supported conjuncts into the request.
///
/// The second element reports, for every input conjunct, whether `ColumnarReader`
/// applies it exactly, so callers must not evaluate those conjuncts again.
fn series_read_request(schema: &Schema, conjuncts: &[&Expr]) -> (SeriesReadRequest, Vec<bool>) {
    let mut request = SeriesReadRequest {
        projection: schema
            .fields()
            .iter()
            .filter(|field| field.name() != ROW_COUNT_COLUMN)
            .map(|field| field.name().clone())
            .collect(),
        ..Default::default()
    };
    let mut accepted = Vec::with_capacity(conjuncts.len());
    let mut predicates = Vec::new();
    let mut cache_identity = true;
    for expr in conjuncts {
        let Some(filter) = SimpleFilterEvaluator::try_new_with_column_type(expr, &|name| {
            schema
                .field_with_name(name)
                .ok()
                .map(|field| field.data_type().clone())
        }) else {
            accepted.push(false);
            continue;
        };
        if !request
            .projection
            .iter()
            .any(|name| name == filter.column_name())
        {
            accepted.push(false);
            continue;
        }
        if filter.column_name() == DATA_SCHEMA_TABLE_ID_COLUMN_NAME {
            // An equality yields the singleton; a later list must not replace it.
            if filter.is_eq()
                && let Some(Value::UInt32(table_id)) = filter.literal_value()
            {
                // Keep all equality filters, including contradictory ones, for exact evaluation.
                request.table_ids = TableIdSelection::Singleton(table_id);
            } else if request.table_ids.as_singleton().is_none()
                && let Some(values) = filter.literal_list_values()
                && let Some(selection) = table_id_selection_from_values(&values)
            {
                request.table_ids = selection;
            }
        }
        // The identity is dropped once; the remaining filters are then neither inspected nor cloned.
        if cache_identity {
            if contains_long_in_list(expr) {
                cache_identity = false;
                predicates.clear();
            } else {
                predicates.push((*expr).clone());
            }
        }
        request.filters.push(filter);
        accepted.push(true);
    }
    if cache_identity {
        request.filter_exprs = predicates.into();
    }
    (request, accepted)
}

/// Flattens the scanner predicate into the conjuncts shared by pushdown and residual filters.
pub(super) fn predicate_conjuncts(predicate: Option<&Predicate>) -> Vec<&Expr> {
    predicate
        .into_iter()
        .flat_map(|predicate| predicate.exprs())
        .flat_map(split_conjunction)
        .collect()
}

/// Whether the scan's own time range already implies every one of `conjuncts`, so
/// treating them as satisfied cannot admit a row they reject.
///
/// `implied_time_range_from_exprs` returns a range `I` in which the conjunction `C` of the
/// conjuncts holds at every timestamp (`t ∈ I ⇒ C(t)`), so a scan range `R ⊆ I` also satisfies
/// `C` everywhere it can yield a row, and replaying `C` drops no row of `R`. Every row a sample
/// source yields after [`filter_visibility`] lies inside `input.time_range`: a source that clips
/// keeps the `ceil(start)..ceil(end)` slice of it in the sample time unit and returns a block
/// whole only when the block crosses neither bound, and a source that does not clip is filtered
/// against the range itself. A conjunct the extractor cannot fold into a range answers `None`,
/// which is "unknown" rather than "no rows", so it keeps its replay.
pub(super) fn scan_range_implies_time_conjuncts(input: &ScanInput, conjuncts: &[&Expr]) -> bool {
    let Some(range) = input.time_range.as_ref() else {
        return false;
    };
    let metadata = input.region_metadata();
    let time_index = &metadata.time_index_column().column_schema;
    implied_time_range_from_exprs(
        &time_index.name,
        metadata.time_index_type().unit(),
        conjuncts,
    )
    .is_some_and(|implied| range.and(&implied) == *range)
}

struct Candidate {
    /// Stable across every region containing this series.
    key: MetricSeriesId,
    /// The tags this series has, among those the scan reads per sample. Others are null.
    tags: HashMap<u32, String>,
    metric: Option<SeriesLabels>,
}

impl Candidate {
    /// Bytes this candidate owns outside its slot in a candidate vector.
    fn heap_bytes(&self) -> usize {
        self.tags.values().map(String::len).sum::<usize>()
            + self.tags.capacity() * (size_of::<(u32, String)>() + 16)
            + 64
    }
}

pub(crate) struct ColumnarPreparedSource {
    data: Arc<PreparedData>,
    metrics: PartitionMetrics,
}

/// Discovery results shared by all partitions of one execution.
#[derive(Clone)]
struct PreparedData {
    context: Arc<StreamContext>,
    labels: RawLabelSource,
    raw: Arc<RawScanPreparation>,
    sample_schema: Option<SchemaRef>,
    merge_field_start: usize,
    // Append-mode Narthex raw reads still require one row per series/timestamp.
    dedup_append_raw: bool,
    sample_partition: Option<Arc<SamplePartitionFilter>>,
    has_large_tag: bool,
    candidates: Arc<Vec<Candidate>>,
    samples: Arc<Vec<PreparedSamplesSource>>,
    scan_pool: Arc<dyn MemoryPool>,
    // Readers retain this reservation with the candidate set.
    reservation: Arc<MemoryReservation>,
}

pub(crate) struct PreparedSamplesSource {
    reader: Arc<dyn SamplesFormatReader>,
    // Only SST readers clip the requested time bounds.
    file_id: Option<crate::sst::file::RegionFileId>,
    // Inclusive bounds on all rows the reader can yield, including later writes.
    time_range: Option<FileTimeRange>,
}

/// Series indexes whose first batch is read before discovery reaches them.
const INDEX_READ_AHEAD: usize = 8;

/// Index readers carry time bounds and precede memtable readers.
pub(crate) type SeriesDiscovery = VecDeque<(Box<dyn FormatReader>, Option<FileTimeRange>)>;

impl PreparedData {
    async fn prepare(
        context: Arc<StreamContext>,
        ranges: Vec<PartitionRange>,
        labels: RawLabelSource,
        raw: RawScanPreparation,
        metrics: PartitionMetrics,
        scan_pool: Arc<dyn MemoryPool>,
    ) -> Result<Self> {
        // Direct preparation can overflow a caller's default stack during catalog discovery,
        // as exercised by the Narthex physical COPY test in debug builds.
        let task = common_runtime::spawn_query(async move {
            Self::prepare_inner(context, ranges, labels, raw, metrics, scan_pool).await
        });
        let _abort = crate::read::stream::AbortOnDrop(task.abort_handle());
        task.await.context(crate::error::JoinSnafu)?
    }

    async fn prepare_inner(
        context: Arc<StreamContext>,
        ranges: Vec<PartitionRange>,
        labels: RawLabelSource,
        raw: RawScanPreparation,
        metrics: PartitionMetrics,
        scan_pool: Arc<dyn MemoryPool>,
    ) -> Result<Self> {
        let mut reporter = PreparationMetrics::for_scan(Some(&metrics));
        let preparation_metrics = &mut reporter.data;
        let _timer = columnar_timer(&mut preparation_metrics.columnar_prepare_wall);
        preparation_metrics.prepare_executions = 1;
        let preparation_start = Instant::now();
        let input = &context.input;
        let metadata = input.region_metadata();
        let reservation = MemoryConsumer::new("ColumnarPreparedSource").register(&scan_pool);
        let started = Instant::now();
        let mut raw = raw;
        let batch_output = matches!(labels, RawLabelSource::Explicit);
        let dedup_append_raw = input.append_mode && !batch_output;
        let sample_schema = if batch_output {
            Some(input.mapper.input_arrow_schema(false))
        } else {
            sample_merge_schema(&context, &mut raw)?
        };
        // Raw sample projection strips all tags before merging.
        let merge_field_start = if !batch_output && sample_schema.is_some() {
            0
        } else {
            input.mapper.field_column_start()
        };
        preparation_metrics.columnar_prepare_schema += started.elapsed();
        let conjuncts = predicate_conjuncts(input.predicate_group().predicate());
        let partition = narthex_partition_filter(metadata.partition_expr.as_deref(), None)?;
        let mut required = HashSet::new();
        if let Some(rule) = &partition {
            rule.collect_column_names(&mut required);
        }
        // Series rows carry tags only, so a rule over any other column, such as the time index,
        // filters sample rows instead.
        let (series_partition, sample_partition) = match partition {
            Some(rule) if partition_on_tags_only(&rule, metadata) => (Some(rule), None),
            Some(rule) => (None, Some(SamplePartitionFilter::try_new(&rule, metadata)?)),
            None => (None, None),
        };
        // Only retain columns used for output, residual predicates, or partition routing.
        // Pushed predicates may still read other columns inside the series reader.
        let output = input.mapper.input_arrow_schema(false);
        if batch_output || sample_schema.is_none() {
            required.extend(output.fields().iter().map(|field| field.name().clone()));
        }
        let mut unread_labels = Vec::new();
        let bound_labels = match &labels {
            RawLabelSource::PrimaryKey {
                metric_name,
                logical_tags,
                ..
            } => {
                for tag in logical_tags.iter() {
                    if let Some(column) = metadata.column_by_id(tag.column_id) {
                        required.insert(column.column_schema.name.clone());
                    }
                }
                let mut tags = logical_tags
                    .iter()
                    .map(|tag| (tag.name.clone(), tag.column_id))
                    .collect::<Vec<_>>();
                tags.sort_unstable();
                let (names, ids): (Vec<_>, Vec<_>) = tags.into_iter().unzip();
                if ids.contains(&ReservedColumnId::unread_labels()) {
                    for field in output.fields() {
                        let unread = metadata.column_by_name(field.name()).filter(|column| {
                            column.semantic_type == SemanticType::Tag
                                && !ReservedColumnId::is_reserved(column.column_id)
                                && !ids.contains(&column.column_id)
                        });
                        if let Some(column) = unread {
                            required.insert(field.name().clone());
                            unread_labels.push((field.name().clone(), column.column_id));
                        }
                    }
                }
                let names = LabelNames::try_new(names).map_err(|e| invalid(e.to_string()))?;
                Some((metric_name.clone(), names, ids))
            }
            RawLabelSource::Explicit => None,
        };
        let needs_tag_values = batch_output || sample_schema.is_none();
        let started = Instant::now();
        let (samples, mut series) = narthex::open_sources(
            &context,
            &ranges,
            &required,
            &conjuncts,
            Some(&metrics),
            &scan_pool,
        )
        .await?;
        preparation_metrics.columnar_prepare_coverage += started.elapsed();
        preparation_metrics.prepare_sample_readers = samples.len() as u64;
        preparation_metrics.prepare_series_indexes = series.len() as u64;
        let mut retained_rows = 0_usize;
        let mut has_large_tag = false;
        let mut candidates = candidates::CandidateRuns::default();
        let prepare_reader = |reader: &dyn FormatReader,
                              index_range: Option<FileTimeRange>,
                              discovered: Option<Arc<DiscoveredSeries>>|
         -> Result<_> {
            let started = Instant::now();
            let schema = reader.schema();
            // Memtable schemas come from this scan's metadata and hold only the needed tags.
            if index_range.is_some() {
                format::validate_series_schema(&schema, metadata)?;
            }
            let (mut request, accepted) = series_read_request(&schema, &conjuncts);
            request.metrics = Some(metrics.clone());
            let mut projected = required.clone();
            for (expr, pushed) in conjuncts.iter().zip(&accepted) {
                if !pushed {
                    projected.extend(expr.column_refs().iter().map(|column| column.name.clone()));
                }
            }
            request.projection.retain(|name| {
                matches!(
                    name.as_str(),
                    DATA_SCHEMA_TABLE_ID_COLUMN_NAME | DATA_SCHEMA_TSID_COLUMN_NAME
                ) || projected.contains(name)
            });
            request.discovered = discovered;
            // Every row of an index lies inside its time range, so an index the scan range
            // covers cannot prune anything and its bounds are not read.
            request.time_range = index_range.and_then(|(first, last)| {
                input
                    .time_range
                    .filter(|range| !(range.contains(&first) && range.contains(&last)))
            });
            let positions = format::column_positions(&schema);
            let projection = request
                .projection
                .iter()
                .map(|name| {
                    positions
                        .get(name.as_str())
                        .copied()
                        .ok_or_else(|| invalid(format!("unknown series projection {name}")))
                })
                .collect::<Result<Vec<_>>>()?;
            let projected_schema = Arc::new(
                schema
                    .project(&projection)
                    .map_err(|e| invalid(e.to_string()))?,
            );
            let positions = format::column_positions(&projected_schema);
            // A tag that is absent from a series reads as null, so a column that the reader does
            // not know must fail here.
            let position = |id: u32| {
                metadata
                    .column_by_id(id)
                    .and_then(|column| positions.get(column.column_schema.name.as_str()))
                    .copied()
                    .ok_or_else(|| invalid("missing series tag column"))
            };
            let value_tags = if needs_tag_values {
                metadata
                    .primary_key_columns()
                    .filter(|column| {
                        !ReservedColumnId::is_reserved(column.column_id)
                            && projected.contains(&column.column_schema.name)
                    })
                    .map(|column| Ok((column.column_id, position(column.column_id)?)))
                    .collect::<Result<Vec<_>>>()?
            } else {
                sample_partition
                    .iter()
                    .flat_map(|filter| filter.tag_ids())
                    .map(|id| Ok((id, position(id)?)))
                    .collect::<Result<Vec<_>>>()?
            };
            let labels = match &bound_labels {
                Some((_, _, ids)) => ids
                    .iter()
                    .enumerate()
                    .filter(|(_, id)| **id != ReservedColumnId::unread_labels())
                    .map(|(name, id)| Ok((name, position(*id)?)))
                    .collect::<Result<Vec<_>>>()?,
                None => Vec::new(),
            };
            let digest = match &bound_labels {
                Some((_, _, ids)) => ids
                    .iter()
                    .position(|id| *id == ReservedColumnId::unread_labels())
                    .map(|name| {
                        let columns = unread_labels
                            .iter()
                            .map(|(label, id)| Ok((label.clone(), position(*id)?)))
                            .collect::<Result<Vec<_>>>()?;
                        Ok(UnreadLabels { name, columns })
                    })
                    .transpose()?,
                None => None,
            };
            let mut conditions = Vec::new();
            for (expr, accepted) in conjuncts.iter().zip(&accepted) {
                // The reader already applied accepted conjuncts exactly.
                if *accepted
                    || !expr
                        .column_refs()
                        .iter()
                        .all(|column| positions.contains_key(column.name.as_str()))
                {
                    continue;
                }
                conditions.push(*expr);
            }
            let residual =
                ResidualFilter::try_new(&projected_schema, &conditions, series_partition.as_ref())?;
            request.dictionary_labels = !needs_tag_values;
            let columns = DiscoveryColumns {
                count: projected_schema.fields().len(),
                value_tags,
                labels,
                digest,
                residual,
            };
            let elapsed = started.elapsed();
            Ok((columns, reader.read(request)?, elapsed))
        };
        let mut read_ahead = VecDeque::new();
        // Skipping a series saves an index its labels, and a memtable also the key.
        let index_labels = metadata.primary_key_columns().any(|column| {
            !ReservedColumnId::is_reserved(column.column_id)
                && required.contains(&column.column_schema.name)
        });
        let discovered_reservation = reservation.new_empty();
        let discovered = (index_labels || series.iter().any(|(_, range)| range.is_none()))
            .then(|| Arc::new(DiscoveredSeries::default()));
        let skipped = |index_range: Option<FileTimeRange>| {
            discovered
                .clone()
                .filter(|_| index_labels || index_range.is_none())
        };
        while let Some((reader, index_range)) = series.pop_front() {
            if index_range.is_some() {
                preparation_metrics.prepare_index_readers += 1;
            }
            let started = Instant::now();
            candidates.finish_run(&reservation)?;
            preparation_metrics.columnar_prepare_merge += started.elapsed();
            let (columns, mut batches, elapsed, mut head) = match read_ahead.pop_front() {
                Some(prefetched) => prefetched,
                None => {
                    let (columns, stream, elapsed) =
                        prepare_reader(reader.as_ref(), index_range, skipped(index_range))?;
                    (columns, Some(stream), elapsed, None)
                }
            };
            preparation_metrics.columnar_prepare_compile += elapsed;
            // Index readers precede the memtable readers, which skip the series found before them.
            for (next, next_range) in series
                .iter()
                .take(INDEX_READ_AHEAD)
                .skip(read_ahead.len())
                .take_while(|(_, index_range)| index_range.is_some())
            {
                let Ok(permit) = READ_AHEAD_PERMITS.try_acquire() else {
                    break;
                };
                let (next_columns, mut next_batches, elapsed) =
                    prepare_reader(next.as_ref(), *next_range, skipped(*next_range))?;
                // Read the first batch ahead while consuming the current index.
                let task = common_runtime::spawn_query(async move {
                    let batch = next_batches.try_next().await;
                    (batch, next_batches)
                });
                let abort = crate::read::stream::AbortOnDrop(task.abort_handle());
                let head = Some((task, abort, permit));
                read_ahead.push_back((next_columns, None, elapsed, head));
            }
            loop {
                let timer = columnar_timer(if index_range.is_some() {
                    &mut preparation_metrics.columnar_prepare_index_discovery_wall
                } else {
                    &mut preparation_metrics.columnar_prepare_mem_discovery_wall
                });
                let batch = if let Some((task, _abort, _permit)) = head.take() {
                    let (batch, stream) = task.await.context(crate::error::JoinSnafu)?;
                    batches = Some(stream);
                    batch
                } else {
                    batches
                        .as_mut()
                        .ok_or_else(|| invalid("missing prepared series stream"))?
                        .try_next()
                        .await
                };
                drop(timer);
                let Some(batch) = batch? else {
                    break;
                };
                preparation_metrics.prepare_discovered_rows += batch.num_rows() as u64;
                preparation_metrics.prepare_discovery_batches += 1;
                let started = Instant::now();
                if batch.num_columns() != columns.count {
                    return Err(invalid("unexpected series discovery columns"));
                }
                let selected = match &columns.residual {
                    Some(residual) => Some(residual.select(&batch)?),
                    None => None,
                };
                let selected_rows = selected
                    .as_ref()
                    .map_or(batch.num_rows(), |rows| rows.len());
                preparation_metrics.columnar_prepare_residual += started.elapsed();
                preparation_metrics.prepare_selected_rows += selected_rows as u64;
                let started = Instant::now();
                let mut duplicate_rows = 0_u64;
                let table = batch
                    .column_by_name(DATA_SCHEMA_TABLE_ID_COLUMN_NAME)
                    .ok_or_else(|| invalid("missing table ID column"))?
                    .as_any()
                    .downcast_ref::<UInt32Array>()
                    .ok_or_else(|| invalid("invalid table ID column"))?;
                let tsid = batch
                    .column_by_name(DATA_SCHEMA_TSID_COLUMN_NAME)
                    .ok_or_else(|| invalid("missing TSID column"))?
                    .as_any()
                    .downcast_ref::<UInt64Array>()
                    .ok_or_else(|| invalid("invalid TSID column"))?;
                let mut fresh = Vec::new();
                for index in 0..selected_rows {
                    let row = selected
                        .as_ref()
                        .map_or(index, |rows| rows.value(index) as usize);
                    let id = MetricSeriesId {
                        table_id: table.value(row),
                        tsid: tsid.value(row),
                    };
                    if candidates.contains(id) {
                        duplicate_rows += 1;
                    } else {
                        fresh.push((id, row));
                    }
                }
                if fresh.is_empty() {
                    preparation_metrics.prepare_duplicate_rows += duplicate_rows;
                    preparation_metrics.columnar_prepare_candidates += started.elapsed();
                    continue;
                }
                // The set only saves work in the sources that follow.
                if let Some(discovered) = &discovered
                    && !series.is_empty()
                    && discovered_reservation
                        .try_grow(fresh.len() * DiscoveredSeries::SERIES_BYTES)
                        .is_ok()
                {
                    discovered.extend(fresh.iter().map(|(id, _)| *id));
                }
                let value_arrays = columns
                    .value_tags
                    .iter()
                    .map(|(id, index)| (*id, batch.column(*index)))
                    .filter(|(_, array)| array.null_count() < array.len())
                    .map(|(id, array)| {
                        let array = cast(array, &DataType::Utf8).context(ComputeArrowSnafu)?;
                        Ok((id, array))
                    })
                    .collect::<Result<Vec<_>>>()?;
                let value_arrays = value_arrays
                    .iter()
                    .map(|(id, array)| {
                        let strings = array
                            .as_any()
                            .downcast_ref::<StringArray>()
                            .ok_or_else(|| invalid("invalid series tag array"))?;
                        Ok((*id, strings))
                    })
                    .collect::<Result<Vec<_>>>()?;
                let label_batch = if let Some((_, names, _)) = &bound_labels {
                    retained_rows += fresh.len();
                    let owner = Arc::new(
                        MemoryConsumer::new("ColumnarSeriesLabelBatch").register(&scan_pool),
                    );
                    let mut labels = label_columns(&batch, &columns.labels, &fresh)?;
                    if let Some(unread) = &columns.digest {
                        labels.extend(unread.digest(&batch, &fresh)?);
                    }
                    let label_batch = SeriesLabelBatch::try_new(
                        names.clone(),
                        fresh.len(),
                        labels,
                        owner.clone(),
                    )
                    .map_err(|e| invalid(e.to_string()))?;
                    owner
                        .try_grow(label_batch.estimated_size())
                        .context(crate::error::ScanMemoryExhaustedSnafu)?;
                    Some(Arc::new(label_batch))
                } else {
                    None
                };
                let mut tag_values = 0_u64;
                let mut batch_series = 0_u64;
                for (retained_row, (id, row)) in fresh.into_iter().enumerate() {
                    let mut values = HashMap::new();
                    for (column_id, strings) in &value_arrays {
                        if strings.is_null(row) {
                            continue;
                        }
                        let value = strings.value(row);
                        // Arrow Binary page offsets cover up to PAGE_ROWS keys.
                        if value.len() > i32::MAX as usize / crate::series_index::samples::PAGE_ROWS
                        {
                            has_large_tag = true;
                        }
                        values.insert(*column_id, value.to_owned());
                    }
                    tag_values += values.len() as u64;
                    let metric = if let Some(label_batch) = &label_batch
                        && let Some((metric_name, _, _)) = &bound_labels
                    {
                        batch_series += 1;
                        Some(
                            SeriesLabels::from_batch(
                                Some(metric_name.clone()),
                                label_batch.clone(),
                                retained_row,
                            )
                            .map_err(|e| invalid(e.to_string()))?,
                        )
                    } else {
                        None
                    };
                    let candidate = Candidate {
                        key: id,
                        tags: values,
                        metric,
                    };
                    candidates.push(candidate, &reservation)?;
                }
                preparation_metrics.prepare_tag_values += tag_values;
                preparation_metrics.prepare_duplicate_rows += duplicate_rows;
                preparation_metrics.prepare_batch_series += batch_series;
                preparation_metrics.columnar_prepare_candidates += started.elapsed();
            }
        }
        // Every reader is done, so release the set before the last merges are charged.
        drop(discovered);
        drop(discovered_reservation);
        let started = Instant::now();
        candidates.finish_run(&reservation)?;
        preparation_metrics.prepare_unsorted_runs = candidates.unsorted_runs();
        preparation_metrics.prepare_unique_series = candidates.len() as u64;
        preparation_metrics.prepare_retained_rows = retained_rows as u64;
        let candidates = candidates.into_sorted(&reservation)?;
        preparation_metrics.columnar_prepare_sort += started.elapsed();
        metrics.record_prepared_discovery(preparation_start.elapsed());
        Ok(Self {
            context,
            labels,
            raw: Arc::new(raw),
            sample_schema,
            merge_field_start,
            dedup_append_raw,
            sample_partition: sample_partition.map(Arc::new),
            has_large_tag,
            candidates: Arc::new(candidates),
            samples: Arc::new(samples),
            scan_pool,
            reservation: Arc::new(reservation),
        })
    }
}

/// Accumulates SST work across yields and reports it even when a limit stops the stream.
struct SampleFileReporter {
    partition: PartitionMetrics,
    id: crate::sst::file::RegionFileId,
    data: FileScanMetrics,
    batches: usize,
    record_batches: usize,
}

impl Drop for SampleFileReporter {
    fn drop(&mut self) {
        self.partition
            .report_narthex_file(self.id, &self.data, self.batches, self.record_batches);
    }
}

enum PreparedOutput {
    Flat(RecordBatch),
    Raw(RawSeriesChunk),
}

impl ColumnarPreparedSource {
    pub(crate) fn read_batches(&self, range: Range<usize>) -> Result<BoxedRecordBatchStream> {
        Ok(Box::pin(
            self.data
                .read_output(range, false, self.metrics.clone())?
                .and_then(|output| async move {
                    match output {
                        PreparedOutput::Flat(batch) => Ok(batch),
                        PreparedOutput::Raw(_) => Err(invalid("expected prepared flat output")),
                    }
                }),
        ))
    }
}

const CROSS_SOURCE_SKIP_BUFFER_LIMIT: usize = 1 << 20;

struct LastRowSources {
    order: Vec<usize>,
    // Only overlapping inputs need a per-series proof against the other sources.
    other_max: Option<i64>,
}

#[derive(Default)]
struct PutWitness {
    non_put: bool,
    newer: bool,
}

impl PutWitness {
    fn covers(&self) -> bool {
        !self.non_put && self.newer
    }
}

enum WitnessOutcome {
    Complete {
        items: Vec<(RawInput, usize)>,
        witnesses: HashMap<MetricSeriesId, PutWitness>,
        supported: bool,
        /// Held while the witnesses narrow the selection.
        witnesses_reservation: Option<MemoryReservation>,
    },
    Stream(RawInputStream),
    Retry,
}

enum WitnessFold {
    /// The input was folded into the witness map.
    Observed,
    /// The input has a shape the witness proof cannot use.
    Unsupported,
    /// The pool or the allocator denied the witness map's next table.
    Denied,
}

fn raw_input_memory(input: &RawInput) -> usize {
    match input {
        RawInput::Flat(batch) | RawInput::Dense { batch, .. } => batch.get_array_memory_size(),
        RawInput::FloatPut { block, .. } => {
            let sequence_bytes = match &block.sequence {
                format::PutSequence::Constant(_) => 0,
                format::PutSequence::PerRow(values) => values.inner().capacity(),
            };
            block
                .time
                .buffer_capacity()
                .saturating_add(block.values.inner().capacity())
                .saturating_add(sequence_bytes)
        }
    }
}

/// An upper bound on the bytes a witness map holding `capacity` entries has allocated.
///
/// Follows the current `std` map layout (hashbrown): four buckets per three usable entries in
/// the smallest table and eight per seven above, plus one control byte per bucket, so three
/// buckets per entry cover it. This is a charging estimate, not an API guarantee.
fn witness_map_bytes(capacity: usize) -> Option<usize> {
    capacity
        .checked_mul(3)?
        .checked_mul(size_of::<(MetricSeriesId, PutWitness)>() + 1)
}

/// Returns the witness of `id`, charging the witness map's next table before it grows.
///
/// A rehash frees the replaced table only after the new one holds every entry, so the
/// reservation covers both tables while the map grows and then shrinks to the retained one.
/// Returns `None` when the pool or the allocator denies the growth.
fn admit_witness<'m>(
    witnesses: &'m mut HashMap<MetricSeriesId, PutWitness>,
    id: MetricSeriesId,
    reservation: &MemoryReservation,
) -> Option<&'m mut PutWitness> {
    if witnesses.len() < witnesses.capacity() || witnesses.contains_key(&id) {
        return Some(witnesses.entry(id).or_default());
    }
    let grown = witness_map_bytes(witnesses.capacity().checked_mul(2)?.max(7))?;
    if reservation.try_grow(grown).is_err() {
        return None;
    }
    if witnesses.try_reserve(1).is_err() {
        let _ = reservation.try_shrink(grown);
        return None;
    }
    let retained = witness_map_bytes(witnesses.capacity())?;
    let replaced = reservation.size().saturating_sub(retained);
    if replaced != 0 {
        let _ = reservation.try_shrink(replaced);
    }
    Some(witnesses.entry(id).or_default())
}

fn observe_witness_batch(
    input: &RawInput,
    witnesses: &mut HashMap<MetricSeriesId, PutWitness>,
    reservation: &MemoryReservation,
    other_max: Option<i64>,
) -> WitnessFold {
    // filter_visibility already checked the region unit and removed invisible rows.
    let timestamps = |column: &ArrayRef| {
        datatypes::timestamp::timestamp_array_to_primitive(column).map(|(time, _)| time)
    };
    match input {
        RawInput::Flat(batch) => {
            if batch.num_rows() == 0 {
                return WitnessFold::Observed;
            }
            let Some(keys) = batch.column_by_name(PRIMARY_KEY_COLUMN_NAME) else {
                return WitnessFold::Unsupported;
            };
            let Some(operations) = batch.column_by_name(OP_TYPE_COLUMN_NAME) else {
                return WitnessFold::Unsupported;
            };
            let Some(operations) = operations.as_any().downcast_ref::<UInt8Array>() else {
                return WitnessFold::Unsupported;
            };
            let Ok(ids) = SampleIds::new(keys.as_ref()) else {
                return WitnessFold::Unsupported;
            };
            let time = other_max.and_then(|_| {
                timestamps(batch.column(time_index_column_index(batch.num_columns())))
            });
            let rows = batch.num_rows();
            let mut row = 0;
            while row < rows {
                let Ok((id, end)) = ids.run(row, rows) else {
                    return WitnessFold::Unsupported;
                };
                let run_all_put = (row..end).all(|index| {
                    !operations.is_null(index) && operations.value(index) == OpType::Put as u8
                });
                let Some(witness) = admit_witness(witnesses, id, reservation) else {
                    return WitnessFold::Denied;
                };
                witness.non_put |= !run_all_put;
                witness.newer |= other_max.is_none_or(|bound| {
                    time.as_ref()
                        .is_some_and(|time| time.values()[row..end].iter().any(|&t| t > bound))
                });
                row = end;
            }
            WitnessFold::Observed
        }
        RawInput::Dense {
            batch,
            key,
            columns,
        } => {
            let Some(operations) = batch.columns().get(columns[3]) else {
                return WitnessFold::Unsupported;
            };
            let Some(operations) = operations.as_any().downcast_ref::<UInt8Array>() else {
                return WitnessFold::Unsupported;
            };
            if operations.len() != batch.num_rows() {
                return WitnessFold::Unsupported;
            }
            let all = operations.null_count() == 0
                && operations
                    .values()
                    .iter()
                    .all(|&op| op == OpType::Put as u8);
            let Some(witness) = admit_witness(witnesses, *key, reservation) else {
                return WitnessFold::Denied;
            };
            witness.non_put |= !all;
            witness.newer |= other_max.is_none_or(|bound| {
                timestamps(batch.column(columns[1]))
                    .is_some_and(|time| max(&time).is_some_and(|t| t > bound))
            });
            WitnessFold::Observed
        }
        RawInput::FloatPut { key, block } => {
            // FloatPut blocks contain strictly increasing millisecond timestamps.
            let time = block.time.view();
            let Some(witness) = admit_witness(witnesses, *key, reservation) else {
                return WitnessFold::Denied;
            };
            witness.newer |= time.len() != 0
                && other_max.is_none_or(|bound| time.timestamp(time.len() - 1) > bound);
            WitnessFold::Observed
        }
    }
}

fn replay_buffered(
    items: Vec<(RawInput, usize)>,
    reservation: Arc<MemoryReservation>,
) -> RawInputStream {
    Box::pin(async_stream::stream! {
        for (item, bytes) in items {
            yield Ok::<RawInput, Error>(item);
            let _ = reservation.try_shrink(bytes);
        }
    })
}

async fn consume_witness_stream(
    mut stream: RawInputStream,
    reservation: Arc<MemoryReservation>,
    scan_pool: &Arc<dyn MemoryPool>,
    used_bytes: &mut usize,
    observe: bool,
    other_max: Option<i64>,
    unbounded: bool,
) -> Result<WitnessOutcome> {
    let mut items = Vec::new();
    let mut witnesses = HashMap::new();
    let mut witnesses_reservation: Option<MemoryReservation> = None;
    let mut supported = true;
    loop {
        let next = stream.try_next().await;
        let input = match next {
            Ok(Some(input)) => input,
            Ok(None) => {
                return Ok(WitnessOutcome::Complete {
                    items,
                    witnesses,
                    supported,
                    witnesses_reservation,
                });
            }
            Err(Error::ScanMemoryExhausted { .. }) => return Ok(WitnessOutcome::Retry),
            Err(error) => return Err(error),
        };
        let bytes =
            raw_input_memory(&input).saturating_add(std::mem::size_of::<(RawInput, usize)>());
        if (*used_bytes).saturating_add(bytes) > CROSS_SOURCE_SKIP_BUFFER_LIMIT {
            if !unbounded {
                return Ok(WitnessOutcome::Retry);
            }
            // The suspended source still charges the item that crossed the cap.
            // Its partial witnesses cannot narrow the remaining selection.
            let tail = replay_buffered(items, reservation)
                .chain(futures::stream::iter([Ok(input)]))
                .chain(stream);
            return Ok(WitnessOutcome::Stream(tail.boxed()));
        }
        if reservation.try_grow(bytes).is_err() {
            return Ok(WitnessOutcome::Retry);
        }
        *used_bytes += bytes;
        if observe && supported {
            let charge = witnesses_reservation.get_or_insert_with(|| {
                MemoryConsumer::new("ColumnarSamplesWitnesses").register(scan_pool)
            });
            match observe_witness_batch(&input, &mut witnesses, charge, other_max) {
                WitnessFold::Observed => {}
                WitnessFold::Unsupported => supported = false,
                WitnessFold::Denied => return Ok(WitnessOutcome::Retry),
            }
        }
        items.push((input, bytes));
    }
}

impl PreparedData {
    fn direct_raw_output(&self) -> bool {
        let input = &self.context.input;
        !matches!(self.labels, RawLabelSource::Explicit)
            && self.sample_partition.is_none()
            && input.filter_deleted
            && ((!input.append_mode && input.merge_mode == MergeMode::LastRow)
                || self.dedup_append_raw)
            && self.sample_schema.as_ref().is_some_and(|schema| {
                schema.fields().len() == 5
                    && schema.field(0).data_type() == &DataType::Float64
                    && schema.field(1).data_type()
                        == &DataType::Timestamp(TimeUnit::Millisecond, None)
            })
            && (self.raw.predicates.is_empty() || self.scan_range_covers_residuals(false))
    }

    fn scan_range_covers_residuals(&self, empty_residuals_covered: bool) -> bool {
        // Discovery already applies the tag conjuncts. Every other conjunct must
        // follow from the bounds enforced by the sample visibility check.
        let metadata = self.context.input.region_metadata();
        let mut residuals = predicate_conjuncts(self.context.input.predicate_group().predicate());
        residuals.retain(|expr| {
            !expr.column_refs().iter().all(|column| {
                metadata
                    .column_by_name(&column.name)
                    .is_some_and(|column| column.semantic_type == SemanticType::Tag)
            })
        });
        if empty_residuals_covered && residuals.is_empty() {
            return true;
        }
        scan_range_implies_time_conjuncts(&self.context.input, &residuals)
    }

    fn last_row_source_order(&self) -> Option<LastRowSources> {
        let input = &self.context.input;
        #[cfg(feature = "enterprise")]
        if !input.extension_ranges().is_empty() {
            return None;
        }
        if !matches!(
            input.series_row_selector,
            Some(TimeSeriesRowSelector::LastRow { after_merge: true })
        ) || input.append_mode
            || input.merge_mode != MergeMode::LastRow
            || !input.filter_deleted
            || input.snapshot_sequence.is_some()
            || input.sequence_range.is_some()
            || input.compaction
            || self.sample_partition.is_some()
            || !self.samples.iter().any(|source| source.file_id.is_some())
        {
            return None;
        }
        if !self.scan_range_covers_residuals(true) {
            return None;
        }
        // Prove disjointness across the entire input, not just the opened subset.
        // A live memtable's current stats cannot bound writes after preparation.
        let mut ranges: Vec<_> = input.files.iter().map(|file| file.time_range()).collect();
        let newest_sst = ranges.iter().map(|range| range.1).max()?;
        let mut memtables_newer = true;
        for memtable in &input.memtables {
            let range = memtable.container_time_range()?;
            memtables_newer &= range.0 > newest_sst;
            ranges.push(range);
        }
        if ranges.iter().any(|(start, end)| start > end)
            || self
                .samples
                .iter()
                .any(|source| source.time_range.is_none())
        {
            return None;
        }
        ranges.sort_unstable_by_key(|range| std::cmp::Reverse(range.1));
        let mut order: Vec<_> = (0..self.samples.len()).collect();
        order.sort_unstable_by_key(|&i| std::cmp::Reverse(self.samples[i].time_range.map(|r| r.1)));
        if ranges.windows(2).all(|pair| pair[0].0 > pair[1].1) {
            if !memtables_newer {
                return None;
            }
            return Some(LastRowSources {
                order,
                other_max: None,
            });
        }

        // Overlap disables block tails. Only a complete set of readers with a unique
        // highest upper bound can prove a visible Put newer than every other source.
        let unit = input.region_metadata().time_index_type().unit();
        if self.samples.len() != ranges.len() || ranges.iter().any(|range| range.1.unit() != unit) {
            return None;
        }
        let highest = self.samples[order[0]].time_range?.1;
        let other_max = self.samples[order[1]].time_range?.1;
        if highest <= other_max {
            return None;
        }
        if let Some(end) = input.time_range.as_ref().and_then(|range| *range.end())
            && end.convert_to_ceil(unit)?.value() <= other_max.value().checked_add(1)?
        {
            return None;
        }
        Some(LastRowSources {
            order,
            other_max: Some(other_max.value()),
        })
    }

    /// Compiles the scan predicate into the time-only conjuncts replayed on every sample
    /// block before the merge, and the remaining conjuncts replayed after it.
    ///
    /// The first list is empty when the scan time range already implies those conjuncts
    /// (see [`scan_range_implies_time_conjuncts`]), so replaying them cannot drop a row.
    #[allow(clippy::type_complexity)]
    fn compile_predicates(
        &self,
    ) -> Result<(
        Vec<Arc<dyn datafusion::physical_plan::PhysicalExpr>>,
        Vec<Arc<dyn datafusion::physical_plan::PhysicalExpr>>,
    )> {
        let context = &self.context;
        let mut filters = Vec::new();
        let mut time_conjuncts = Vec::new();
        let mut time_filters = Vec::new();
        if !matches!(self.labels, RawLabelSource::Explicit) {
            return Ok((time_filters, filters));
        }
        // Batch output keeps this schema before and after the merge.
        let schema = context.input.mapper.input_arrow_schema(false);
        let time_index = &context
            .input
            .region_metadata()
            .time_index_column()
            .column_schema
            .name;
        for expr in predicate_conjuncts(context.input.predicate_group().predicate()) {
            let filter = Predicate::to_physical_expr(expr, &schema)
                .map_err(|error| invalid(error.to_string()))?;
            if expr
                .column_refs()
                .iter()
                .all(|column| &column.name == time_index)
            {
                time_conjuncts.push(expr);
                time_filters.push(filter);
            } else {
                filters.push(filter);
            }
        }
        if scan_range_implies_time_conjuncts(&context.input, &time_conjuncts) {
            time_filters.clear();
        }
        Ok((time_filters, filters))
    }

    fn read_output(
        &self,
        range: Range<usize>,
        direct_raw: bool,
        metrics: PartitionMetrics,
    ) -> Result<BoxStream<'static, Result<PreparedOutput>>> {
        if range.start > range.end || range.end > self.candidates.len() {
            return Err(invalid("series range out of bounds"));
        }
        let context = self.context.clone();
        let sample_schema = self
            .sample_schema
            .clone()
            .unwrap_or_else(|| context.input.mapper.input_arrow_schema(false));
        let explicit_labels = matches!(self.labels, RawLabelSource::Explicit);
        let has_large_tag = self.has_large_tag;
        let candidates = self.candidates.clone();
        let samples = self.samples.clone();
        let reservation = self.reservation.clone();
        let scan_pool = self.scan_pool.clone();
        let field_column_start = self.merge_field_start;
        let dedup_append_raw = self.dedup_append_raw;
        let sample_partition = self.sample_partition.clone();
        // Time-only conjuncts drop every version of a (series, time) key alike, so they
        // commute with dedup and, when they still need replaying, must run before the merge:
        // a row selector inside the merge would otherwise pick a row they reject. Other
        // conjuncts may depend on which version dedup keeps and stay after the merge.
        // Volatile conjuncts never get here: DataFusion's `PushDownFilter` keeps them in the
        // `Filter` above the scan.
        let (time_filters, filters) = self.compile_predicates()?;
        let source_order = if time_filters.is_empty() {
            self.last_row_source_order()
        } else {
            None
        };
        let last_row_block_tail = source_order.as_ref().is_some_and(|s| s.other_max.is_none());
        let time_filters = Arc::new(time_filters);
        let stream = async_stream::try_stream! {
            let _reservation = reservation;
            if range.is_empty() { return; }
            // Slicing the result of CandidateRuns::into_sorted preserves strict ID order.
            let reservation = MemoryConsumer::new("ColumnarSamplesSelection").register(&scan_pool);
            let sample_candidates = if samples.is_empty() { &[] } else { &candidates[range.clone()] };
            let selection_bytes = sample_candidates.len()
                * std::mem::size_of::<MetricSeriesId>();
            reservation.try_grow(selection_bytes).context(crate::error::ScanMemoryExhaustedSnafu)?;
            let selection = SampleSelection::from_sorted_ids(sample_candidates.iter().map(|candidate| candidate.key));
            let metadata = context.input.region_metadata();
            let allow_pages = sample_partition.is_none()
                && (sample_schema.fields().iter().all(|field| {
                    metadata
                        .column_by_name(field.name())
                        .is_none_or(|column| column.semantic_type != SemanticType::Tag)
                }) || (explicit_labels
                    // Tagged pages can reserve more memory than the per-series path.
                    && is_unbounded(scan_pool.as_ref())
                    && output_keeps_tag_dictionary(&context)
                    && !has_large_tag));
            let mut filtered_selection: Option<MemoryReservation> = None;
            let make_source = {
                let context = context.clone();
                let candidates = candidates.clone();
                let range = range.clone();
                let sample_schema = sample_schema.clone();
                let scan_pool = scan_pool.clone();
                let sample_partition = sample_partition.clone();
                let time_filters = time_filters.clone();
                move |source: &PreparedSamplesSource,
                      selection: SampleSelection,
                      partition: PartitionMetrics|
                 -> RawInputStream {
                    let context = context.clone();
                    let candidates = candidates.clone();
                    let range = range.clone();
                    let sample_schema = sample_schema.clone();
                    let scan_pool = scan_pool.clone();
                    let sample_partition = sample_partition.clone();
                    let time_filters = time_filters.clone();
                    let reader = source.reader.clone();
                    let file_id = source.file_id;
                    Box::pin(async_stream::try_stream! {
                    let reservation = MemoryConsumer::new("ColumnarSamplesRead").register(&scan_pool);
                    let mut reporter = SamplesReadMetrics::for_scan(Some(&partition));
                    let stage_metrics = &mut reporter.data;
                    let schema = reader.schema();
                    let (start, end, exact_bounds) = sample_bounds(&schema, &context)?;
                    let time_range_applied = file_id.is_some() && exact_bounds;
                    let page_batches = allow_pages && reader.supports_page_batches();
                    let mut projection = sample_projection(&schema, &context);
                    if page_batches {
                        projection.retain(|name| sample_schema.index_of(name).is_ok());
                    }
                    let direct_columns = if direct_raw
                        && exact_bounds
                        && context.input.snapshot_sequence.is_none()
                        && context.input.sequence_range.is_none()
                    {
                        {
                            let slots = [0, 1, 3, 4].map(|i| {
                                let field = sample_schema.field(i);
                                let index = projection.iter().position(|name| name == field.name())?;
                                let source = schema.field_with_name(field.name()).ok()?;
                                (source.data_type() == field.data_type()).then_some(index)
                            });
                            match slots {
                                [Some(value), Some(time), Some(sequence), Some(operation)] => Some([value, time, sequence, operation]),
                                _ => None,
                            }
                        }
                    } else {
                        None
                    };
                    let request = SamplesReadRequest {
                        metrics: Some(partition.clone()),
                        projection,
                        page_batches,
                        memory_pool: Some(scan_pool.clone()),
                        selection,
                        start,
                        end,
                        last_row_block_tail: last_row_block_tail && time_range_applied,
                        ..Default::default()
                    };
                    let allow_float_put = time_range_applied && direct_columns.is_some();
                    let start = Instant::now();
                    let mut batches = reader.read_for_merge(request, allow_float_put)?;
                    let build_reader_cost = start.elapsed();
                    partition.inc_build_reader_cost(build_reader_cost);
                    let mut file = file_id.map(|id| SampleFileReporter {
                        partition: partition.clone(),
                        id,
                        data: FileScanMetrics { build_reader_cost, num_ranges: 1, ..Default::default() },
                        batches: 0,
                        record_batches: 0,
                    });
                    if file.is_none() {
                        partition.inc_num_mem_ranges(1);
                    }
                    loop {
                        let start = Instant::now();
                        let next = batches.try_next().await;
                        if let Some(file) = &mut file {
                            file.data.scan_cost += start.elapsed();
                        }
                        let Some(samples) = next? else { break };
                        if let Some(file) = &mut file {
                            file.batches += 1;
                            file.data.num_rows += match &samples {
                                MergeSamples::Batch(batch) => {
                                    file.record_batches += 1;
                                    batch.num_rows()
                                }
                                MergeSamples::FloatPut { block, .. } => block.values.len(),
                            };
                        }
                        let samples = match samples {
                            MergeSamples::Batch(batch) => batch,
                            MergeSamples::FloatPut { id, block } => {
                                let ordinal = candidates[range.clone()]
                                    .binary_search_by(|candidate| candidate.key.cmp(&id))
                                    .map_err(|_| invalid("sample contains an unselected series"))?
                                    + range.start;
                                let sequence_bytes = match &block.sequence {
                                    format::PutSequence::Constant(_) => 0,
                                    format::PutSequence::PerRow(values) => values.inner().capacity(),
                                };
                                let bytes = block.time.buffer_capacity()
                                    .saturating_add(block.values.inner().capacity())
                                    .saturating_add(sequence_bytes);
                                reservation.try_grow(bytes).context(crate::error::ScanMemoryExhaustedSnafu)?;
                                yield RawInput::FloatPut { key: candidates[ordinal].key, block };
                                reservation.shrink(bytes);
                                continue;
                            }
                        };
                        let started = std::time::Instant::now();
                        let flat = match samples {
                            SamplesBatch::Page(batch) => {
                                let labels = explicit_labels.then(|| (
                                    &candidates[range.clone()],
                                    context.input.region_metadata().as_ref(),
                                ));
                                page_to_flat(batch, &sample_schema, labels)?
                            }
                            SamplesBatch::Series { .. } => Err(invalid("expected ID-selected samples"))?,
                            SamplesBatch::Metric { batch, id: key } => {
                                let ordinal = candidates[range.clone()]
                                    .binary_search_by(|candidate| candidate.key.cmp(&key))
                                    .map_err(|_| invalid("sample contains an unselected series"))?
                                    + range.start;
                                if let Some(columns) = direct_columns
                                    && columns.iter().all(|&i| i < batch.num_columns())
                                    && columns[1..].iter().all(|&i| batch.column(i).null_count() == 0)
                                {
                                    let batch = filter_visibility(batch, &context, time_range_applied)?;
                                    if batch.num_rows() == 0 { continue; }
                                    let bytes = batch.get_array_memory_size();
                                    reservation.try_grow(bytes).context(crate::error::ScanMemoryExhaustedSnafu)?;
                                    yield RawInput::Dense { batch, key: candidates[ordinal].key, columns };
                                    reservation.shrink(bytes);
                                    continue;
                                }
                                let candidate = &candidates[ordinal];
                                let flat = sample_to_flat(batch, key, Some(&candidate.tags), &context, &sample_schema)?;
                                match &sample_partition {
                                    Some(filter) => filter.filter(flat, key, Some(&candidate.tags))?,
                                    None => flat,
                                }
                            }
                        };
                        let mut flat = filter_visibility(flat, &context, time_range_applied)?;
                        for filter in time_filters.iter() {
                            flat = common_recordbatch::filter::batch_filter(&flat, filter)
                                .map_err(|error| invalid(error.to_string()))?;
                        }
                        stage_metrics.columnar_sample_adapt += started.elapsed();
                        if flat.num_rows() == 0 { continue; }
                        let bytes = flat.get_array_memory_size();
                        reservation.try_grow(bytes).context(crate::error::ScanMemoryExhaustedSnafu)?;
                        yield RawInput::Flat(flat);
                        reservation.shrink(bytes);
                    }
                    })
                }
            };
            let mut cross_order = source_order.filter(|sources| sources.order.len() > 1);
            if cross_order.is_some() {
                for source in samples.iter() {
                    let (_, _, exact) = sample_bounds(&source.reader.schema(), &context)?;
                    if !exact || source.reader.supports_page_batches() {
                        cross_order = None;
                        break;
                    }
                }
            }
            let speculative_sources: Option<Vec<RawInputStream>> =
                if let Some(LastRowSources { order, other_max }) = cross_order {
                    let mut source_slots: Vec<Option<RawInputStream>> =
                        (0..samples.len()).map(|_| None).collect();
                    // Only this pool cannot deny later reads while buffered siblings
                    // are live. Other pools must be able to retry before any output.
                    let unbounded = is_unbounded(scan_pool.as_ref());
                    let mut remaining = selection.clone();
                    let buffer_reservation = Arc::new(
                        MemoryConsumer::new("ColumnarCrossSourceTail").register(&scan_pool),
                    );
                    let mut buffered_bytes = 0usize;
                    let mut filtered_bytes = 0usize;
                    let mut next_position = 0;
                    let mut retry = false;
                    while next_position < order.len() {
                        if remaining.ids().is_some_and(|ids| ids.is_empty()) {
                            break;
                        }
                        let position = next_position;
                        let index = order[position];
                        let last = position + 1 == order.len();
                        // With overlap a prior Delete could invalidate a later witness.
                        let observe = !last && (other_max.is_none() || position == 0);
                        if !observe && (unbounded || buffered_bytes == 0) {
                            break;
                        }
                        let source_stream = make_source(
                            &samples[index],
                            remaining.clone(),
                            metrics.clone(),
                        );
                        match consume_witness_stream(
                            source_stream,
                            buffer_reservation.clone(),
                            &scan_pool,
                            &mut buffered_bytes,
                            observe,
                            other_max,
                            unbounded,
                        ).await? {
                            WitnessOutcome::Stream(stream) => {
                                source_slots[index] = Some(stream);
                                next_position = position + 1;
                                break;
                            }
                            WitnessOutcome::Retry => {
                                retry = true;
                                break;
                            }
                            WitnessOutcome::Complete {
                                items,
                                witnesses,
                                supported,
                                witnesses_reservation: _witnesses_reservation,
                            } => {
                                if !items.is_empty() {
                                    source_slots[index] = Some(replay_buffered(
                                        items,
                                        buffer_reservation.clone(),
                                    ));
                                }
                                next_position = position + 1;
                                if last || !supported || witnesses.is_empty() {
                                    continue;
                                }
                                let old_len = remaining.ids().map_or(0, |ids| ids.len());
                                let kept_len = remaining
                                    .ids()
                                    .map(|ids| {
                                        ids.iter()
                                            .filter(|id| {
                                                !witnesses.get(*id).is_some_and(PutWitness::covers)
                                            })
                                            .count()
                                    })
                                    .unwrap_or_default();
                                if kept_len == old_len {
                                    continue;
                                }
                                let new_bytes =
                                    kept_len * std::mem::size_of::<MetricSeriesId>();
                                let charge_failed = {
                                    let filtered_reservation =
                                        filtered_selection.get_or_insert_with(|| {
                                            MemoryConsumer::new("ColumnarSamplesFilteredSelection")
                                                .register(&scan_pool)
                                        });
                                    filtered_reservation.try_grow(new_bytes).is_err()
                                };
                                if charge_failed {
                                    retry = true;
                                    break;
                                }
                                let collected: Arc<[MetricSeriesId]> = remaining
                                    .ids()
                                    .into_iter()
                                    .flatten()
                                    .copied()
                                    .filter(|id| !witnesses.get(id).is_some_and(PutWitness::covers))
                                    .collect();
                                let old = std::mem::replace(
                                    &mut remaining,
                                    SampleSelection::SelectedIds(collected),
                                );
                                drop(old);
                                if filtered_bytes != 0
                                    && let Some(filtered_reservation) = filtered_selection.as_ref()
                                {
                                    let _ = filtered_reservation.try_shrink(filtered_bytes);
                                }
                                filtered_bytes = new_bytes;
                            }
                        }
                    }
                    let result = if retry {
                        drop(source_slots);
                        None
                    } else {
                        if !remaining.ids().is_some_and(|ids| ids.is_empty()) {
                            for &index in &order[next_position..] {
                                source_slots[index] = Some(make_source(
                                    &samples[index],
                                    remaining.clone(),
                                    metrics.clone(),
                                ));
                            }
                        }
                        Some(source_slots.into_iter().flatten().collect())
                    };
                    drop(remaining);
                    // Live source streams still own the last filtered selection.
                    if retry || !unbounded {
                        drop(filtered_selection.take());
                    }
                    if retry {
                        buffer_reservation.free();
                    }
                    drop(buffer_reservation);
                    result
                } else {
                    None
                };
            let sources: Vec<RawInputStream> = if let Some(sources) = speculative_sources {
                sources
            } else {
                let mut sources = Vec::with_capacity(samples.len());
                for source in samples.iter() {
                    sources.push(make_source(
                        source,
                        selection.clone(),
                        metrics.clone(),
                    ));
                }
                sources
            };
            if direct_raw {
                let start = Instant::now();
                let last_row_only = matches!(
                    context.input.series_row_selector,
                    Some(TimeSeriesRowSelector::LastRow { after_merge: true })
                );
                let mut merged = merge_raw_float(
                    sources,
                    context.input.batch_size(),
                    Some(metrics.clone()),
                    last_row_only,
                );
                metrics.inc_build_reader_cost(start.elapsed());
                while let Some(chunk) = merged.try_next().await? {
                    yield PreparedOutput::Raw(chunk);
                }
                return;
            }
            let sources = sources.into_iter()
                .map(|stream| Box::pin(stream.and_then(|page| async move { page.into_flat() })) as BoxedRecordBatchStream)
                .collect();
            // The merge eagerly polls multiple sources. Each source already times its reader.
            let dedup = if dedup_append_raw {
                FlatDedupMode::AppendLastRow
            } else {
                FlatDedupMode::Default
            };
            let mut merged = SeqScan::merge_flat_sources(
                &context, sources, Some(&metrics), dedup, sample_schema, field_column_start,
            ).await?;
            while let Some(mut batch) = merged.try_next().await? {
                for filter in &filters {
                    batch = common_recordbatch::filter::batch_filter(&batch, filter)
                        .map_err(|error| invalid(error.to_string()))?;
                }
                if batch.num_rows() > 0 {
                    yield PreparedOutput::Flat(batch);
                }
            }
        };
        Ok(Box::pin(stream))
    }
}

impl PreparedSeriesSource for ColumnarPreparedSource {
    fn num_series(&self) -> usize {
        self.data.candidates.len()
    }
    fn label_source(&self) -> &RawLabelSource {
        &self.data.labels
    }
    fn series_info(&self, ordinal: usize) -> std::result::Result<SeriesInfo, BoxedError> {
        let candidate = self
            .data
            .candidates
            .get(ordinal)
            .ok_or_else(|| BoxedError::new(invalid("series ordinal out of bounds")))?;
        Ok(SeriesInfo {
            identity: SeriesIdentity::Metric(candidate.key),
            metric: candidate.metric.clone(),
        })
    }
    fn read_series(
        &self,
        range: Range<usize>,
    ) -> std::result::Result<SendableRawSeriesStream, BoxedError> {
        let direct = self.data.direct_raw_output();
        let mut output = self
            .data
            .read_output(range.clone(), direct, self.metrics.clone())
            .map_err(BoxedError::new)?;
        let candidates = self.data.candidates.clone();
        let reservation = self.data.reservation.clone();
        let raw = self.data.raw.clone();
        let convert_cost = self.metrics.convert_cost();
        let chunks = async_stream::try_stream! {
            let _reservation = reservation;
            let mut pending: Option<RawSeriesChunk> = None;
            // Output is ordered by ID. Some candidates have no visible samples.
            let mut remaining = &candidates[range];
            let mut local_labels = LocalLabels::default();
            let mut attach = |mut chunk: RawSeriesChunk| {
                let SeriesIdentity::Metric(id) = chunk.identity else {
                    return Err(BoxedError::new(invalid("expected metric identity")));
                };
                while remaining.first().is_some_and(|c| c.key < id) {
                    remaining = &remaining[1..];
                }
                let candidate = remaining.first().filter(|c| c.key == id)
                    .ok_or_else(|| BoxedError::new(invalid("unknown merged series identity")))?;
                let metric = candidate.metric.as_ref()
                    .ok_or_else(|| BoxedError::new(invalid("missing series labels")))?;
                chunk.metric = Some(local_labels.localize(metric));
                Ok(chunk)
            };
            while let Some(item) = output.try_next().await.map_err(BoxedError::new)? {
                let mut batch = match item {
                    PreparedOutput::Raw(chunk) => { yield attach(chunk)?; continue; }
                    PreparedOutput::Flat(batch) => batch,
                };
                for predicate in &raw.predicates {
                    batch = common_recordbatch::filter::batch_filter(&batch, predicate)
                        .map_err(|e| BoxedError::new(invalid(e.to_string())))?;
                }
                let index = crate::sst::parquet::flat_format::primary_key_column_index(batch.num_columns());
                let ids = SampleIds::new(batch.column(index).as_ref()).map_err(BoxedError::new)?;
                let mut start = 0;
                while start < batch.num_rows() {
                    let (id, end) = ids.run(start, batch.num_rows()).map_err(BoxedError::new)?;
                    let identity = SeriesIdentity::Metric(id);
                    if let Some(mut previous) = pending.take() {
                        previous.is_last = previous.identity != identity;
                        yield attach(previous)?;
                    }
                    let started = Instant::now();
                    pending = Some(raw::chunk(&batch, start, end, identity, &raw.schema, &raw.fields)?);
                    convert_cost.add_duration(started.elapsed());
                    start = end;
                }
            }
            if let Some(mut last) = pending {
                last.is_last = true;
                yield attach(last)?;
            }
        };
        Ok(raw::from_stream(
            self.data.raw.schema.clone(),
            self.data.labels.clone(),
            SeriesOrdering::KeyThenTime,
            measure_output(
                std::future::ready(Ok(Box::pin(chunks))),
                self.metrics.clone(),
                |chunk| chunk.time.len(),
            ),
        ))
    }
}

/// How the batches of one discovery reader are used. Columns are positions in its projection.
struct DiscoveryColumns {
    count: usize,
    /// Tags that samples need per series, by column ID.
    value_tags: Vec<(u32, usize)>,
    /// The bound label names, by position, and their columns.
    labels: Vec<(usize, usize)>,
    digest: Option<UnreadLabels>,
    residual: Option<ResidualFilter>,
}

/// Predicates that the discovery reader did not apply, including the partition rule.
///
/// They run on a batch of only the columns they read, in the logical types they expect. The other
/// columns, which can be thousands of tags, are neither expanded nor filtered.
struct ResidualFilter {
    /// Positions of the columns in the discovery batch.
    columns: Vec<usize>,
    /// The columns followed by the row index in the discovery batch.
    schema: SchemaRef,
    filters: Vec<Arc<dyn datafusion::physical_plan::PhysicalExpr>>,
}

impl ResidualFilter {
    fn try_new(
        projected: &Schema,
        conditions: &[&Expr],
        partition: Option<&partition::expr::PartitionExpr>,
    ) -> Result<Option<Self>> {
        if conditions.is_empty() && partition.is_none() {
            return Ok(None);
        }
        let mut names = conditions
            .iter()
            .flat_map(|expr| expr.column_refs())
            .map(|column| column.name.clone())
            .collect::<HashSet<_>>();
        if let Some(partition) = partition {
            partition.collect_column_names(&mut names);
        }
        let columns = projected
            .fields()
            .iter()
            .enumerate()
            .filter(|(_, field)| names.contains(field.name()))
            .map(|(index, _)| index)
            .collect::<Vec<_>>();
        let mut fields = columns
            .iter()
            .map(|index| projected.fields()[*index].clone())
            .collect::<Vec<_>>();
        fields.push(Arc::new(Field::new("__row", DataType::UInt32, false)));
        let schema = Arc::new(Schema::new(fields));
        let mut filters = conditions
            .iter()
            .map(|expr| {
                Predicate::to_physical_expr(expr, &schema).map_err(|e| invalid(e.to_string()))
            })
            .collect::<Result<Vec<_>>>()?;
        if let Some(partition) = partition {
            filters.push(
                partition
                    .try_as_physical_expr(&schema)
                    .map_err(|error| invalid(error.to_string()))?,
            );
        }
        Ok(Some(Self {
            columns,
            schema,
            filters,
        }))
    }

    /// Returns the rows of `batch` that pass.
    fn select(&self, batch: &RecordBatch) -> Result<UInt32Array> {
        let mut arrays = self
            .columns
            .iter()
            .zip(self.schema.fields())
            .map(|(index, field)| {
                cast(batch.column(*index), field.data_type()).context(ComputeArrowSnafu)
            })
            .collect::<Result<Vec<_>>>()?;
        arrays.push(Arc::new(UInt32Array::from_iter_values(
            0..batch.num_rows() as u32,
        )));
        let mut narrow =
            RecordBatch::try_new(self.schema.clone(), arrays).context(NewRecordBatchSnafu)?;
        for filter in &self.filters {
            narrow = common_recordbatch::filter::batch_filter(&narrow, filter)
                .map_err(|e| invalid(e.to_string()))?;
        }
        narrow
            .columns()
            .last()
            .and_then(|rows| rows.as_any().downcast_ref::<UInt32Array>())
            .cloned()
            .ok_or_else(|| invalid("missing filtered series rows"))
    }
}

/// Labels that only tell whether two series have equal label sets. Their digest is kept in place
/// of their values.
struct UnreadLabels {
    /// The position of the digest in the bound label names.
    name: usize,
    /// The labels and their columns.
    columns: Vec<(String, usize)>,
}

impl UnreadLabels {
    /// Returns the digest of each of the `fresh` rows, or `None` when no row has such a label.
    fn digest(
        &self,
        batch: &RecordBatch,
        fresh: &[(MetricSeriesId, usize)],
    ) -> Result<Option<(usize, ArrayRef)>> {
        let mut digests: Vec<Option<u128>> = vec![None; fresh.len()];
        let mut has_empty = vec![false; fresh.len()];
        let mut add = |index: usize, digest: Option<u128>| {
            has_empty[index] |= digest.is_none();
            let sum = digests[index].get_or_insert(0);
            *sum = sum.wrapping_add(digest.unwrap_or(0));
        };
        for (label, index) in &self.columns {
            let array = batch.column(*index);
            if array.null_count() == array.len() {
                continue;
            }
            // An empty value is an absent label.
            let digest = |value: &str| (!value.is_empty()).then(|| label_digest(label, value));
            if let Some(dict) = array.as_any().downcast_ref::<DictionaryArray<UInt32Type>>()
                && let Some(values) = dict.values().as_any().downcast_ref::<StringArray>()
            {
                let mut slots: Vec<Option<Option<u128>>> = vec![None; values.len()];
                for (index, (_, row)) in fresh.iter().enumerate() {
                    if dict.keys().is_null(*row) {
                        continue;
                    }
                    let slot = dict.keys().value(*row) as usize;
                    if values.is_null(slot) {
                        continue;
                    }
                    add(
                        index,
                        *slots[slot].get_or_insert_with(|| digest(values.value(slot))),
                    );
                }
            } else if let Some(values) = array.as_any().downcast_ref::<StringArray>() {
                for (index, (_, row)) in fresh.iter().enumerate() {
                    if !values.is_null(*row) {
                        add(index, digest(values.value(*row)));
                    }
                }
            } else {
                return Err(invalid("invalid series tag array"));
            }
        }
        if digests.iter().all(Option::is_none) {
            return Ok(None);
        }
        let values: StringArray = digests
            .into_iter()
            .zip(fresh)
            .zip(has_empty)
            .map(|((digest, (id, _)), has_empty)| {
                digest.map(|digest| unread_labels_value(digest, has_empty.then_some(id.tsid)))
            })
            .collect();
        Ok(Some((self.name, Arc::new(values))))
    }
}

/// Returns the label columns of the `fresh` rows, each with the position of its name. Columns
/// without a value are left out.
fn label_columns(
    batch: &RecordBatch,
    labels: &[(usize, usize)],
    fresh: &[(MetricSeriesId, usize)],
) -> Result<Vec<(usize, ArrayRef)>> {
    let rows = (fresh.len() < batch.num_rows())
        .then(|| UInt32Array::from_iter_values(fresh.iter().map(|(_, row)| *row as u32)));
    let mut columns = Vec::new();
    for (name, index) in labels {
        let array = batch.column(*index);
        if array.null_count() == array.len() {
            continue;
        }
        let array = match &rows {
            Some(rows) => take(array, rows, None).context(ComputeArrowSnafu)?,
            None => array.clone(),
        };
        // Every label is a string, including a bound TSID.
        let array = if array.data_type() == &DataType::UInt64 {
            cast(&array, &DataType::Utf8).context(ComputeArrowSnafu)?
        } else {
            array
        };
        if array.null_count() < array.len() {
            columns.push((*name, compact_label_dictionary(array)?));
        }
    }
    Ok(columns)
}

/// Shares the decoded block unless filtering or deduplication left a sparse dictionary.
fn compact_label_dictionary(array: ArrayRef) -> Result<ArrayRef> {
    // Check occupancy only for unusually heavy values; this is not a reservation estimate.
    const BYTES_PER_ROW: usize = 256;
    let rows = array.len();
    let Some(dict) = array.as_any().downcast_ref::<DictionaryArray<UInt32Type>>() else {
        return Ok(array);
    };
    // Narthex represents slot zero with null keys. Unconditional Arrow GC would
    // drop that slot and copy even a fully referenced dictionary on every scan.
    let values = dict.values();
    let slots = values.len() - values.null_count();
    let prune = slots > rows.saturating_mul(2)
        || values
            .as_any()
            .downcast_ref::<StringArray>()
            .is_some_and(|strings| {
                let payload = strings.value_data().len();
                if payload <= rows.saturating_mul(BYTES_PER_ROW) {
                    return false;
                }
                // Count each referenced slot once, excluding offsets and allocation padding.
                let used = dict.occupancy().set_indices().fold(0usize, |bytes, i| {
                    bytes.saturating_add(strings.value(i).len())
                });
                payload > used.saturating_mul(2)
            });
    if prune {
        let compact = arrow_select::dictionary::garbage_collect_dictionary::<UInt32Type>(dict)
            .context(ComputeArrowSnafu)?;
        return Ok(Arc::new(compact));
    }
    if dict.keys().values().inner().capacity() > rows.saturating_mul(4 * size_of::<u32>()) {
        // A small contiguous slice can still pin all block keys. Keep the shared values.
        let compact = DictionaryArray::<UInt32Type>::try_new(
            UInt32Array::from_iter(dict.keys().iter()),
            values.clone(),
        )
        .context(ComputeArrowSnafu)?;
        return Ok(Arc::new(compact));
    }
    Ok(array)
}

/// Omits tags only when every predicate is enforced either on the series index
/// or on sample columns. Conjunctions can be separated; mixed disjunctions
/// retain the ordinary flat adapter.
pub(crate) fn sample_merge_schema(
    context: &StreamContext,
    raw: &mut RawScanPreparation,
) -> Result<Option<SchemaRef>> {
    let metadata = context.input.region_metadata();
    let full = context.input.mapper.input_arrow_schema(false);
    let projection: Vec<_> = full
        .fields()
        .iter()
        .enumerate()
        .filter_map(|(i, field)| {
            let tag = metadata
                .column_by_name(field.name())
                .is_some_and(|column| column.semantic_type == SemanticType::Tag);
            (!tag).then_some(i)
        })
        .collect();
    let schema = Arc::new(full.project(&projection).context(ComputeArrowSnafu)?);
    let mut predicates = Vec::new();
    if let Some(predicate) = context.input.predicate_group().predicate() {
        for expr in predicate.exprs().iter().flat_map(split_conjunction) {
            let columns = expr.column_refs();
            if columns.iter().all(|column| {
                metadata
                    .column_by_name(&column.name)
                    .is_some_and(|column| column.semantic_type == SemanticType::Tag)
            }) {
                // prepare() applies this complete expression to every series-index batch.
                continue;
            }
            if !columns
                .iter()
                .all(|column| schema.index_of(&column.name).is_ok())
            {
                return Ok(None);
            }
            predicates.push(
                Predicate::to_physical_expr(expr, &schema).map_err(|e| invalid(e.to_string()))?,
            );
        }
    }
    let fields = raw
        .fields
        .iter()
        .map(|(index, data_type)| {
            projection
                .iter()
                .position(|old| old == index)
                .map(|index| (index, data_type.clone()))
                .ok_or_else(|| invalid("sample merge is missing a selected field"))
        })
        .collect::<Result<Vec<_>>>()?;
    raw.fields = fields;
    raw.predicates = predicates;
    Ok(Some(schema))
}

/// Converts the half-open scan window into the file's timestamp unit. A missing
/// conversion or a cast requires rechecking visibility after adapting the batch.
fn sample_bounds(
    schema: &Schema,
    context: &StreamContext,
) -> Result<(Option<i64>, Option<i64>, bool)> {
    let metadata = context.input.region_metadata();
    let name = &metadata.time_index_column().column_schema.name;
    let field = schema
        .field_with_name(name)
        .map_err(|err| invalid(err.to_string()))?;
    let DataType::Timestamp(unit, _) = field.data_type() else {
        return Err(invalid(format!(
            "sample time index {name} must be a timestamp"
        )));
    };
    let unit = common_time::timestamp::TimeUnit::from(unit);
    let bounds = context.input.time_range.as_ref();
    let start = bounds
        .and_then(|r| *r.start())
        .and_then(|t| t.convert_to_ceil(unit))
        .map(|t| t.value());
    let end = bounds
        .and_then(|r| *r.end())
        .and_then(|t| t.convert_to_ceil(unit))
        .map(|t| t.value());
    let exact = unit == metadata.time_index_type().unit()
        && bounds.is_none_or(|range| {
            (range.start().is_none() || start.is_some()) && (range.end().is_none() || end.is_some())
        });
    Ok((start, end, exact))
}

/// Compaction reads all sample IDs directly. Series files have an independent
/// lifetime and are unnecessary for the sparse flat merge.
pub(crate) async fn compact_samples(
    context: &Arc<StreamContext>,
    ranges: &[PartitionRange],
    metrics: &PartitionMetrics,
    pool: Arc<dyn MemoryPool>,
) -> Result<BoxedRecordBatchStream> {
    let metadata = context.input.region_metadata();
    let schema = context.input.mapper.input_arrow_schema(true);
    let mut sources = Vec::<BoxedRecordBatchStream>::new();
    for index in narthex::file_indices(context, ranges)? {
        let file = &context.input.files[index];
        let partition = narthex_partition_filter(
            metadata.partition_expr.as_deref(),
            file.meta_ref().partition_expr.as_deref(),
        )?
        .map(|rule| SamplePartitionFilter::try_new(&rule, metadata))
        .transpose()?;
        let reader = narthex::open_samples(context, file, None).await?;
        let input = reader.schema();
        let (start, end, exact) = sample_bounds(&input, context)?;
        let mut batches = reader.read(SamplesReadRequest {
            projection: sample_projection(&input, context),
            page_batches: reader.supports_page_batches() && partition.is_none(),
            selection: SampleSelection::AllIds,
            memory_pool: Some(pool.clone()),
            start,
            end,
            ..Default::default()
        })?;
        let context = context.clone();
        let schema = schema.clone();
        sources.push(Box::pin(async_stream::try_stream! {
            while let Some(batch) = batches.try_next().await? {
                let flat = match batch {
                    SamplesBatch::Page(batch) => page_to_flat(batch, &schema, None)?,
                    SamplesBatch::Metric { batch, id } => {
                        let flat = sample_to_flat(batch, id, None, &context, &schema)?;
                        match &partition {
                            Some(filter) => filter.filter(flat, id, None)?,
                            None => flat,
                        }
                    }
                    SamplesBatch::Series { .. } => Err(invalid("expected sample IDs during compaction"))?,
                };
                let flat = filter_visibility(flat, &context, exact)?;
                if flat.num_rows() > 0 {
                    yield flat;
                }
            }
        }));
    }
    // Sparse compaction omits tag columns, so fields start at column zero.
    SeqScan::merge_flat_sources(
        context,
        sources,
        Some(metrics),
        FlatDedupMode::Default,
        schema,
        0,
    )
    .await
}

/// Tagged pages share one dictionary per page. Expanding that dictionary to plain
/// UTF-8 for the output can overflow Arrow string offsets, so pages are only safe
/// when every projected string tag keeps its dictionary encoding.
fn output_keeps_tag_dictionary(context: &StreamContext) -> bool {
    let metadata = context.input.region_metadata();
    context
        .input
        .mapper
        .output_schema()
        .arrow_schema()
        .fields()
        .iter()
        .all(|field| {
            metadata.column_by_name(field.name()).is_none_or(|column| {
                column.semantic_type != SemanticType::Tag
                    || !column.column_schema.data_type.is_string()
                    || matches!(field.data_type(), DataType::Dictionary(_, _))
            })
        })
}

fn page_to_flat(
    batch: RecordBatch,
    schema: &SchemaRef,
    labels: Option<(&[Candidate], &store_api::metadata::RegionMetadata)>,
) -> Result<RecordBatch> {
    let mut resolved: Option<(UInt32Array, Vec<usize>)> = None;
    let mut columns = Vec::with_capacity(schema.fields().len());
    for field in schema.fields() {
        let array = if let Some((candidates, metadata)) = labels
            && let Some(column) = metadata.column_by_name(field.name())
            && column.semantic_type == SemanticType::Tag
        {
            if resolved.is_none() {
                resolved = Some(resolve_page_labels(&batch, candidates)?);
            }
            let (row_keys, entries) = resolved.as_ref().unwrap();
            page_tag_column(row_keys, entries, candidates, column.column_id)?
        } else if let Some(array) = batch.column_by_name(field.name()) {
            array.clone()
        } else if field.is_nullable() {
            datatypes::arrow::array::new_null_array(field.data_type(), batch.num_rows())
        } else {
            return Err(invalid(format!("missing sample column {}", field.name())));
        };
        columns.push(if array.data_type() == field.data_type() {
            array
        } else {
            cast(&array, field.data_type()).context(ComputeArrowSnafu)?
        });
    }
    RecordBatch::try_new(schema.clone(), columns).context(NewRecordBatchSnafu)
}

/// Resolves the page's canonical sparse ID prefixes to candidate ordinals.
fn resolve_page_labels(
    batch: &RecordBatch,
    candidates: &[Candidate],
) -> Result<(UInt32Array, Vec<usize>)> {
    let primary_key = batch
        .column_by_name(PRIMARY_KEY_COLUMN_NAME)
        .ok_or_else(|| invalid(format!("missing sample column {PRIMARY_KEY_COLUMN_NAME}")))?;
    let dictionary = primary_key
        .as_any()
        .downcast_ref::<DictionaryArray<UInt32Type>>()
        .ok_or_else(|| invalid("invalid sample primary key column"))?;
    let row_keys = dictionary.keys();
    if row_keys.null_count() != 0 {
        return Err(invalid("null sample series identity"));
    }
    let key_values = dictionary
        .values()
        .as_any()
        .downcast_ref::<BinaryArray>()
        .ok_or_else(|| invalid("invalid sample primary key dictionary"))?;
    let mut entries = Vec::with_capacity(key_values.len());
    for index in 0..key_values.len() {
        if key_values.is_null(index) {
            return Err(invalid("null sample series identity"));
        }
        let bytes = key_values.value(index);
        let id = series_id(bytes)?;
        if bytes != &encode_metric_prefix(id)[..] {
            return Err(invalid("invalid sample series identity"));
        }
        let ordinal = candidates
            .binary_search_by(|candidate| candidate.key.cmp(&id))
            .map_err(|_| invalid("sample contains an unselected series"))?;
        entries.push(ordinal);
    }
    if row_keys
        .values()
        .iter()
        .any(|&key| key as usize >= entries.len())
    {
        return Err(invalid("invalid sample series identity"));
    }
    Ok((row_keys.clone(), entries))
}

fn page_tag_column(
    row_keys: &UInt32Array,
    entries: &[usize],
    candidates: &[Candidate],
    column_id: u32,
) -> Result<ArrayRef> {
    if column_id == ReservedColumnId::table_id() {
        return Ok(Arc::new(UInt32Array::from_iter_values(
            row_keys
                .values()
                .iter()
                .map(|&key| candidates[entries[key as usize]].key.table_id),
        )));
    }
    if column_id == ReservedColumnId::tsid() {
        return Ok(Arc::new(UInt64Array::from_iter_values(
            row_keys
                .values()
                .iter()
                .map(|&key| candidates[entries[key as usize]].key.tsid),
        )));
    }
    let entry_tags = entries
        .iter()
        .map(|&ordinal| candidates[ordinal].tags.get(&column_id).map(String::as_str))
        .collect::<Vec<_>>();
    tag_page_array(&entry_tags, row_keys)
}

fn tag_page_array(entry_tags: &[Option<&str>], row_keys: &UInt32Array) -> Result<ArrayRef> {
    // Dictionary values share one i32 offset buffer; the builder panics if it overflows.
    let bytes = entry_tags
        .iter()
        .flatten()
        .fold(0_usize, |bytes, tag| bytes.saturating_add(tag.len()));
    if bytes > i32::MAX as usize {
        return Err(invalid("sample tag values exceed i32::MAX bytes"));
    }
    let mut builder = StringDictionaryBuilder::<UInt32Type>::new();
    for run in row_keys.values().chunk_by(|a, b| a == b) {
        builder.append_options(entry_tags[run[0] as usize], run.len());
    }
    Ok(Arc::new(builder.finish()))
}

/// Materializes a tag column that holds one value for the whole block: one dictionary value and an
/// all-zero key array.
///
/// A missing value must be a null key, not a valid key pointing at a null entry, or the row would
/// not report null.
fn constant_tag_array(value: Option<&str>, rows: usize, data_type: &DataType) -> Result<ArrayRef> {
    if let DataType::Dictionary(key, dictionary_value) = data_type
        && matches!(key.as_ref(), DataType::UInt32)
        && matches!(dictionary_value.as_ref(), DataType::Utf8)
    {
        let Some(value) = value else {
            // A valid key 0 pointing at a null entry would not report `is_null`.
            return Ok(datatypes::arrow::array::new_null_array(data_type, rows));
        };
        return Ok(Arc::new(
            DictionaryArray::<UInt32Type>::try_new(
                UInt32Array::from_value(0, rows),
                Arc::new(StringArray::from(vec![value])),
            )
            .context(ComputeArrowSnafu)?,
        ));
    }
    Ok(Arc::new(StringArray::from(vec![value; rows])))
}

/// `tags` is `None` when the caller did not read them, which fails for a `schema` that has tags.
fn sample_to_flat(
    batch: RecordBatch,
    key: MetricSeriesId,
    tags: Option<&HashMap<u32, String>>,
    context: &StreamContext,
    schema: &SchemaRef,
) -> Result<RecordBatch> {
    let schema = schema.clone();
    let metadata = context.input.region_metadata();
    let mut arrays = Vec::<ArrayRef>::new();
    for field in schema.fields() {
        let array: ArrayRef = match field.name().as_str() {
            "__primary_key" => {
                let prefix = encode_metric_prefix(key);
                Arc::new(
                    DictionaryArray::<UInt32Type>::try_new(
                        UInt32Array::from_value(0, batch.num_rows()),
                        Arc::new(BinaryArray::from_iter_values([prefix])),
                    )
                    .context(ComputeArrowSnafu)?,
                )
            }
            "__sequence" | "__op_type" => batch
                .column_by_name(field.name())
                .ok_or_else(|| invalid("missing sample internal column"))?
                .clone(),
            name => {
                let column = metadata
                    .column_by_name(name)
                    .ok_or_else(|| invalid("unknown flat column"))?;
                if column.semantic_type == SemanticType::Tag {
                    if column.column_id == ReservedColumnId::table_id() {
                        Arc::new(UInt32Array::from(vec![key.table_id; batch.num_rows()]))
                    } else if column.column_id == ReservedColumnId::tsid() {
                        Arc::new(UInt64Array::from(vec![key.tsid; batch.num_rows()]))
                    } else {
                        let value = tags
                            .ok_or_else(|| invalid("missing series tag"))?
                            .get(&column.column_id)
                            .map(String::as_str);
                        constant_tag_array(value, batch.num_rows(), field.data_type())?
                    }
                } else {
                    match batch.column_by_name(name) {
                        Some(array) => array.clone(),
                        None if field.is_nullable() => datatypes::arrow::array::new_null_array(
                            field.data_type(),
                            batch.num_rows(),
                        ),
                        None => return Err(invalid("missing non-null sample field")),
                    }
                }
            }
        };
        arrays.push(if array.data_type() == field.data_type() {
            array
        } else {
            cast(&array, field.data_type()).context(ComputeArrowSnafu)?
        });
    }
    RecordBatch::try_new(schema, arrays).context(NewRecordBatchSnafu)
}

fn filter_visibility(
    batch: RecordBatch,
    context: &StreamContext,
    time_range_applied: bool,
) -> Result<RecordBatch> {
    let time_range = if time_range_applied {
        None
    } else {
        context.input.time_range.as_ref()
    };
    let sequence_column = batch
        .column_by_name(SEQUENCE_COLUMN_NAME)
        .ok_or_else(|| invalid("missing sequence column __sequence"))?;
    let sequence = sequence_column
        .as_any()
        .downcast_ref::<UInt64Array>()
        .ok_or_else(|| invalid("sequence column __sequence must be UInt64"))?;
    let metadata = context.input.region_metadata();
    let timestamp = &metadata.time_index_column().column_schema;
    let time_column = batch
        .column_by_name(&timestamp.name)
        .ok_or_else(|| invalid(format!("missing time index column {}", timestamp.name)))?;
    let unit = metadata.time_index_type().unit();
    let (time, actual_unit) = datatypes::timestamp::timestamp_array_to_primitive(time_column)
        .ok_or_else(|| {
            invalid(format!(
                "time index column {} must be a timestamp",
                timestamp.name
            ))
        })?;
    if common_time::timestamp::TimeUnit::from(actual_unit) != unit {
        return Err(invalid(format!(
            "time index column {} has unit {actual_unit:?}, expected {unit:?}",
            timestamp.name
        )));
    }
    // Bounds are computed from the actual arrays: sample metadata does not expose
    // sequence bounds here, and format-reader timestamps need not be sorted.
    if sequence.null_count() == 0 && time.null_count() == 0 {
        let needs_sequence_max = context.input.snapshot_sequence.is_some()
            || matches!(
                context.input.sequence_range,
                Some(SequenceRange::LtEq { .. } | SequenceRange::GtLtEq { .. })
            );
        let sequence_max = needs_sequence_max.then(|| max(sequence)).flatten();
        let snapshot_visible = context
            .input
            .snapshot_sequence
            .is_none_or(|bound| sequence_max.is_some_and(|value| value <= bound));
        let range_visible = context
            .input
            .sequence_range
            .is_none_or(|range| match range {
                SequenceRange::Gt { min: bound } => {
                    min(sequence).is_some_and(|value| value > bound)
                }
                SequenceRange::LtEq { max: bound } => {
                    sequence_max.is_some_and(|value| value <= bound)
                }
                SequenceRange::GtLtEq {
                    min: lower,
                    max: upper,
                } => {
                    sequence_max.is_some_and(|value| value <= upper)
                        && min(sequence).is_some_and(|value| value > lower)
                }
            });
        let time_visible = time_range.is_none_or(|range| {
            min(&time).zip(max(&time)).is_some_and(|(lower, upper)| {
                range.contains(&common_time::Timestamp::new(lower, unit))
                    && range.contains(&common_time::Timestamp::new(upper, unit))
            })
        });
        if snapshot_visible && range_visible && time_visible {
            return Ok(batch);
        }
    }
    let sequence_filter = context
        .input
        .sequence_range
        .map(|range| range.filter(sequence_column))
        .transpose()
        .context(ComputeArrowSnafu)?;
    let filter = BooleanArray::from(
        (0..batch.num_rows())
            .map(|i| {
                !sequence.is_null(i)
                    && !time.is_null(i)
                    && context
                        .input
                        .snapshot_sequence
                        .is_none_or(|max| sequence.value(i) <= max)
                    && sequence_filter
                        .as_ref()
                        .is_none_or(|filter| filter.value(i))
                    && time_range.is_none_or(|range| {
                        range.contains(&common_time::Timestamp::new(time.value(i), unit))
                    })
            })
            .collect::<Vec<_>>(),
    );
    filter_record_batch(&batch, &filter).context(ComputeArrowSnafu)
}

/// Read the projected values, time, and visibility columns. The reader supplies
/// numeric series IDs separately and discovery supplies all tag values.
fn sample_projection(
    schema: &datatypes::arrow::datatypes::Schema,
    context: &StreamContext,
) -> Vec<String> {
    let input = context.input.mapper.input_arrow_schema(false);
    schema
        .fields()
        .iter()
        .enumerate()
        .filter(|(index, field)| {
            field.name() != store_api::storage::consts::PRIMARY_KEY_COLUMN_NAME
                && context
                    .input
                    .region_metadata()
                    .column_by_name(field.name())
                    .is_none_or(|column| column.semantic_type != SemanticType::Tag)
                && (*index < 5 || input.index_of(field.name()).is_ok())
        })
        .map(|(_, field)| field.name().clone())
        .collect()
}

/// Returns a partition rule only when metrics rows need filtering for this owner.
fn narthex_partition_filter(
    region_partition: Option<&str>,
    file_partition: Option<&partition::expr::PartitionExpr>,
) -> Result<Option<partition::expr::PartitionExpr>> {
    Ok(region_partition
        .map(|json| {
            partition::expr::PartitionExpr::from_json_str(json)
                .map_err(|error| invalid(error.to_string()))
        })
        .transpose()?
        .flatten()
        .filter(|partition| file_partition != Some(partition)))
}

fn partition_on_tags_only(
    rule: &partition::expr::PartitionExpr,
    metadata: &store_api::metadata::RegionMetadata,
) -> bool {
    let mut columns = HashSet::new();
    rule.collect_column_names(&mut columns);
    columns.iter().all(|name| {
        metadata
            .column_by_name(name)
            .is_some_and(|column| column.semantic_type == SemanticType::Tag)
    })
}

/// A region partition rule that references a column other than a tag, applied to sample rows.
///
/// Files shared after repartition can hold rows of other partitions, so the rule has to drop them
/// row by row; a series may own rows on both sides of the rule.
struct SamplePartitionFilter {
    /// The columns the rule references, typed as the region declares them.
    schema: SchemaRef,
    /// Where each schema field's values come from.
    inputs: Vec<PartitionInput>,
    expr: Arc<dyn datafusion::physical_plan::PhysicalExpr>,
}

enum PartitionInput {
    /// Logical table ID of the series. Repartitioning a metric table may route on it, and the
    /// series index keeps it outside the tag columns.
    TableId,
    Tsid,
    /// A tag column, by column ID, valued from the series.
    Tag(u32),
    /// A column the sample rows carry.
    Sample,
}

impl SamplePartitionFilter {
    fn try_new(
        rule: &partition::expr::PartitionExpr,
        metadata: &store_api::metadata::RegionMetadata,
    ) -> Result<Self> {
        let mut names = HashSet::new();
        rule.collect_column_names(&mut names);
        let mut names = names.into_iter().collect::<Vec<_>>();
        names.sort_unstable();
        let mut fields = Vec::with_capacity(names.len());
        let mut inputs = Vec::with_capacity(names.len());
        for name in names {
            let column = metadata
                .column_by_name(&name)
                .ok_or_else(|| invalid(format!("unknown partition column {name}")))?;
            fields.push(datatypes::arrow::datatypes::Field::new(
                name,
                datatypes::data_type::DataType::as_arrow_type(&column.column_schema.data_type),
                true,
            ));
            inputs.push(if column.column_id == ReservedColumnId::table_id() {
                PartitionInput::TableId
            } else if column.column_id == ReservedColumnId::tsid() {
                PartitionInput::Tsid
            } else if column.semantic_type == SemanticType::Tag {
                PartitionInput::Tag(column.column_id)
            } else {
                PartitionInput::Sample
            });
        }
        let schema = Arc::new(Schema::new(fields));
        let expr = rule
            .try_as_physical_expr(&schema)
            .map_err(|error| invalid(error.to_string()))?;
        Ok(Self {
            schema,
            inputs,
            expr,
        })
    }

    fn tag_ids(&self) -> impl Iterator<Item = u32> + '_ {
        self.inputs.iter().filter_map(|input| match input {
            PartitionInput::Tag(column_id) => Some(*column_id),
            _ => None,
        })
    }

    /// Keeps the rows of `flat`, all of one series, that the rule assigns to this region. `tags` is
    /// `None` when the caller did not read them, which fails for a rule over tags.
    fn filter(
        &self,
        flat: RecordBatch,
        key: MetricSeriesId,
        tags: Option<&HashMap<u32, String>>,
    ) -> Result<RecordBatch> {
        let rows = flat.num_rows();
        let columns = self
            .schema
            .fields()
            .iter()
            .zip(&self.inputs)
            .map(|(field, input)| match input {
                PartitionInput::TableId => {
                    Ok(Arc::new(UInt32Array::from(vec![key.table_id; rows])) as ArrayRef)
                }
                PartitionInput::Tsid => {
                    Ok(Arc::new(UInt64Array::from(vec![key.tsid; rows])) as ArrayRef)
                }
                PartitionInput::Tag(column_id) => {
                    let value = tags
                        .ok_or_else(|| invalid("missing partition tag"))?
                        .get(column_id)
                        .map(String::as_str);
                    Ok(Arc::new(StringArray::from(vec![value; rows])) as ArrayRef)
                }
                PartitionInput::Sample => {
                    let array = flat
                        .column_by_name(field.name())
                        .ok_or_else(|| invalid("missing partition column in samples"))?;
                    if array.data_type() == field.data_type() {
                        Ok(array.clone())
                    } else {
                        cast(array, field.data_type()).context(ComputeArrowSnafu)
                    }
                }
            })
            .collect::<Result<Vec<_>>>()?;
        let columns = RecordBatch::try_new_with_options(
            self.schema.clone(),
            columns,
            &datatypes::arrow::record_batch::RecordBatchOptions::new().with_row_count(Some(rows)),
        )
        .context(NewRecordBatchSnafu)?;
        let mask = self
            .expr
            .evaluate(&columns)
            .and_then(|value| value.into_array(rows))
            .map_err(|error| invalid(error.to_string()))?;
        let mask = mask
            .as_any()
            .downcast_ref::<BooleanArray>()
            .ok_or_else(|| invalid("partition rule must evaluate to booleans"))?;
        filter_record_batch(&flat, mask).context(ComputeArrowSnafu)
    }
}

/// Flush completed work even when a limit drops the stream before EOF.
struct OutputMetrics {
    partition: PartitionMetrics,
    local: ScannerMetrics,
    eof: bool,
}

impl Drop for OutputMetrics {
    fn drop(&mut self) {
        self.partition.finish_prepared_output(&self.local, self.eof);
    }
}

fn measure_output<T: Send + 'static, E: Send + 'static, S>(
    open: impl Future<Output = std::result::Result<S, E>> + Send + 'static,
    partition: PartitionMetrics,
    rows: fn(&T) -> usize,
) -> BoxStream<'static, std::result::Result<T, E>>
where
    S: futures::Stream<Item = std::result::Result<T, E>> + Send + Unpin + 'static,
{
    partition.start_prepared_output();
    let metrics = OutputMetrics {
        partition,
        local: ScannerMetrics::default(),
        eof: false,
    };
    Box::pin(async_stream::stream! {
        let mut metrics = metrics;
        metrics.partition.on_first_poll();
        // Opening a batch reader can wait for another partition's discovery.
        // The initializer records that work once for both batch and raw scans.
        let mut stream = match open.await {
            Ok(stream) => stream,
            Err(error) => {
                drop(metrics);
                yield Err(error);
                return;
            }
        };
        loop {
            let item = {
                let _timer = columnar_timer(&mut metrics.local.scan_cost);
                stream.next().await
            };
            match item {
                Some(Ok(batch)) => {
                    metrics.local.num_batches += 1;
                    metrics.local.num_rows += rows(&batch);
                    let _timer = columnar_timer(&mut metrics.local.yield_cost);
                    yield Ok(batch);
                }
                Some(Err(error)) => {
                    drop(metrics);
                    yield Err(error);
                    return;
                }
                None => {
                    metrics.eof = true;
                    return;
                }
            }
        }
    })
}

/// Shares narthex discovery across partitions and assigns disjoint exact-series ranges.
pub(crate) fn scan_batches(
    preparation: Arc<Preparation>,
    context: Arc<StreamContext>,
    ranges: Vec<PartitionRange>,
    partition: usize,
    partitions: usize,
    metrics: PartitionMetrics,
    scan_pool: Arc<dyn MemoryPool>,
) -> crate::read::stream::ScanBatchStream {
    let partition_metrics = metrics.clone();
    let open = async move {
        let source = preparation
            .prepare_batches(context, ranges, metrics, scan_pool)
            .await?;
        let n = source.num_series() as u128;
        let start = (n * partition as u128 / partitions as u128) as usize;
        let end = (n * (partition + 1) as u128 / partitions as u128) as usize;
        source.read_batches(start..end)
    };
    measure_output(open, partition_metrics, RecordBatch::num_rows)
        .map_ok(ScanBatch::RecordBatch)
        .boxed()
}
