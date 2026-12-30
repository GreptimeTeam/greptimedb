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

pub mod adapter;
pub mod cursor;
pub mod error;
pub mod ext;
pub mod filter;
mod memory;
pub mod recordbatch;
mod shared_dictionary;
pub mod util;

use std::fmt::{self, Write};
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use adapter::RecordBatchMetrics;
use arc_swap::ArcSwapOption;
use common_base::readable_size::ReadableSize;
use common_memory_manager::{MemoryManager, MemoryMetrics, PermitGranularity};
use common_telemetry::tracing::Span;
pub use datafusion_physical_plan::SendableRecordBatchStream as DfSendableRecordBatchStream;
use datatypes::arrow::array::{Array, ArrayRef, AsArray, StringBuilder};
use datatypes::arrow::compute::SortOptions;
use datatypes::arrow::datatypes::{DataType as ArrowDataType, Field};
use datatypes::arrow::error::ArrowError;
pub use datatypes::arrow::record_batch::RecordBatch as DfRecordBatch;
use datatypes::arrow::util::display::{
    ArrayFormatter, ArrayFormatterFactory, DisplayIndex, FormatOptions, FormatResult,
};
use datatypes::arrow::util::pretty::{
    pretty_format_batches_with_options, pretty_format_batches_with_schema,
};
use datatypes::extension::json::is_any_json_extension_type;
use datatypes::prelude::{ConcreteDataType, DataType, VectorRef};
use datatypes::schema::{ColumnSchema, Schema, SchemaRef};
use datatypes::types::{JsonFormat, StructField, StructType, jsonb_to_string};
use error::Result;
use futures::task::{Context, Poll};
use futures::{Stream, TryStreamExt};
pub use recordbatch::RecordBatch;
use snafu::{ResultExt, ensure};

use crate::error::{ArrowComputeSnafu, NewDfRecordBatchSnafu};
pub use crate::memory::QueryMemoryReservation;
use crate::shared_dictionary::SharedDictionaries;

pub trait RecordBatchStream: Stream<Item = Result<RecordBatch>> {
    fn name(&self) -> &str {
        "RecordBatchStream"
    }

    fn schema(&self) -> SchemaRef;

    fn output_ordering(&self) -> Option<&[OrderOption]>;

    fn metrics(&self) -> Option<RecordBatchMetrics>;
}

pub type SendableRecordBatchStream = Pin<Box<dyn RecordBatchStream + Send>>;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OrderOption {
    pub name: String,
    pub options: SortOptions,
}

/// A wrapper that maps a [RecordBatchStream] to a new [RecordBatchStream] by applying a function to each [RecordBatch].
///
/// The mapper function is applied to each [RecordBatch] in the stream.
/// The schema of the new [RecordBatchStream] is the same as the schema of the inner [RecordBatchStream] after applying the schema mapper function.
/// The output ordering of the new [RecordBatchStream] is the same as the output ordering of the inner [RecordBatchStream].
/// The metrics of the new [RecordBatchStream] is the same as the metrics of the inner [RecordBatchStream] if it is not `None`.
pub struct SendableRecordBatchMapper {
    inner: SendableRecordBatchStream,
    /// The mapper function is applied to each [RecordBatch] in the stream.
    /// The original schema and the mapped schema are passed to the mapper function.
    mapper: fn(RecordBatch, &SchemaRef, &SchemaRef) -> Result<RecordBatch>,
    /// The schema of the new [RecordBatchStream] is the same as the schema of the inner [RecordBatchStream] after applying the schema mapper function.
    schema: SchemaRef,
    /// Whether the mapper function is applied to each [RecordBatch] in the stream.
    apply_mapper: bool,
}

/// Maps the json type to string in the batch.
///
/// The json type is mapped to string by converting the json value to string.
/// The batch is updated to have the same number of columns as the original batch,
/// but with the json type mapped to string.
pub fn map_json_type_to_string(
    batch: RecordBatch,
    original_schema: &SchemaRef,
    mapped_schema: &SchemaRef,
) -> Result<RecordBatch> {
    let mut vectors = Vec::with_capacity(original_schema.column_schemas().len());
    for (vector, schema) in batch.columns().iter().zip(original_schema.column_schemas()) {
        if let ConcreteDataType::Json(j) = &schema.data_type {
            if matches!(&j.format, JsonFormat::Jsonb) {
                let mut string_vector_builder = StringBuilder::new();
                let binary_vector = vector.as_binary::<i32>();
                for value in binary_vector.iter() {
                    let Some(value) = value else {
                        string_vector_builder.append_null();
                        continue;
                    };
                    let string_value =
                        jsonb_to_string(value).with_context(|_| error::CastVectorSnafu {
                            from_type: schema.data_type.clone(),
                            to_type: ConcreteDataType::string_datatype(),
                        })?;
                    string_vector_builder.append_value(string_value);
                }

                let string_vector = string_vector_builder.finish();
                vectors.push(Arc::new(string_vector) as ArrayRef);
            } else {
                vectors.push(vector.clone());
            }
        } else {
            vectors.push(vector.clone());
        }
    }

    let record_batch = datatypes::arrow::record_batch::RecordBatch::try_new(
        mapped_schema.arrow_schema().clone(),
        vectors,
    )
    .context(NewDfRecordBatchSnafu)?;
    Ok(RecordBatch::from_df_record_batch(
        mapped_schema.clone(),
        record_batch,
    ))
}

/// Maps the json type to string in the schema.
///
/// The json type is mapped to string by converting the json value to string.
/// The schema is updated to have the same number of columns as the original schema,
/// but with the json type mapped to string.
///
/// Returns the new schema and whether the schema needs to be mapped to string.
pub fn map_json_type_to_string_schema(schema: SchemaRef) -> (SchemaRef, bool) {
    let mut new_columns = Vec::with_capacity(schema.column_schemas().len());
    let mut apply_mapper = false;
    for column in schema.column_schemas() {
        if matches!(column.data_type, ConcreteDataType::Json(_)) {
            new_columns.push(ColumnSchema::new(
                column.name.clone(),
                ConcreteDataType::string_datatype(),
                column.is_nullable(),
            ));
            apply_mapper = true;
        } else {
            new_columns.push(column.clone());
        }
    }
    (Arc::new(Schema::new(new_columns)), apply_mapper)
}

/// Replaces dictionary types with their value types, including dictionaries nested in lists and
/// structs.
pub fn map_dictionary_to_values_data_type(data_type: &ConcreteDataType) -> ConcreteDataType {
    match data_type {
        ConcreteDataType::Dictionary(dictionary) => {
            map_dictionary_to_values_data_type(dictionary.value_type())
        }
        ConcreteDataType::List(list) => ConcreteDataType::list_datatype(Arc::new(
            map_dictionary_to_values_data_type(list.item_type()),
        )),
        ConcreteDataType::Struct(struct_type) => {
            let fields = struct_type
                .fields()
                .iter()
                .map(|field| {
                    StructField::new(
                        field.name(),
                        map_dictionary_to_values_data_type(field.data_type()),
                        field.is_nullable(),
                    )
                })
                .collect();
            ConcreteDataType::struct_datatype(StructType::new(Arc::new(fields)))
        }
        _ => data_type.clone(),
    }
}

/// Maps dictionary columns in a schema to their value types.
pub fn map_dictionary_to_values_schema(schema: SchemaRef) -> (SchemaRef, bool) {
    let mut apply_mapper = false;
    let columns: Vec<_> = schema
        .column_schemas()
        .iter()
        .map(|column| {
            let data_type = map_dictionary_to_values_data_type(&column.data_type);
            apply_mapper |= data_type != column.data_type;
            let mut column = column.clone();
            column.data_type = data_type;
            column
        })
        .collect();

    if !apply_mapper {
        return (schema, false);
    }

    // Query projections may contain duplicate column names, which SchemaBuilder rejects. Preserve
    // the existing Arrow fields and only replace their data types so field and schema metadata are
    // retained as well.
    let fields = schema
        .arrow_schema()
        .fields()
        .iter()
        .zip(schema.column_schemas())
        .zip(&columns)
        .map(|((field, original), column)| {
            if original.data_type == column.data_type {
                field.clone()
            } else {
                Arc::new(
                    field
                        .as_ref()
                        .clone()
                        .with_data_type(column.data_type.as_arrow_type()),
                )
            }
        })
        .collect::<Vec<_>>();
    let arrow_schema =
        datatypes::arrow::datatypes::Schema::new(fields).with_metadata(schema.metadata().clone());
    (
        Arc::new(Schema::try_from(Arc::new(arrow_schema)).unwrap()),
        true,
    )
}

/// Expands dictionary arrays to their value arrays according to `mapped_schema`.
pub fn map_dictionary_to_values(
    batch: RecordBatch,
    original_schema: &SchemaRef,
    mapped_schema: &SchemaRef,
) -> Result<RecordBatch> {
    let arrays = batch
        .columns()
        .iter()
        .zip(original_schema.column_schemas())
        .zip(mapped_schema.column_schemas())
        .map(|((array, original), mapped)| {
            if original.data_type == mapped.data_type {
                Ok(array.clone())
            } else {
                datatypes::arrow::compute::cast(array, &mapped.data_type.as_arrow_type())
                    .context(ArrowComputeSnafu)
            }
        })
        .collect::<Result<Vec<_>>>()?;

    let record_batch = DfRecordBatch::try_new(mapped_schema.arrow_schema().clone(), arrays)
        .context(NewDfRecordBatchSnafu)?;
    Ok(RecordBatch::from_df_record_batch(
        mapped_schema.clone(),
        record_batch,
    ))
}

impl SendableRecordBatchMapper {
    /// Creates a new [SendableRecordBatchMapper] with the given inner [RecordBatchStream], mapper function, and schema mapper function.
    pub fn new(
        inner: SendableRecordBatchStream,
        mapper: fn(RecordBatch, &SchemaRef, &SchemaRef) -> Result<RecordBatch>,
        schema_mapper: fn(SchemaRef) -> (SchemaRef, bool),
    ) -> Self {
        let (mapped_schema, apply_mapper) = schema_mapper(inner.schema());
        Self {
            inner,
            mapper,
            schema: mapped_schema,
            apply_mapper,
        }
    }
}

impl RecordBatchStream for SendableRecordBatchMapper {
    fn name(&self) -> &str {
        "SendableRecordBatchMapper"
    }

    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }

    fn output_ordering(&self) -> Option<&[OrderOption]> {
        self.inner.output_ordering()
    }

    fn metrics(&self) -> Option<RecordBatchMetrics> {
        self.inner.metrics()
    }
}

impl Stream for SendableRecordBatchMapper {
    type Item = Result<RecordBatch>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        if self.apply_mapper {
            Pin::new(&mut self.inner).poll_next(cx).map(|opt| {
                opt.map(|result| {
                    result
                        .and_then(|batch| (self.mapper)(batch, &self.inner.schema(), &self.schema))
                })
            })
        } else {
            Pin::new(&mut self.inner).poll_next(cx)
        }
    }
}

/// EmptyRecordBatchStream can be used to create a RecordBatchStream
/// that will produce no results
pub struct EmptyRecordBatchStream {
    /// Schema wrapped by Arc
    schema: SchemaRef,
}

impl EmptyRecordBatchStream {
    /// Create an empty RecordBatchStream
    pub fn new(schema: SchemaRef) -> Self {
        Self { schema }
    }
}

impl RecordBatchStream for EmptyRecordBatchStream {
    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }

    fn output_ordering(&self) -> Option<&[OrderOption]> {
        None
    }

    fn metrics(&self) -> Option<RecordBatchMetrics> {
        None
    }
}

impl Stream for EmptyRecordBatchStream {
    type Item = Result<RecordBatch>;

    fn poll_next(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        Poll::Ready(None)
    }
}

#[derive(Debug, PartialEq)]
pub struct RecordBatches {
    schema: SchemaRef,
    batches: Vec<RecordBatch>,
}

impl RecordBatches {
    pub fn try_from_columns<I: IntoIterator<Item = VectorRef>>(
        schema: SchemaRef,
        columns: I,
    ) -> Result<Self> {
        let batches = vec![RecordBatch::new(schema.clone(), columns)?];
        Ok(Self { schema, batches })
    }

    pub async fn try_collect(stream: SendableRecordBatchStream) -> Result<Self> {
        let schema = stream.schema();
        let batches = stream.try_collect::<Vec<_>>().await?;
        Ok(Self { schema, batches })
    }

    #[inline]
    pub fn empty() -> Self {
        Self {
            schema: Arc::new(Schema::new(vec![])),
            batches: vec![],
        }
    }

    pub fn iter(&self) -> impl Iterator<Item = &RecordBatch> {
        self.batches.iter()
    }

    pub fn pretty_print(&self) -> Result<String> {
        let df_batches = &self
            .iter()
            .map(|x| x.df_record_batch().clone())
            .collect::<Vec<_>>();
        let result: String = if df_batches.is_empty() {
            pretty_format_batches_with_schema(self.schema.arrow_schema().clone(), df_batches)
                .context(error::FormatSnafu)?
                .to_string()
        } else {
            let options =
                FormatOptions::default().with_formatter_factory(Some(&BinaryFormatterFactory));
            pretty_format_batches_with_options(df_batches, &options)
                .context(error::FormatSnafu)?
                .to_string()
        };

        Ok(result)
    }

    pub fn try_new(schema: SchemaRef, batches: Vec<RecordBatch>) -> Result<Self> {
        for batch in &batches {
            ensure!(
                batch.schema == schema,
                error::CreateRecordBatchesSnafu {
                    reason: format!(
                        "expect RecordBatch schema equals {:?}, actual: {:?}",
                        schema, batch.schema
                    )
                }
            )
        }
        Ok(Self { schema, batches })
    }

    pub fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }

    pub fn take(self) -> Vec<RecordBatch> {
        self.batches
    }

    pub fn as_stream(&self) -> SendableRecordBatchStream {
        Box::pin(SimpleRecordBatchStream {
            inner: RecordBatches {
                schema: self.schema(),
                batches: self.batches.clone(),
            },
            index: 0,
        })
    }
}

#[derive(Debug)]
struct BinaryFormatterFactory;

impl ArrayFormatterFactory for BinaryFormatterFactory {
    fn create_array_formatter<'a>(
        &self,
        array: &'a dyn Array,
        options: &FormatOptions<'a>,
        field: Option<&'a Field>,
    ) -> std::result::Result<Option<ArrayFormatter<'a>>, ArrowError> {
        if !array.data_type().is_binary() {
            return Ok(None);
        }

        Ok(Some(ArrayFormatter::new(
            Box::new(BinaryFormatter {
                array,
                is_json: field.is_some_and(is_any_json_extension_type),
                default: ArrayFormatter::try_new(array, options)?,
                null: options.null(),
            }),
            options.safe(),
        )))
    }
}

struct BinaryFormatter<'a> {
    array: &'a dyn Array,
    is_json: bool,
    default: ArrayFormatter<'a>,
    null: &'a str,
}

impl DisplayIndex for BinaryFormatter<'_> {
    fn write(&self, idx: usize, f: &mut dyn Write) -> FormatResult {
        if !self.is_json {
            self.default.value(idx).write(f)?;
            return Ok(());
        }

        if self.array.is_null(idx) {
            write!(f, "{}", self.null)?;
        } else {
            let bytes = match self.array.data_type() {
                ArrowDataType::Binary => self.array.as_binary::<i32>().value(idx),
                ArrowDataType::LargeBinary => self.array.as_binary::<i64>().value(idx),
                ArrowDataType::BinaryView => self.array.as_binary_view().value(idx),
                _ => return Ok(self.default.value(idx).write(f)?),
            };
            let value =
                jsonb_to_string(bytes).map_err(|e| ArrowError::ExternalError(Box::new(e)))?;
            write!(f, "{value}")?;
        }
        Ok(())
    }
}

impl IntoIterator for RecordBatches {
    type Item = RecordBatch;
    type IntoIter = std::vec::IntoIter<Self::Item>;

    fn into_iter(self) -> Self::IntoIter {
        self.batches.into_iter()
    }
}

pub struct SimpleRecordBatchStream {
    inner: RecordBatches,
    index: usize,
}

impl RecordBatchStream for SimpleRecordBatchStream {
    fn schema(&self) -> SchemaRef {
        self.inner.schema()
    }

    fn output_ordering(&self) -> Option<&[OrderOption]> {
        None
    }

    fn metrics(&self) -> Option<RecordBatchMetrics> {
        None
    }
}

impl Stream for SimpleRecordBatchStream {
    type Item = Result<RecordBatch>;

    fn poll_next(mut self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        Poll::Ready(if self.index < self.inner.batches.len() {
            let batch = self.inner.batches[self.index].clone();
            self.index += 1;
            Some(Ok(batch))
        } else {
            None
        })
    }
}

/// Adapt a [Stream] of [RecordBatch] to a [RecordBatchStream].
pub struct RecordBatchStreamWrapper<S> {
    pub schema: SchemaRef,
    pub stream: S,
    pub output_ordering: Option<Vec<OrderOption>>,
    pub metrics: Arc<ArcSwapOption<RecordBatchMetrics>>,
    pub span: Span,
}

impl<S> RecordBatchStreamWrapper<S> {
    /// Creates a [RecordBatchStreamWrapper] without output ordering requirement.
    pub fn new(schema: SchemaRef, stream: S) -> RecordBatchStreamWrapper<S> {
        RecordBatchStreamWrapper {
            schema,
            stream,
            output_ordering: None,
            metrics: Default::default(),
            span: Span::current(),
        }
    }
}

impl<S: Stream<Item = Result<RecordBatch>> + Unpin> RecordBatchStream
    for RecordBatchStreamWrapper<S>
{
    fn name(&self) -> &str {
        "RecordBatchStreamWrapper"
    }

    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }

    fn output_ordering(&self) -> Option<&[OrderOption]> {
        self.output_ordering.as_deref()
    }

    fn metrics(&self) -> Option<RecordBatchMetrics> {
        self.metrics.load().as_ref().map(|s| s.as_ref().clone())
    }
}

impl<S: Stream<Item = Result<RecordBatch>> + Unpin> Stream for RecordBatchStreamWrapper<S> {
    type Item = Result<RecordBatch>;

    fn poll_next(mut self: Pin<&mut Self>, ctx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let _entered = self.span.clone().entered();
        Pin::new(&mut self.stream).poll_next(ctx)
    }
}

/// Memory tracker for RecordBatch streams and reader reservations. Clone to share
/// the same limit across queries. Limited accounting rounds up to KB; unlimited
/// accounting is byte-exact. Exhaustion fails immediately. DataFusion operators use
/// the separate query runtime pool.
#[derive(Clone)]
pub struct QueryMemoryTracker {
    manager: MemoryManager<CallbackMemoryMetrics>,
    metrics: CallbackMemoryMetrics,
    /// Share of the limit for optional work, kept apart so it never takes memory
    /// that required reservations need. `None` admits no optional work.
    optional: Option<MemoryManager<CallbackMemoryMetrics>>,
}

impl fmt::Debug for QueryMemoryTracker {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("QueryMemoryTracker")
            .field("current", &self.current())
            .field("limit", &self.limit())
            .field("on_update", &self.metrics.has_on_update())
            .field("on_exhausted", &self.metrics.has_on_exhausted())
            .field("on_rejected", &self.metrics.has_on_rejected())
            .finish()
    }
}

impl QueryMemoryTracker {
    /// Create a builder for a query memory tracker.
    pub fn builder(limit: usize) -> QueryMemoryTrackerBuilder {
        QueryMemoryTrackerBuilder {
            limit,
            optional_percent: 0,
            on_update: None,
            on_exhausted: None,
            on_reject: None,
        }
    }

    /// Account for the output of a scan that can also yield non-Arrow data.
    pub fn new_stream_tracker(&self) -> StreamMemoryTracker {
        StreamMemoryTracker {
            tracker: self.clone(),
            guard: QueryMemoryReservation {
                // A zero-byte acquisition always succeeds; this manager is never closed.
                inner: self.manager.try_acquire(0).unwrap(),
            },
            tracked_bytes: 0,
        }
    }
    /// Get the current memory usage in bytes.
    pub fn current(&self) -> usize {
        self.manager.used_bytes() as usize
    }

    /// Returns the memory limit in bytes, or zero when unlimited.
    pub fn limit(&self) -> usize {
        self.manager.limit_bytes() as usize
    }

    /// Reserves bytes until the returned guard is dropped, failing immediately if
    /// the shared budget cannot accommodate the reservation.
    pub fn reserve(&self, bytes: usize) -> Result<QueryMemoryReservation> {
        let mut tracker = self.new_stream_tracker();
        tracker.track(bytes)?;
        Ok(tracker.guard)
    }

    /// Reserves `bytes` from the share of the limit set aside for optional work.
    /// Returns `None`, without counting a rejection, when that share is used up.
    pub fn try_reserve_optional(&self, bytes: usize) -> Option<QueryMemoryReservation> {
        let inner = self.optional.as_ref()?.probe(bytes as u64)?;
        Some(QueryMemoryReservation { inner })
    }

    /// Bytes reserved for optional work.
    pub fn optional_current(&self) -> usize {
        self.optional
            .as_ref()
            .map_or(0, |optional| optional.used_bytes() as usize)
    }

    fn reject_error(
        &self,
        current: usize,
        additional: usize,
        stream_tracked: usize,
    ) -> error::Error {
        let limit = self.limit();
        let msg = format!(
            "{} requested, {} used globally ({}%), {} used by this stream, hard limit: {}",
            ReadableSize(additional as u64),
            ReadableSize(current as u64),
            current.saturating_mul(100).checked_div(limit).unwrap_or(0),
            ReadableSize(stream_tracked as u64),
            ReadableSize(limit as u64)
        );
        error::ExceedMemoryLimitSnafu { msg }.build()
    }

    fn inc_rejected(&self) {
        self.metrics.inc_rejected();
    }
}

/// Builder for constructing a [`QueryMemoryTracker`] with optional callbacks.
pub struct QueryMemoryTrackerBuilder {
    limit: usize,
    optional_percent: usize,
    on_update: Option<UpdateCallback>,
    on_exhausted: Option<UnitCallback>,
    on_reject: Option<RejectCallback>,
}

impl QueryMemoryTrackerBuilder {
    /// Set a callback to be called whenever the usage changes successfully.
    /// The callback receives the new total usage of required and optional
    /// reservations in bytes.
    ///
    /// # Note
    /// The callback is called after both successful `track()` and stream drop.
    /// Usage is byte-exact in unlimited mode; otherwise it is 1KB-aligned.
    pub fn on_update<F>(mut self, on_update: F) -> Self
    where
        F: Fn(usize) + Send + Sync + 'static,
    {
        self.on_update = Some(Arc::new(on_update));
        self
    }

    /// Set a callback to be called when memory is unavailable for immediate acquisition.
    ///
    /// # Note
    /// This is called when the non-blocking allocation fast path fails.
    /// It is never called when `limit == 0` (unlimited mode).
    pub fn on_exhausted<F>(mut self, on_exhausted: F) -> Self
    where
        F: Fn() + Send + Sync + 'static,
    {
        self.on_exhausted = Some(Arc::new(on_exhausted));
        self
    }

    /// Set a callback to be called when the request ultimately fails due to memory pressure.
    pub fn on_reject<F>(mut self, on_reject: F) -> Self
    where
        F: Fn() + Send + Sync + 'static,
    {
        self.on_reject = Some(Arc::new(on_reject));
        self
    }

    /// Sets aside `percent` of a nonzero limit for [`QueryMemoryTracker::try_reserve_optional`];
    /// required reservations get the rest. Without a limit, both are unlimited.
    ///
    /// # Panics
    /// Panics if `percent` is 100 or more, which would leave required reservations a
    /// zero limit, and zero means unlimited.
    pub fn optional_percent(mut self, percent: usize) -> Self {
        assert!(
            percent < 100,
            "optional share must leave room for required work"
        );
        self.optional_percent = percent;
        self
    }

    /// Build a [`QueryMemoryTracker`] from this builder.
    pub fn build(self) -> QueryMemoryTracker {
        let metrics = CallbackMemoryMetrics::new(self.on_update, self.on_exhausted, self.on_reject);
        let optional_limit = self.limit / 100 * self.optional_percent
            + self.limit % 100 * self.optional_percent / 100;
        let manager = MemoryManager::with_granularity(
            (self.limit - optional_limit) as u64,
            PermitGranularity::Kilobyte,
            metrics.clone(),
        );
        // A zero limit is unlimited, for the manager and for optional work.
        let optional = (self.limit == 0 || optional_limit > 0).then(|| {
            MemoryManager::with_granularity(
                optional_limit as u64,
                PermitGranularity::Kilobyte,
                metrics.for_optional(),
            )
        });

        QueryMemoryTracker {
            manager,
            metrics,
            optional,
        }
    }
}

/// Accumulates scan output bytes until the stream is dropped.
pub struct StreamMemoryTracker {
    tracker: QueryMemoryTracker,
    guard: QueryMemoryReservation,
    tracked_bytes: usize,
}

impl StreamMemoryTracker {
    /// Charge the next item to the stream and record quota rejections.
    pub fn track(&mut self, bytes: usize) -> Result<()> {
        self.try_track(bytes).inspect_err(|_| self.inc_rejected())
    }

    fn inc_rejected(&self) {
        self.tracker.inc_rejected();
    }

    fn try_track(&mut self, additional: usize) -> Result<()> {
        if self.guard.try_acquire_additional(additional as u64) {
            self.tracked_bytes = self.tracked_bytes.saturating_add(additional);
            Ok(())
        } else {
            Err(self.reject_error(additional))
        }
    }

    fn reject_error(&self, additional: usize) -> error::Error {
        let current = self.tracker.current();
        self.tracker
            .reject_error(current, additional, self.tracked_bytes)
    }
}

#[derive(Clone)]
struct CallbackMemoryMetrics {
    inner: Arc<CallbackMemoryMetricsInner>,
    /// Whether this reports the optional pool, which reports usage but not exhaustion.
    optional: bool,
}

type UpdateCallback = Arc<dyn Fn(usize) + Send + Sync>;
type UnitCallback = Arc<dyn Fn() + Send + Sync>;
type RejectCallback = UnitCallback;

struct CallbackMemoryMetricsInner {
    on_update: Option<UpdateCallback>,
    on_exhausted: Option<UnitCallback>,
    on_reject: Option<RejectCallback>,
    /// Usage of the required and the optional pool.
    in_use: [AtomicUsize; 2],
}

impl CallbackMemoryMetrics {
    fn new(
        on_update: Option<UpdateCallback>,
        on_exhausted: Option<UnitCallback>,
        on_reject: Option<RejectCallback>,
    ) -> Self {
        Self {
            inner: Arc::new(CallbackMemoryMetricsInner {
                on_update,
                on_exhausted,
                on_reject,
                in_use: Default::default(),
            }),
            optional: false,
        }
    }

    fn for_optional(&self) -> Self {
        Self {
            inner: self.inner.clone(),
            optional: true,
        }
    }

    fn has_on_update(&self) -> bool {
        self.inner.on_update.is_some()
    }

    fn has_on_exhausted(&self) -> bool {
        self.inner.on_exhausted.is_some()
    }

    fn has_on_rejected(&self) -> bool {
        self.inner.on_reject.is_some()
    }

    fn inc_rejected(&self) {
        if let Some(callback) = &self.inner.on_reject {
            callback();
        }
    }
}

impl MemoryMetrics for CallbackMemoryMetrics {
    fn set_limit(&self, _: i64) {}

    fn set_in_use(&self, bytes: i64) {
        let in_use = &self.inner.in_use;
        in_use[self.optional as usize].store(bytes.max(0) as usize, Ordering::Relaxed);
        if let Some(callback) = &self.inner.on_update {
            callback(in_use[0].load(Ordering::Relaxed) + in_use[1].load(Ordering::Relaxed));
        }
    }

    fn inc_exhausted(&self, _: &str) {
        if !self.optional
            && let Some(callback) = &self.inner.on_exhausted
        {
            callback();
        }
    }
}

/// A wrapper stream that tracks memory usage of RecordBatches.
pub struct MemoryTrackedStream {
    inner: SendableRecordBatchStream,
    tracker: StreamMemoryTracker,
    dictionaries: SharedDictionaries,
}

impl MemoryTrackedStream {
    pub fn new(inner: SendableRecordBatchStream, tracker: QueryMemoryTracker) -> Self {
        Self {
            inner,
            tracker: tracker.new_stream_tracker(),
            dictionaries: SharedDictionaries::default(),
        }
    }

    fn track_batch(&mut self, batch: RecordBatch) -> Result<RecordBatch> {
        self.tracker
            .track(self.dictionaries.logical_slice_memory_size(&batch))?;
        Ok(batch)
    }
}

impl Stream for MemoryTrackedStream {
    type Item = Result<RecordBatch>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        match Pin::new(&mut self.inner).poll_next(cx) {
            Poll::Ready(Some(Ok(batch))) => Poll::Ready(Some(self.track_batch(batch))),
            Poll::Ready(Some(Err(error))) => Poll::Ready(Some(Err(error))),
            Poll::Ready(None) => Poll::Ready(None),
            Poll::Pending => Poll::Pending,
        }
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        self.inner.size_hint()
    }
}

impl RecordBatchStream for MemoryTrackedStream {
    fn schema(&self) -> SchemaRef {
        self.inner.schema()
    }

    fn output_ordering(&self) -> Option<&[OrderOption]> {
        self.inner.output_ordering()
    }

    fn metrics(&self) -> Option<RecordBatchMetrics> {
        self.inner.metrics()
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use common_memory_manager::PermitGranularity;
    use datatypes::arrow::array::{
        DictionaryArray, Int32Array, ListArray, StringArray, UInt32Array,
    };
    use datatypes::arrow::buffer::OffsetBuffer;
    use datatypes::arrow::datatypes::{
        DataType as ArrowDataType, Field, Int32Type, Schema as ArrowSchema,
    };
    use datatypes::prelude::{ConcreteDataType, VectorRef};
    use datatypes::schema::{ColumnSchema, Schema};
    use datatypes::vectors::{BooleanVector, Int32Vector, StringVector};
    use futures::StreamExt;

    use super::*;

    fn large_string_batch(bytes: usize) -> RecordBatch {
        let schema = Arc::new(Schema::new(vec![ColumnSchema::new(
            "payload",
            ConcreteDataType::string_datatype(),
            false,
        )]));
        let payload = "x".repeat(bytes);
        let vector: VectorRef = Arc::new(StringVector::from(vec![payload]));
        RecordBatch::new(schema, vec![vector]).unwrap()
    }

    fn aligned_tracked_bytes(bytes: usize) -> usize {
        PermitGranularity::Kilobyte
            .permits_to_bytes(PermitGranularity::Kilobyte.bytes_to_permits(bytes as u64))
            as usize
    }

    #[test]
    fn test_reader_reservation_rejects_and_releases_capacity() {
        let tracker = QueryMemoryTracker::builder(2048).build();
        let first = tracker.reserve(1025).unwrap();
        assert_eq!(2048, tracker.current());
        assert!(tracker.reserve(1).is_err());
        assert_eq!(2048, tracker.current());
        drop(first);
        assert_eq!(0, tracker.current());

        assert!(tracker.reserve(2049).is_err());
        assert_eq!(0, tracker.current());
        let guard = tracker.reserve(2048).unwrap();
        assert_eq!(2048, tracker.current());
        drop(guard);
        assert_eq!(0, tracker.current());
    }

    #[tokio::test]
    async fn test_reader_and_batch_reservations_share_scan_budget() {
        let batch = large_string_batch(512);
        let batch_bytes = aligned_tracked_bytes(batch.logical_slice_memory_size());
        let tracker = QueryMemoryTracker::builder(batch_bytes + 1024).build();
        let reader = tracker.reserve(1).unwrap();
        let mut stream = MemoryTrackedStream::new(
            RecordBatches::try_new(batch.schema.clone(), vec![batch.clone(), batch])
                .unwrap()
                .as_stream(),
            tracker.clone(),
        );
        stream.next().await.unwrap().unwrap();
        assert_eq!(tracker.limit(), tracker.current());
        assert!(tracker.reserve(1).is_err());
        assert!(stream.next().await.unwrap().is_err());
        drop(reader);
        assert_eq!(batch_bytes, tracker.current());
        drop(stream);
        assert_eq!(0, tracker.current());
        let unlimited = QueryMemoryTracker::builder(0).build();
        let guard = unlimited.reserve(17).unwrap();
        assert_eq!(17, unlimited.current());
        drop(guard);
        assert_eq!(0, unlimited.current());
    }

    #[tokio::test]
    async fn test_memory_tracked_stream_charges_logical_slice_size() {
        let schema = Arc::new(Schema::new(vec![ColumnSchema::new(
            "payload",
            ConcreteDataType::string_datatype(),
            false,
        )]));
        let payloads: Vec<_> = (0..1024)
            .map(|value| format!("payload-{value:04}"))
            .collect();
        let batch = RecordBatch::new(schema, vec![Arc::new(StringVector::from(payloads)) as _])
            .unwrap()
            .slice(512, 1)
            .unwrap();
        let expected_bytes = aligned_tracked_bytes(batch.logical_slice_memory_size());
        assert!(expected_bytes < aligned_tracked_bytes(batch.buffer_memory_size()));
        let tracker = QueryMemoryTracker::builder(MB).build();
        let mut stream = MemoryTrackedStream::new(
            RecordBatches::try_new(batch.schema.clone(), vec![batch])
                .unwrap()
                .as_stream(),
            tracker.clone(),
        );

        stream.next().await.unwrap().unwrap();

        assert_eq!(tracker.current(), expected_bytes);
    }

    #[test]
    fn test_recordbatches_try_from_columns() {
        let schema = Arc::new(Schema::new(vec![ColumnSchema::new(
            "a",
            ConcreteDataType::int32_datatype(),
            false,
        )]));
        let result = RecordBatches::try_from_columns(
            schema.clone(),
            vec![Arc::new(StringVector::from(vec!["hello", "world"])) as _],
        );
        assert!(result.is_err());

        let v: VectorRef = Arc::new(Int32Vector::from_slice([1, 2]));
        let expected = vec![RecordBatch::new(schema.clone(), vec![v.clone()]).unwrap()];
        let r = RecordBatches::try_from_columns(schema, vec![v]).unwrap();
        assert_eq!(r.take(), expected);
    }

    #[tokio::test]
    async fn test_recordbatches_pretty_print_empty_batches_preserves_schema() {
        let schema = Arc::new(Schema::new(vec![
            ColumnSchema::new("unit", ConcreteDataType::string_datatype(), false),
            ColumnSchema::new(
                "ts",
                ConcreteDataType::timestamp_millisecond_datatype(),
                false,
            ),
            ColumnSchema::new(
                "lhs.degrees(val) + rhs.radians(val)",
                ConcreteDataType::float64_datatype(),
                false,
            ),
        ]));
        let batches =
            RecordBatches::try_collect(Box::pin(EmptyRecordBatchStream::new(schema.clone())))
                .await
                .unwrap();

        assert_eq!(schema, batches.schema());
        let expected = "\
+------+----+-------------------------------------+
| unit | ts | lhs.degrees(val) + rhs.radians(val) |
+------+----+-------------------------------------+
+------+----+-------------------------------------+";
        assert_eq!(expected, batches.pretty_print().unwrap());
    }

    #[test]
    fn test_recordbatches_try_new() {
        let column_a = ColumnSchema::new("a", ConcreteDataType::int32_datatype(), false);
        let column_b = ColumnSchema::new("b", ConcreteDataType::string_datatype(), false);
        let column_c = ColumnSchema::new("c", ConcreteDataType::boolean_datatype(), false);

        let va: VectorRef = Arc::new(Int32Vector::from_slice([1, 2]));
        let vb: VectorRef = Arc::new(StringVector::from(vec!["hello", "world"]));
        let vc: VectorRef = Arc::new(BooleanVector::from(vec![true, false]));

        let schema1 = Arc::new(Schema::new(vec![column_a.clone(), column_b]));
        let batch1 = RecordBatch::new(schema1.clone(), vec![va.clone(), vb]).unwrap();

        let schema2 = Arc::new(Schema::new(vec![column_a, column_c]));
        let batch2 = RecordBatch::new(schema2.clone(), vec![va, vc]).unwrap();

        let result = RecordBatches::try_new(schema1.clone(), vec![batch1.clone(), batch2]);
        assert!(result.is_err());
        assert_eq!(
            result.unwrap_err().to_string(),
            format!(
                "Failed to create RecordBatches, reason: expect RecordBatch schema equals {schema1:?}, actual: {schema2:?}",
            )
        );

        let batches = RecordBatches::try_new(schema1.clone(), vec![batch1.clone()]).unwrap();
        let expected = "\
+---+-------+
| a | b     |
+---+-------+
| 1 | hello |
| 2 | world |
+---+-------+";
        assert_eq!(batches.pretty_print().unwrap(), expected);

        assert_eq!(schema1, batches.schema());
        assert_eq!(vec![batch1], batches.take());
    }

    #[test]
    fn test_map_dictionary_to_values_recursively() {
        let string_dictionary = ConcreteDataType::dictionary_datatype(
            ConcreteDataType::int32_datatype(),
            ConcreteDataType::string_datatype(),
        );
        let list_dictionary =
            ConcreteDataType::list_datatype(Arc::new(ConcreteDataType::dictionary_datatype(
                ConcreteDataType::uint32_datatype(),
                ConcreteDataType::string_datatype(),
            )));
        let schema = Arc::new(Schema::new(vec![
            ColumnSchema::new("host", string_dictionary, true),
            ColumnSchema::new("tags", list_dictionary, true),
        ]));

        let host = DictionaryArray::<Int32Type>::new(
            Int32Array::from(vec![0, 1]),
            Arc::new(StringArray::from(vec![Some("host-a"), None])),
        );
        let ArrowDataType::List(item_field) = schema.arrow_schema().field(1).data_type().clone()
        else {
            unreachable!()
        };
        let tag_values = DictionaryArray::new(
            UInt32Array::from_iter_values([0, 1, 0]),
            Arc::new(StringArray::from(vec![Some("a"), None])),
        );
        let tags = ListArray::new(
            item_field,
            OffsetBuffer::from_lengths([2, 1]),
            Arc::new(tag_values),
            None,
        );
        let batch = DfRecordBatch::try_new(
            schema.arrow_schema().clone(),
            vec![Arc::new(host), Arc::new(tags)],
        )
        .unwrap();
        let batch = RecordBatch::from_df_record_batch(schema.clone(), batch);

        let (mapped_schema, apply_mapper) = map_dictionary_to_values_schema(schema.clone());
        assert!(apply_mapper);
        assert_eq!(
            &ArrowDataType::Utf8,
            mapped_schema.arrow_schema().field(0).data_type()
        );
        assert_eq!(
            &ArrowDataType::List(Arc::new(
                datatypes::arrow::datatypes::Field::new_list_field(ArrowDataType::Utf8, true,)
            )),
            mapped_schema.arrow_schema().field(1).data_type()
        );

        let mapped = map_dictionary_to_values(batch, &schema, &mapped_schema).unwrap();
        let host = mapped
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!(vec![Some("host-a"), None], host.iter().collect::<Vec<_>>());
        let tags = mapped
            .column(1)
            .as_any()
            .downcast_ref::<ListArray>()
            .unwrap();
        let tag_values = tags
            .values()
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!(
            vec![Some("a"), None, Some("a")],
            tag_values.iter().collect::<Vec<_>>()
        );
    }

    #[test]
    fn test_map_dictionary_to_values_preserves_timestamp_timezone() {
        let dictionary = DictionaryArray::<Int32Type>::new(
            Int32Array::from(vec![Some(0), None]),
            Arc::new(StringArray::from(vec!["a"])),
        );
        let timestamps = datatypes::arrow::array::TimestampSecondArray::from(vec![Some(42), None])
            .with_timezone("Europe/Paris");
        let arrow_schema = Arc::new(ArrowSchema::new(vec![
            Field::new("label", dictionary.data_type().clone(), true),
            Field::new("instant", timestamps.data_type().clone(), true),
        ]));
        let schema = Arc::new(Schema::try_from(arrow_schema.clone()).unwrap());
        let batch = DfRecordBatch::try_new(
            arrow_schema.clone(),
            vec![Arc::new(dictionary), Arc::new(timestamps)],
        )
        .unwrap();
        let batch = RecordBatch::from_df_record_batch(schema.clone(), batch);

        let (mapped_schema, apply_mapper) = map_dictionary_to_values_schema(schema.clone());
        assert!(apply_mapper);
        assert_eq!(arrow_schema.field(1), mapped_schema.arrow_schema().field(1));
        let mapped = map_dictionary_to_values(batch.clone(), &schema, &mapped_schema).unwrap();
        assert_eq!(&ArrowDataType::Utf8, mapped.column(0).data_type());
        assert_eq!(
            &StringArray::from(vec![Some("a"), None]),
            mapped
                .column(0)
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap()
        );
        assert!(Arc::ptr_eq(batch.column(1), mapped.column(1)));
    }

    #[test]
    fn test_map_dictionary_to_values_schema_with_duplicate_columns() {
        let dictionary_type = ArrowDataType::Dictionary(
            Box::new(ArrowDataType::Int32),
            Box::new(ArrowDataType::Utf8),
        );
        let arrow_schema = Arc::new(ArrowSchema::new(vec![
            Field::new("area", dictionary_type.clone(), true),
            Field::new("area", dictionary_type, true),
        ]));
        let schema = Arc::new(Schema::try_from(arrow_schema).unwrap());

        let (mapped_schema, apply_mapper) = map_dictionary_to_values_schema(schema);
        assert!(apply_mapper);
        assert_eq!(2, mapped_schema.num_columns());
        for field in mapped_schema.arrow_schema().fields() {
            assert_eq!("area", field.name());
            assert_eq!(&ArrowDataType::Utf8, field.data_type());
        }
    }

    #[tokio::test]
    async fn test_simple_recordbatch_stream() {
        let column_a = ColumnSchema::new("a", ConcreteDataType::int32_datatype(), false);
        let column_b = ColumnSchema::new("b", ConcreteDataType::string_datatype(), false);
        let schema = Arc::new(Schema::new(vec![column_a, column_b]));

        let va1: VectorRef = Arc::new(Int32Vector::from_slice([1, 2]));
        let vb1: VectorRef = Arc::new(StringVector::from(vec!["a", "b"]));
        let batch1 = RecordBatch::new(schema.clone(), vec![va1, vb1]).unwrap();

        let va2: VectorRef = Arc::new(Int32Vector::from_slice([3, 4, 5]));
        let vb2: VectorRef = Arc::new(StringVector::from(vec!["c", "d", "e"]));
        let batch2 = RecordBatch::new(schema.clone(), vec![va2, vb2]).unwrap();

        let recordbatches =
            RecordBatches::try_new(schema.clone(), vec![batch1.clone(), batch2.clone()]).unwrap();
        let stream = recordbatches.as_stream();
        let collected = util::collect(stream).await.unwrap();
        assert_eq!(collected.len(), 2);
        assert_eq!(collected[0], batch1);
        assert_eq!(collected[1], batch2);
    }

    const MB: usize = 1024 * 1024;

    #[test]
    fn test_query_memory_tracker_basic() {
        let tracker = Arc::new(QueryMemoryTracker::builder(10 * MB).build());

        let mut stream1 = tracker.new_stream_tracker();
        assert!(stream1.try_track(5 * MB).is_ok());
        assert_eq!(tracker.current(), 5 * MB);

        let mut stream2 = tracker.new_stream_tracker();
        assert!(stream2.try_track(4 * MB).is_ok());
        assert_eq!(tracker.current(), 9 * MB);

        drop(stream1);
        drop(stream2);
        assert_eq!(tracker.current(), 0);
    }

    #[test]
    fn test_query_memory_tracker_shared_global_limit() {
        let tracker = Arc::new(QueryMemoryTracker::builder(10 * MB).build());
        let mut stream1 = tracker.new_stream_tracker();
        let mut stream2 = tracker.new_stream_tracker();

        assert!(stream1.try_track(3 * MB).is_ok());
        assert_eq!(tracker.current(), 3 * MB);
        assert!(stream2.try_track(6 * MB).is_ok());
        assert_eq!(tracker.current(), 9 * MB);

        let err = stream2.try_track(2 * MB).unwrap_err();
        let err_msg = err.to_string();
        assert!(err_msg.contains("6.0MiB used by this stream"));
        assert!(err_msg.contains("9.0MiB used globally (90%)"));
        assert!(err_msg.contains("hard limit: 10.0MiB"));
        assert_eq!(tracker.current(), 9 * MB);

        drop(stream1);
        assert_eq!(tracker.current(), 6 * MB);
        drop(stream2);
        assert_eq!(tracker.current(), 0);
    }

    #[test]
    fn test_query_memory_tracker_hard_limit() {
        let tracker = Arc::new(QueryMemoryTracker::builder(10 * MB).build());
        let mut stream = tracker.new_stream_tracker();

        assert!(stream.try_track(9 * MB).is_ok());
        assert_eq!(tracker.current(), 9 * MB);

        assert!(stream.try_track(2 * MB).is_err());
        assert_eq!(tracker.current(), 9 * MB);

        assert!(stream.try_track(MB).is_ok());
        assert_eq!(tracker.current(), 10 * MB);

        assert!(stream.try_track(MB).is_err());
        assert_eq!(tracker.current(), 10 * MB);

        drop(stream);
        assert_eq!(tracker.current(), 0);
    }

    #[test]
    fn test_query_memory_tracker_unlimited() {
        let tracker = Arc::new(QueryMemoryTracker::builder(0).build());
        let mut stream = tracker.new_stream_tracker();

        assert!(stream.try_track(10 * MB).is_ok());
        assert_eq!(tracker.current(), 10 * MB);
        drop(stream);
        assert_eq!(tracker.current(), 0);
    }

    #[test]
    fn test_query_memory_tracker_rounds_to_kilobytes() {
        let tracker = Arc::new(QueryMemoryTracker::builder(10 * MB).build());
        let mut stream = tracker.new_stream_tracker();

        assert!(stream.try_track(1_537).is_ok());
        assert_eq!(tracker.current(), 2 * 1024);

        drop(stream);
        assert_eq!(tracker.current(), 0);
    }

    #[tokio::test]
    async fn test_memory_tracked_stream_rejects_immediately() {
        let exhausted = Arc::new(AtomicUsize::new(0));
        let rejected = Arc::new(AtomicUsize::new(0));
        let exhausted_counter = exhausted.clone();
        let rejected_counter = rejected.clone();
        let tracker = QueryMemoryTracker::builder(MB)
            .on_exhausted(move || {
                exhausted_counter.fetch_add(1, Ordering::Relaxed);
            })
            .on_reject(move || {
                rejected_counter.fetch_add(1, Ordering::Relaxed);
            })
            .build();
        let batch = large_string_batch(700 * 1024);

        let mut stream1 = MemoryTrackedStream::new(
            RecordBatches::try_new(batch.schema.clone(), vec![batch.clone()])
                .unwrap()
                .as_stream(),
            tracker.clone(),
        );
        let first = stream1.next().await.unwrap().unwrap();
        assert_eq!(first.num_rows(), 1);

        let mut stream2 = MemoryTrackedStream::new(
            RecordBatches::try_new(batch.schema.clone(), vec![batch])
                .unwrap()
                .as_stream(),
            tracker,
        );
        assert!(matches!(
            futures::poll!(stream2.next()),
            Poll::Ready(Some(Err(_)))
        ));
        assert_eq!(exhausted.load(Ordering::Relaxed), 1);
        assert_eq!(rejected.load(Ordering::Relaxed), 1);
    }

    #[test]
    fn test_optional_reservations_use_their_own_share() {
        let rejected = Arc::new(AtomicUsize::new(0));
        let rejected_counter = rejected.clone();
        let usage = Arc::new(AtomicUsize::new(0));
        let usage_gauge = usage.clone();
        let tracker = QueryMemoryTracker::builder(10 * MB)
            .optional_percent(20)
            .on_update(move |bytes| usage_gauge.store(bytes, Ordering::Relaxed))
            .on_reject(move || {
                rejected_counter.fetch_add(1, Ordering::Relaxed);
            })
            .build();
        assert_eq!(tracker.limit(), 8 * MB);

        // Optional work fills its 2 MiB share; required work still gets all 8 MiB.
        // The usage callback reports both pools.
        let optional = tracker.try_reserve_optional(2 * MB).unwrap();
        assert_eq!(usage.load(Ordering::Relaxed), 2 * MB);
        assert!(tracker.try_reserve_optional(1).is_none());
        assert_eq!(rejected.load(Ordering::Relaxed), 0);
        let _required = tracker.reserve(8 * MB).unwrap();
        assert_eq!(usage.load(Ordering::Relaxed), 10 * MB);
        drop(optional);
        assert_eq!(usage.load(Ordering::Relaxed), 8 * MB);

        // Rounding keeps the permit a small reservation was charged.
        let small = tracker.try_reserve_optional(300).unwrap();
        assert_eq!(tracker.optional_current(), 1024);
        drop(small);

        // Without a share, optional work gets nothing under a limit.
        let tracker = QueryMemoryTracker::builder(10 * MB).build();
        assert_eq!(tracker.limit(), 10 * MB);
        assert!(tracker.try_reserve_optional(1).is_none());
    }
}
