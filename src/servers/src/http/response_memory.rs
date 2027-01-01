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

//! Bounds the memory of the HTTP query responses being built.
//!
//! The HTTP protocol materializes a whole result before sending its first byte: the record
//! batches, then one JSON value per cell, then the serialized body. None of it is covered by the
//! scan or query memory limits, and it is several times larger than the batches themselves.
//!
//! [`ResponseMemoryLimiter`] is a pool shared by all the responses. Each batch is charged for the
//! *estimated* memory of its share of the response as soon as it is collected, so an oversized
//! query fails while it is still producing batches, before the expensive conversion starts. The
//! charge is returned once the response is serialized; bodies already serialized and waiting for
//! a slow client are not covered. Neither are Prometheus remote read, whose result is collected by
//! the frontend, Prometheus exemplar queries, which reserve their batches in the query memory pool,
//! and the `EXPLAIN ANALYZE` stream.
//!
//! The per-request account travels in a task local set by [`response_memory_middleware`]: every
//! response format has its own collection code, called from many handlers.

use std::sync::Mutex;

use axum::extract::{Request, State};
use axum::middleware::Next;
use axum::response::Response;
use common_base::readable_size::ReadableSize;
use common_memory_manager::{MemoryGuard, MemoryManager, MemoryMetrics, PermitGranularity};
use common_recordbatch::error::{ExceedMemoryLimitSnafu, Result};
use common_recordbatch::{RecordBatch, RecordBatches, SendableRecordBatchStream};
use datatypes::arrow::array::{Array, AsArray};
use datatypes::arrow::datatypes::DataType;
use futures::TryStreamExt;
use serde_json::Value;

use crate::http::HttpRecordsOutput;
use crate::metrics::{
    HTTP_RESPONSE_MEMORY_IN_USE, HTTP_RESPONSE_MEMORY_LIMIT, HTTP_RESPONSE_MEMORY_REJECTED,
};

tokio::task_local! {
    static ACCOUNT: ResponseMemoryAccount;
}

#[derive(Clone, Copy)]
struct ResponseMemoryMetrics;

impl MemoryMetrics for ResponseMemoryMetrics {
    fn set_limit(&self, bytes: i64) {
        HTTP_RESPONSE_MEMORY_LIMIT.set(bytes);
    }

    fn set_in_use(&self, bytes: i64) {
        HTTP_RESPONSE_MEMORY_IN_USE.set(bytes);
    }

    fn inc_exhausted(&self, _: &str) {
        HTTP_RESPONSE_MEMORY_REJECTED.inc();
    }
}

/// Memory pool shared by all the HTTP query responses. Clones share the pool.
#[derive(Clone)]
pub(crate) struct ResponseMemoryLimiter {
    manager: MemoryManager<ResponseMemoryMetrics>,
}

impl Default for ResponseMemoryLimiter {
    fn default() -> Self {
        Self::new(ReadableSize(0))
    }
}

impl ResponseMemoryLimiter {
    /// Creates a pool of `limit` bytes. Zero means unlimited.
    pub(crate) fn new(limit: ReadableSize) -> Self {
        Self {
            manager: MemoryManager::with_granularity(
                limit.as_bytes(),
                PermitGranularity::Kilobyte,
                ResponseMemoryMetrics,
            ),
        }
    }

    /// Returns `None` without a limit, so that nothing is estimated.
    fn open_account(&self) -> Option<ResponseMemoryAccount> {
        if self.manager.limit_bytes() == 0 {
            return None;
        }
        // Reserving zero bytes never fails.
        self.manager
            .try_acquire(0)
            .map(|guard| ResponseMemoryAccount {
                manager: self.manager.clone(),
                guard: Mutex::new(guard),
            })
    }
}

/// What a single request has charged to the pool. Dropping it returns the memory.
struct ResponseMemoryAccount {
    manager: MemoryManager<ResponseMemoryMetrics>,
    guard: Mutex<MemoryGuard<ResponseMemoryMetrics>>,
}

impl ResponseMemoryAccount {
    fn charge(&self, bytes: usize) -> Result<()> {
        let mut guard = self.guard.lock().unwrap();
        if guard.try_acquire_additional(bytes as u64) {
            return Ok(());
        }

        let msg = format!(
            "the HTTP response is too large: {} more requested, {} used by this response, \
             {} by all of them, http.response_memory_limit: {}",
            ReadableSize(bytes as u64),
            ReadableSize(guard.granted_bytes()),
            ReadableSize(self.manager.used_bytes()),
            ReadableSize(self.manager.limit_bytes()),
        );
        ExceedMemoryLimitSnafu { msg }.fail()
    }
}

/// Opens the account of the request and closes it when its response is serialized.
pub(crate) async fn response_memory_middleware(
    State(limiter): State<ResponseMemoryLimiter>,
    req: Request,
    next: Next,
) -> Response {
    match limiter.open_account() {
        Some(account) => ACCOUNT.scope(account, next.run(req)).await,
        None => next.run(req).await,
    }
}

/// Charges to the current request, if it has an account.
fn charge(bytes: impl FnOnce() -> usize) -> Result<()> {
    ACCOUNT
        .try_with(|account| account.charge(bytes()))
        .unwrap_or(Ok(()))
}

/// Charges a batch that will be turned into rows of JSON values.
pub(crate) fn charge_rows(batch: &RecordBatch) -> Result<()> {
    charge(|| rows_memory_size(batch))
}

/// Charges a batch that will be written in the Arrow IPC format. The body is a growing `Vec`: up
/// to twice its length.
pub(crate) fn charge_arrow(batch: &RecordBatch) -> Result<()> {
    charge(|| batch.logical_slice_memory_size().saturating_mul(2))
}

/// Charges several batches that will be turned into rows of JSON values.
pub(crate) fn charge_batches(batches: &RecordBatches) -> Result<()> {
    batches.iter().try_for_each(charge_rows)
}

/// Charges what the `json` format adds to rows already charged: it moves the values of each row to
/// a map from the name of the column, and repeats the names in the body.
pub(crate) fn charge_objects(records: &HttpRecordsOutput) -> Result<()> {
    charge(|| objects_memory_size(records))
}

/// Charges an estimate made by the caller.
pub(crate) fn charge_bytes(bytes: usize) -> Result<()> {
    charge(|| bytes)
}

/// Collects a stream whose batches will be turned into rows of JSON values.
pub(crate) async fn collect(mut stream: SendableRecordBatchStream) -> Result<Vec<RecordBatch>> {
    let mut batches = Vec::new();
    while let Some(batch) = stream.try_next().await? {
        charge_rows(&batch)?;
        batches.push(batch);
    }
    Ok(batches)
}

/// Like [`collect`], into [`RecordBatches`].
pub(crate) async fn collect_batches(stream: SendableRecordBatchStream) -> Result<RecordBatches> {
    let schema = stream.schema();
    RecordBatches::try_new(schema, collect(stream).await?)
}

/// A cell, whatever its type: the JSON value, and up to 20 characters in a body buffer that grows
/// by doubling.
const CELL_SIZE: usize = size_of::<Value>() + 2 * 20;

/// A byte of a binary cell, `VECTOR` included: a JSON number of its own, and up to 3 digits and a
/// comma in the body buffer.
const BINARY_BYTE_SIZE: usize = size_of::<Value>() + 2 * 4;

/// Entries of the smallest map of a JSON object.
const OBJECT_CAPACITY: usize = 11;

/// The smallest map of a JSON object: a B-tree node, always with room for all its entries.
const OBJECT_SIZE: usize = OBJECT_CAPACITY * (size_of::<String>() + size_of::<Value>());

/// Estimates the memory of the rows and the serialized body a batch becomes.
fn rows_memory_size(batch: &RecordBatch) -> usize {
    let row_size = size_of::<Vec<Value>>() + batch.num_columns() * CELL_SIZE;
    let is_json = |i: usize| batch.schema.column_schemas()[i].data_type.is_json();

    batch
        .df_record_batch()
        .columns()
        .iter()
        .enumerate()
        .map(|(i, column)| variable_memory_size(column.as_ref(), is_json(i)))
        .fold(
            batch.num_rows().saturating_mul(row_size),
            usize::saturating_add,
        )
}

/// Estimates the memory of one map per row, and of the column names in it and in the body.
fn objects_memory_size(records: &HttpRecordsOutput) -> usize {
    let maps = records.num_cols().div_ceil(OBJECT_CAPACITY);
    let names: usize = records
        .schema()
        .column_schemas
        .iter()
        .map(|column| 3 * column.name.len())
        .sum();
    let row_size = size_of::<Value>() + maps * OBJECT_SIZE + names;
    records.num_rows().saturating_mul(row_size)
}

/// What the cells of a column take beyond [`CELL_SIZE`].
fn variable_memory_size(array: &dyn Array, is_json: bool) -> usize {
    if is_json || array.data_type().is_nested() {
        // Unknown shape: every value may be an object, and every byte a one-digit number.
        return array.len().saturating_mul(OBJECT_SIZE).saturating_add(
            array
                .to_data()
                .get_slice_memory_size()
                .unwrap_or_else(|_| array.get_buffer_memory_size())
                .saturating_mul(CELL_SIZE / 4),
        );
    }

    match array.data_type() {
        DataType::Binary | DataType::LargeBinary | DataType::BinaryView => {
            text_len(array).saturating_mul(BINARY_BYTE_SIZE)
        }
        // A text lives in its value and in the body.
        _ => text_len(array).saturating_mul(3),
    }
}

/// Total bytes of the values of a text or binary array, repeated as many times as they appear.
fn text_len(array: &dyn Array) -> usize {
    match array.data_type() {
        DataType::Utf8 => offsets_len(array.as_string::<i32>().value_offsets()),
        DataType::LargeUtf8 => offsets_len(array.as_string::<i64>().value_offsets()),
        DataType::Binary => offsets_len(array.as_binary::<i32>().value_offsets()),
        DataType::LargeBinary => offsets_len(array.as_binary::<i64>().value_offsets()),
        DataType::Utf8View => array.as_string_view().lengths().map(|n| n as usize).sum(),
        DataType::BinaryView => array.as_binary_view().lengths().map(|n| n as usize).sum(),
        DataType::Dictionary(_, _) => {
            let dictionary = array.as_any_dictionary();
            let values = dictionary.values();
            if values.is_empty() {
                return 0;
            }
            // Only the values in use: a batch of one row may bring a dictionary of thousands.
            dictionary
                .normalized_keys()
                .into_iter()
                .map(|key| text_len(values.slice(key, 1).as_ref()))
                .fold(0, usize::saturating_add)
        }

        _ => 0,
    }
}

fn offsets_len<T: Copy + TryInto<usize>>(offsets: &[T]) -> usize {
    let at = |offset: Option<&T>| offset.and_then(|n| (*n).try_into().ok()).unwrap_or(0);
    at(offsets.last()).saturating_sub(at(offsets.first()))
}

/// Runs `future` as a request with an account of `limit` bytes. Returns what it charged too.
#[cfg(test)]
pub(crate) async fn with_limit<F: Future>(limit: u64, future: F) -> (F::Output, u64) {
    let account = ResponseMemoryLimiter::new(ReadableSize(limit))
        .open_account()
        .unwrap();
    ACCOUNT
        .scope(account, async {
            let output = future.await;
            let used = ACCOUNT.with(|account| account.guard.lock().unwrap().granted_bytes());
            (output, used)
        })
        .await
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use common_recordbatch::error::Error;
    use common_recordbatch::{DfRecordBatch, RecordBatchStreamWrapper};
    use datatypes::arrow::array::{DictionaryArray, StringArray, UInt32Array};
    use datatypes::arrow::datatypes::UInt32Type;
    use datatypes::prelude::{ConcreteDataType, VectorRef};
    use datatypes::schema::{ColumnSchema, Schema};
    use datatypes::vectors::{BinaryVector, Float64Vector, StringVector};
    use futures::{StreamExt, stream};

    use super::*;

    fn number_batch(rows: usize) -> RecordBatch {
        let schema = Arc::new(Schema::new(vec![ColumnSchema::new(
            "price",
            ConcreteDataType::float64_datatype(),
            false,
        )]));
        let column: VectorRef = Arc::new(Float64Vector::from_vec(vec![0.1; rows]));
        RecordBatch::new(schema, vec![column]).unwrap()
    }

    /// A stream of `count` batches, and how many of them have been pulled.
    fn counted_stream(
        batch: RecordBatch,
        count: usize,
    ) -> (SendableRecordBatchStream, Arc<AtomicUsize>) {
        let pulled = Arc::new(AtomicUsize::new(0));
        let counter = pulled.clone();
        let schema = batch.schema.clone();
        let batches = stream::iter(vec![batch; count]).map(Ok).inspect(move |_| {
            counter.fetch_add(1, Ordering::Relaxed);
        });
        (
            Box::pin(RecordBatchStreamWrapper::new(schema, batches)),
            pulled,
        )
    }

    #[tokio::test]
    async fn test_oversized_response_fails_early_and_returns_its_memory() {
        let batch = number_batch(1024);
        let limit = rows_memory_size(&batch) * 7 / 2;
        let limiter = ResponseMemoryLimiter::new(ReadableSize(limit as u64));

        let (stream, pulled) = counted_stream(batch.clone(), 100);
        let result = ACCOUNT
            .scope(limiter.open_account().unwrap(), collect(stream))
            .await;
        assert!(matches!(result, Err(Error::ExceedMemoryLimit { .. })));
        assert_eq!(4, pulled.load(Ordering::Relaxed));
        assert_eq!(0, limiter.manager.used_bytes());

        // The next one still fits.
        let (stream, _) = counted_stream(batch, 3);
        let result = ACCOUNT
            .scope(limiter.open_account().unwrap(), collect(stream))
            .await;
        assert_eq!(3, result.unwrap().len());
    }

    #[tokio::test]
    async fn test_responses_share_the_limit() {
        let batch = number_batch(1024);
        let limiter =
            ResponseMemoryLimiter::new(ReadableSize(rows_memory_size(&batch) as u64 * 3 / 2));

        let first = limiter.open_account().unwrap();
        first.charge(rows_memory_size(&batch)).unwrap();
        let second = limiter.open_account().unwrap();
        assert!(second.charge(rows_memory_size(&batch)).is_err());
        drop(first);
        second.charge(rows_memory_size(&batch)).unwrap();
    }

    #[tokio::test]
    async fn test_no_limit() {
        // Outside of a request.
        let (stream, _) = counted_stream(number_batch(1024), 10);
        assert_eq!(10, collect(stream).await.unwrap().len());

        // No account, so nothing is estimated.
        assert!(ResponseMemoryLimiter::default().open_account().is_none());
    }

    #[test]
    fn test_text_is_counted_as_many_times_as_it_appears() {
        let texts = StringArray::from(vec!["ab", "cdefg", "hij"]);
        assert_eq!(10, text_len(&texts));
        assert_eq!(8, text_len(&texts.slice(1, 2)));

        let keys = UInt32Array::from(vec![Some(1), Some(1), None, Some(0)]);
        let dictionary = DictionaryArray::<UInt32Type>::new(keys, Arc::new(texts));
        // A null key may point to any value.
        let len = text_len(&dictionary);
        assert!((12..=17).contains(&len), "{len}");
        assert_eq!(5, text_len(&dictionary.slice(1, 1)));
    }

    #[test]
    fn test_json_objects_are_one_map_per_row() {
        let batch = number_batch(100);
        let records = HttpRecordsOutput::try_new(batch.schema.clone(), vec![batch]).unwrap();
        let objects = objects_memory_size(&records);
        assert!(
            (100 * OBJECT_SIZE..100 * 2 * OBJECT_SIZE).contains(&objects),
            "{objects}"
        );

        // The text is moved to the map, not copied.
        let schema = Arc::new(Schema::new(vec![ColumnSchema::new(
            "price",
            ConcreteDataType::string_datatype(),
            false,
        )]));
        let text = "x".repeat(1000);
        let column: VectorRef = Arc::new(StringVector::from(vec![text.as_str(); 100]));
        let batch = RecordBatch::new(schema.clone(), vec![column]).unwrap();
        let records = HttpRecordsOutput::try_new(schema, vec![batch]).unwrap();
        assert_eq!(objects, objects_memory_size(&records));
    }

    #[test]
    fn test_binary_estimate_covers_the_array_of_numbers() {
        let (rows, dim) = (10, 128);
        for data_type in [
            ConcreteDataType::binary_datatype(),
            ConcreteDataType::vector_datatype(dim as u32),
        ] {
            let schema = Arc::new(Schema::new(vec![ColumnSchema::new(
                "embedding",
                data_type,
                false,
            )]));
            let bytes = vec![200u8; dim * size_of::<f32>()];
            let column: VectorRef = Arc::new(BinaryVector::from(vec![bytes.clone(); rows]));
            let batch = DfRecordBatch::try_new(
                schema.arrow_schema().clone(),
                vec![column.to_arrow_array()],
            )
            .unwrap();
            let batch = RecordBatch::from_df_record_batch(schema.clone(), batch);
            let estimate = rows_memory_size(&batch);

            let records = HttpRecordsOutput::try_new(schema, vec![batch]).unwrap();
            assert_eq!(bytes.len(), records.rows()[0][0].as_array().unwrap().len());
            let values = rows * bytes.len() * size_of::<Value>();
            let body = serde_json::to_vec(records.rows()).unwrap().len();
            assert!(estimate >= values + body, "{estimate} < {values} + {body}");
            assert!(
                estimate <= (values + 2 * body) * 11 / 10,
                "{estimate} is too much for {values} + {body}"
            );
        }
    }

    #[test]
    fn test_rows_estimate_covers_the_values() {
        let schema = Arc::new(Schema::new(vec![ColumnSchema::new(
            "name",
            ConcreteDataType::string_datatype(),
            false,
        )]));
        let text = "x".repeat(1000);
        let column: VectorRef = Arc::new(StringVector::from(vec![text.as_str(); 10]));
        let batch = RecordBatch::new(schema, vec![column]).unwrap();
        // The value, and a body buffer with room for twice its length.
        assert!(rows_memory_size(&batch) >= 10 * 3 * 1000);

        let batch = number_batch(100);
        assert_eq!(
            100 * (size_of::<Vec<Value>>() + CELL_SIZE),
            rows_memory_size(&batch)
        );
    }
}
