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

//! prom supply the prometheus HTTP API Server compliance
use std::cmp::Ordering;
use std::collections::{BTreeMap, HashMap};
use std::hash::BuildHasher;
use std::ops::Range;

use arrow::array::{Array, ArrayRef, AsArray, StructArray};
use arrow::buffer::BooleanBuffer;
use arrow::compute::kernels::cmp::distinct;
use arrow::datatypes::{Float64Type, TimestampMillisecondType};
use arrow_schema::DataType;
use axum::Json;
use axum::http::HeaderValue;
use axum::response::{IntoResponse, Response};
use common_error::ext::ErrorExt;
use common_error::status_code::StatusCode;
use common_query::native_histogram::{
    NativeHistogram, is_native_histogram_value_type, read_histogram,
};
use common_query::prometheus::{format_prometheus_float, is_prometheus_stale_nan};
use common_query::promql_annotations::PromqlAnnotationCollector;
use common_query::{Output, OutputData};
use common_recordbatch::{RecordBatch, RecordBatches, SendableRecordBatchStream};
use datatypes::arrow_array::string_array_value_at_index;
use datatypes::prelude::ConcreteDataType;
use datatypes::schema::Schema;
use futures::TryStreamExt;
use indexmap::map::RawEntryApiV1;
use indexmap::map::raw_entry_v1::RawEntryMut;
use indexmap::{Equivalent, IndexMap};
use itertools::Either;
use promql_parser::label::METRIC_NAME;
use promql_parser::parser::value::ValueType;
use ryu::Buffer;
use serde::{Deserialize, Serialize, Serializer};
use serde_json::Value;
use snafu::{OptionExt, ResultExt};

use crate::error::{
    ArrowSnafu, CollectRecordbatchSnafu, DataFusionSnafu, Result, UnexpectedResultSnafu,
    status_code_to_http_status,
};
use crate::http::header::{GREPTIME_DB_HEADER_METRICS, collect_plan_metrics};
use crate::http::prometheus::{
    PromData, PromNativeHistogram, PromQueryResult, PromSeriesMatrix, PromSeriesVector,
    PrometheusResponse,
};

#[derive(Default)]
struct PromSeriesSamples {
    values: Vec<(f64, PromSampleValue)>,
    histograms: Vec<(f64, PromNativeHistogram)>,
}

/// A sample value of the Prometheus HTTP API JSON format.
///
/// Samples read out of a query result are kept as `f64` and formatted while the
/// response is serialized, which avoids one `String` per sample. Samples parsed
/// from a JSON body keep their original spelling, so a response that is
/// deserialized and serialized again is unchanged.
#[derive(Debug, Clone, Deserialize, PartialEq)]
#[serde(untagged)]
pub enum PromSampleValue {
    #[serde(skip_deserializing)]
    Number(f64),
    Text(String),
}

impl Serialize for PromSampleValue {
    fn serialize<S: Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> {
        match self {
            Self::Number(value) if value.is_finite() => {
                serializer.serialize_str(Buffer::new().format_finite(*value))
            }
            Self::Number(value) if value.is_nan() => serializer.serialize_str("NaN"),
            Self::Number(value) if value.is_sign_positive() => serializer.serialize_str("+Inf"),
            Self::Number(_) => serializer.serialize_str("-Inf"),
            Self::Text(value) => serializer.serialize_str(value),
        }
    }
}

impl PromSampleValue {
    fn into_string(self) -> String {
        match self {
            Self::Number(value) => format_prometheus_sample_value(value),
            Self::Text(value) => value,
        }
    }
}

fn prometheus_native_histogram(histogram: &NativeHistogram) -> Result<PromNativeHistogram> {
    Ok(PromNativeHistogram {
        count: format_prometheus_float(histogram.count),
        sum: format_prometheus_float(histogram.sum),
        buckets: histogram
            .to_prometheus_buckets()
            .context(UnexpectedResultSnafu {
                reason: "native histogram cannot be converted to Prometheus buckets",
            })?,
    })
}

/// Formats a sample value for the Prometheus HTTP API.
///
/// Finite sample strings use ryu's shortest-roundtrip representation and may
/// differ textually from previous Rust/Prometheus wire formatting; values parse
/// identically. Non-finite values use Prometheus' `+Inf`, `-Inf` and `NaN`.
fn format_prometheus_sample_value(value: f64) -> String {
    if value.is_finite() {
        Buffer::new().format_finite(value).to_string()
    } else {
        format_prometheus_float(value)
    }
}

#[derive(Debug, Default, Serialize, Deserialize, PartialEq)]
pub struct PrometheusJsonResponse {
    pub status: String,
    #[serde(skip_serializing_if = "PrometheusResponse::is_none")]
    #[serde(default)]
    pub data: PrometheusResponse,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[serde(rename = "errorType")]
    pub error_type: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub warnings: Option<Vec<String>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub infos: Option<Vec<String>>,

    #[serde(skip)]
    pub status_code: Option<StatusCode>,
    // placeholder for header value
    #[serde(skip)]
    #[serde(default)]
    pub resp_metrics: HashMap<String, Value>,
}

impl IntoResponse for PrometheusJsonResponse {
    fn into_response(self) -> Response {
        let metrics = if self.resp_metrics.is_empty() {
            None
        } else {
            serde_json::to_string(&self.resp_metrics).ok()
        };

        let http_code = self.status_code.map(|c| status_code_to_http_status(&c));

        let mut resp = if let PrometheusResponse::PromData(PromData {
            result_type,
            result: PromQueryResult::Matrix(series),
        }) = &self.data
        {
            let mut body = Vec::with_capacity(matrix_json_capacity(series));
            let written = write_matrix_json(&mut body, &self, result_type, series).map(|()| body);
            matrix_json_response(written)
        } else {
            Json(self).into_response()
        };

        if let Some(http_code) = http_code {
            *resp.status_mut() = http_code;
        }

        if let Some(m) = metrics.and_then(|m| HeaderValue::from_str(&m).ok()) {
            resp.headers_mut().insert(&GREPTIME_DB_HEADER_METRICS, m);
        }

        resp
    }
}

const MATRIX_JSON_MIN_CAPACITY: usize = 256;
const MATRIX_JSON_MAX_PREALLOC: usize = 8 * 1024 * 1024;

fn matrix_json_capacity(series: &[PromSeriesMatrix]) -> usize {
    let mut capacity = MATRIX_JSON_MIN_CAPACITY;
    for series in series {
        let PromSeriesMatrix {
            metric,
            values,
            histograms,
        } = series;
        capacity = capacity
            .saturating_add(metric.len().saturating_mul(32))
            .saturating_add(values.len().saturating_mul(32))
            .saturating_add(histograms.len().saturating_mul(256));
        if capacity >= MATRIX_JSON_MAX_PREALLOC {
            return MATRIX_JSON_MAX_PREALLOC;
        }
    }
    capacity
}

/// Writes the Matrix JSON body; its field order and optional-field inclusion must stay in
/// sync with the serde attributes on [`PrometheusJsonResponse`] and [`PromSeriesMatrix`].
fn write_matrix_json(
    out: &mut Vec<u8>,
    response: &PrometheusJsonResponse,
    result_type: &str,
    series: &[PromSeriesMatrix],
) -> serde_json::Result<()> {
    let PrometheusJsonResponse {
        status,
        data: _,
        error,
        error_type,
        warnings,
        infos,
        // Both are `#[serde(skip)]`; `IntoResponse` applies them outside the body.
        status_code: _,
        resp_metrics: _,
    } = response;
    out.extend_from_slice(b"{\"status\":");
    serde_json::to_writer(&mut *out, status)?;
    out.extend_from_slice(b",\"data\":{\"resultType\":");
    serde_json::to_writer(&mut *out, result_type)?;
    out.extend_from_slice(b",\"result\":[");
    for (index, series) in series.iter().enumerate() {
        if index > 0 {
            out.push(b',');
        }
        write_series(out, series)?;
    }
    out.extend_from_slice(b"]}");
    if let Some(error) = error {
        out.extend_from_slice(b",\"error\":");
        serde_json::to_writer(&mut *out, error)?;
    }
    if let Some(error_type) = error_type {
        out.extend_from_slice(b",\"errorType\":");
        serde_json::to_writer(&mut *out, error_type)?;
    }
    if let Some(warnings) = warnings {
        out.extend_from_slice(b",\"warnings\":");
        serde_json::to_writer(&mut *out, warnings)?;
    }
    if let Some(infos) = infos {
        out.extend_from_slice(b",\"infos\":");
        serde_json::to_writer(&mut *out, infos)?;
    }
    out.push(b'}');
    Ok(())
}

fn write_series(out: &mut Vec<u8>, series: &PromSeriesMatrix) -> serde_json::Result<()> {
    let PromSeriesMatrix {
        metric,
        values,
        histograms,
    } = series;
    out.extend_from_slice(b"{\"metric\":");
    serde_json::to_writer(&mut *out, metric)?;
    if !values.is_empty() {
        out.extend_from_slice(b",\"values\":[");
        write_values(out, values)?;
        out.push(b']');
    }
    if !histograms.is_empty() {
        out.extend_from_slice(b",\"histograms\":");
        serde_json::to_writer(&mut *out, histograms)?;
    }
    out.push(b'}');
    Ok(())
}

fn write_values(out: &mut Vec<u8>, values: &[(f64, PromSampleValue)]) -> serde_json::Result<()> {
    let mut ryu = Buffer::new();
    for (position, (timestamp, value)) in values.iter().enumerate() {
        if position > 0 {
            out.push(b',');
        }
        out.push(b'[');
        write_timestamp(out, *timestamp)?;
        out.push(b',');
        write_sample_value(out, value, &mut ryu)?;
        out.push(b']');
    }
    Ok(())
}

// Below 2^32 seconds, exact millisecond values have at most 13 significant
// digits and serde_json prints them in fixed decimal, matching seconds.fraction.
const TIMESTAMP_FAST_PATH_RANGE: Range<f64> = 0.0..4_294_967_296.0;

fn write_timestamp(out: &mut Vec<u8>, timestamp: f64) -> serde_json::Result<()> {
    let Some(millis) = timestamp_fast_path_millis(timestamp) else {
        return serde_json::to_writer(&mut *out, &timestamp);
    };
    let fraction = millis % 1000;
    let digits = [
        b'0' + (fraction / 100) as u8,
        b'0' + (fraction / 10 % 10) as u8,
        b'0' + (fraction % 10) as u8,
    ];
    let mut len = digits.len();
    while len > 1 && digits[len - 1] == b'0' {
        len -= 1;
    }
    serde_json::to_writer(&mut *out, &(millis / 1000))?;
    out.push(b'.');
    out.extend_from_slice(&digits[..len]);
    Ok(())
}

#[inline]
fn timestamp_fast_path_millis(timestamp: f64) -> Option<u64> {
    if !TIMESTAMP_FAST_PATH_RANGE.contains(&timestamp) {
        return None;
    }
    let millis = (timestamp * 1000.0).round() as u64;
    ((millis as f64 / 1000.0).to_bits() == timestamp.to_bits()).then_some(millis)
}

fn write_sample_value(
    out: &mut Vec<u8>,
    value: &PromSampleValue,
    ryu: &mut Buffer,
) -> serde_json::Result<()> {
    if let PromSampleValue::Number(number) = value
        && number.is_finite()
    {
        let formatted = ryu.format_finite(*number);
        out.reserve(formatted.len() + 2);
        out.push(b'"');
        out.extend_from_slice(formatted.as_bytes());
        out.push(b'"');
        Ok(())
    } else {
        serde_json::to_writer(&mut *out, value)
    }
}

fn matrix_json_response(result: serde_json::Result<Vec<u8>>) -> Response {
    match result {
        Ok(body) => (
            [(
                axum::http::header::CONTENT_TYPE,
                HeaderValue::from_static("application/json"),
            )],
            body,
        )
            .into_response(),
        Err(err) => (
            axum::http::StatusCode::INTERNAL_SERVER_ERROR,
            [(
                axum::http::header::CONTENT_TYPE,
                HeaderValue::from_static("text/plain; charset=utf-8"),
            )],
            err.to_string(),
        )
            .into_response(),
    }
}

impl PrometheusJsonResponse {
    pub fn error<S1>(error_type: StatusCode, reason: S1) -> Self
    where
        S1: Into<String>,
    {
        PrometheusJsonResponse {
            status: "error".to_string(),
            data: PrometheusResponse::None,
            error: Some(reason.into()),
            error_type: Some(error_type.to_string()),
            warnings: None,
            infos: None,
            resp_metrics: Default::default(),
            status_code: Some(error_type),
        }
    }

    pub fn success(data: PrometheusResponse) -> Self {
        PrometheusJsonResponse {
            status: "success".to_string(),
            data,
            error: None,
            error_type: None,
            warnings: None,
            infos: None,
            resp_metrics: Default::default(),
            status_code: None,
        }
    }

    /// Adds collected PromQL warnings and infos to the response.
    fn append_promql_annotations(&mut self, collector: &PromqlAnnotationCollector) {
        let mut warnings = self.warnings.take().unwrap_or_default();
        let mut infos = self.infos.take().unwrap_or_default();
        collector.append_to(&mut warnings, &mut infos);
        self.warnings = (!warnings.is_empty()).then_some(warnings);
        self.infos = (!infos.is_empty()).then_some(infos);
    }

    /// Merges data and annotations from another expanded PromQL query response.
    ///
    /// The first error is kept, a failed response never carries partial data, and
    /// annotations merge and deduplicate in every case.
    pub(crate) fn append_query_response(&mut self, mut other: Self) {
        let self_failed = self.error.is_some();
        let other_failed = other.error.is_some();
        if !self_failed && !other_failed {
            self.data.append(other.data);
        } else if other_failed && !self_failed {
            self.status = other.status;
            self.error = other.error.take();
            self.error_type = other.error_type.take();
            self.status_code = other.status_code;
            self.data = PrometheusResponse::None;
            self.resp_metrics.clear();
        }
        merge_annotations(&mut self.warnings, other.warnings.take());
        merge_annotations(&mut self.infos, other.infos.take());
    }

    /// Convert from `Result<Output>`
    pub async fn from_query_result(
        result: Result<Output>,
        metric_name: Option<String>,
        result_type: ValueType,
        collector: Option<PromqlAnnotationCollector>,
    ) -> Self {
        // Hold the collector while a streaming result is consumed.
        let response: Result<Self> = async {
            let result = result?;
            let mut resp =
                match result.data {
                    OutputData::RecordBatches(batches) => Self::success(
                        Self::record_batches_to_data(batches, metric_name, result_type)?,
                    ),
                    OutputData::Stream(stream) => Self::success(
                        Self::consume_stream_to_data(stream, metric_name, result_type).await?,
                    ),
                    OutputData::AffectedRows(_) => Self::error(
                        StatusCode::Unexpected,
                        "expected data result, but got affected rows",
                    ),
                };

            if let Some(physical_plan) = result.meta.plan {
                let mut result_map = HashMap::new();
                let mut tmp = vec![&mut result_map];
                collect_plan_metrics(&physical_plan, &mut tmp);

                let re = result_map
                    .into_iter()
                    .map(|(k, v)| (k, Value::from(v)))
                    .collect();
                resp.resp_metrics = re;
            }

            Ok(resp)
        }
        .await;

        let result_type_string = result_type.to_string();

        let mut response = match response {
            Ok(resp) => resp,
            Err(err) => {
                // Prometheus won't report error if querying nonexist label and metric
                if err.status_code() == StatusCode::TableNotFound
                    || err.status_code() == StatusCode::TableColumnNotFound
                {
                    Self::success(PrometheusResponse::PromData(PromData {
                        result_type: result_type_string,
                        ..Default::default()
                    }))
                } else {
                    Self::error(err.status_code(), err.output_msg())
                }
            }
        };
        if let Some(collector) = collector {
            response.append_promql_annotations(&collector);
        }
        response
    }

    /// Convert [RecordBatches] to [PromData]
    fn record_batches_to_data(
        batches: RecordBatches,
        metric_name: Option<String>,
        result_type: ValueType,
    ) -> Result<PrometheusResponse> {
        // Return empty result if no batches
        if batches.iter().next().is_none() {
            return Ok(empty_data(result_type));
        }

        let layout = ColumnLayout::infer(&batches.schema())?;

        // Preserves the order of output tags.
        // Tag order matters, e.g., after sorc and sort_desc, the output order must be kept.
        let mut buffer = IndexMap::<Vec<(String, String)>, PromSeriesSamples>::new();

        for batch in batches.iter() {
            merge_batch(&mut buffer, &layout, batch, metric_name.as_deref())?;
        }

        samples_to_data(buffer, result_type)
    }

    /// Consume a streaming query result into [PromData].
    ///
    /// Every batch is merged into the per-series buffer and dropped before the
    /// next one is polled, so the whole query result and the assembled series
    /// never coexist in memory.
    async fn consume_stream_to_data(
        mut stream: SendableRecordBatchStream,
        metric_name: Option<String>,
        result_type: ValueType,
    ) -> Result<PrometheusResponse> {
        // An empty stream carries no batch to infer the column roles from, and
        // reads as an empty result, like empty [RecordBatches].
        let Some(first_batch) = stream.try_next().await.context(CollectRecordbatchSnafu)? else {
            return Ok(empty_data(result_type));
        };

        let layout = ColumnLayout::infer(&stream.schema())?;

        // Preserves the order of output tags.
        // Tag order matters, e.g., after sorc and sort_desc, the output order must be kept.
        let mut buffer = IndexMap::<Vec<(String, String)>, PromSeriesSamples>::new();

        merge_batch(&mut buffer, &layout, &first_batch, metric_name.as_deref())?;
        // Release the batch before polling the next one.
        drop(first_batch);

        while let Some(batch) = stream.try_next().await.context(CollectRecordbatchSnafu)? {
            merge_batch(&mut buffer, &layout, &batch, metric_name.as_deref())?;
        }

        samples_to_data(buffer, result_type)
    }
}

/// The empty data of a Prometheus HTTP API response of `result_type`.
fn empty_data(result_type: ValueType) -> PrometheusResponse {
    PrometheusResponse::PromData(PromData {
        result_type: result_type.to_string(),
        ..Default::default()
    })
}

/// The role of every column of a query result.
struct ColumnLayout {
    timestamp_column_index: usize,
    /// The column holding the metric name of each row, when the plan declares one.
    ///
    /// A set operator reports the series of both its operands, so it names each row with the name
    /// of the side the row came from instead of the one name the statement derives.
    name_column_index: Option<usize>,
    tag_column_indices: Vec<usize>,
    tag_names: Vec<String>,
    first_field_column_index: Option<usize>,
    native_histogram_column_index: Option<usize>,
}

impl ColumnLayout {
    /// Infer the role of every column from `schema`.
    // TODO(ruihang): wish there is a better way to do this.
    fn infer(schema: &Schema) -> Result<Self> {
        let mut timestamp_column_index = None;
        let mut name_column_index: Option<usize> = None;
        let mut tag_column_indices = Vec::new();
        let mut first_field_column_index = None;
        let mut native_histogram_column_index = None;

        for (i, column) in schema.column_schemas().iter().enumerate() {
            // The declaration, not the column name, says a column holds metric names: an operation
            // may name a column of values `__name__`, and those values are not names.
            if column.is_metric_name() {
                if !matches!(column.data_type, ConcreteDataType::String(_)) {
                    return UnexpectedResultSnafu {
                        reason: format!(
                            "metric name column {} is not a string column",
                            column.name
                        ),
                    }
                    .fail();
                }
                if name_column_index.replace(i).is_some() {
                    return UnexpectedResultSnafu {
                        reason: format!(
                            "result declares more than one metric name column, {} among them",
                            column.name
                        ),
                    }
                    .fail();
                }
                continue;
            }
            match column.data_type {
                ConcreteDataType::Timestamp(datatypes::types::TimestampType::Millisecond(_))
                    if timestamp_column_index.is_none() =>
                {
                    timestamp_column_index = Some(i);
                }
                // Treat all value types as field
                ConcreteDataType::Float32(_)
                | ConcreteDataType::Float64(_)
                | ConcreteDataType::Int8(_)
                | ConcreteDataType::Int16(_)
                | ConcreteDataType::Int32(_)
                | ConcreteDataType::Int64(_)
                | ConcreteDataType::UInt8(_)
                | ConcreteDataType::UInt16(_)
                | ConcreteDataType::UInt32(_)
                | ConcreteDataType::UInt64(_)
                    if first_field_column_index.is_none() =>
                {
                    first_field_column_index = Some(i);
                }
                _ if native_histogram_column_index.is_none()
                    && is_native_histogram_value_type(&column.data_type) =>
                {
                    native_histogram_column_index = Some(i);
                }
                ConcreteDataType::String(_) => {
                    tag_column_indices.push(i);
                }
                _ => {}
            }
        }

        let timestamp_column_index = timestamp_column_index.context(UnexpectedResultSnafu {
            reason: "no timestamp column found".to_string(),
        })?;
        if first_field_column_index.is_none() && native_histogram_column_index.is_none() {
            return UnexpectedResultSnafu {
                reason: "no value column found".to_string(),
            }
            .fail();
        }

        let tag_names = tag_column_indices
            .iter()
            .map(|index| schema.column_name_by_index(*index).to_string())
            .collect::<Vec<_>>();

        Ok(Self {
            timestamp_column_index,
            name_column_index,
            tag_column_indices,
            tag_names,
            first_field_column_index,
            native_histogram_column_index,
        })
    }
}

/// The lookup key of a series in the per-series sample buffer.
///
/// The blanket `Equivalent` implementation compares through `Borrow`, which
/// `Vec<(String, String)>` cannot provide for labels borrowed from a batch, so
/// this wrapper compares the labels itself. It is built for a single lookup and
/// hashes like the owned key it looks up.
struct SeriesKeyLookup<'a>(&'a [(&'a str, &'a str)]);

impl Equivalent<Vec<(String, String)>> for SeriesKeyLookup<'_> {
    fn equivalent(&self, key: &Vec<(String, String)>) -> bool {
        self.0.len() == key.len()
            && self
                .0
                .iter()
                .zip(key)
                .all(|((name, value), (key_name, key_value))| {
                    *name == key_name.as_str() && *value == key_value.as_str()
                })
    }
}

/// Merge the rows of one batch into the per-series sample buffer.
fn merge_batch(
    buffer: &mut IndexMap<Vec<(String, String)>, PromSeriesSamples>,
    layout: &ColumnLayout,
    batch: &RecordBatch,
    metric_name: Option<&str>,
) -> Result<()> {
    // Scratch buffer of the labels of the series being read, borrowed from
    // `batch` and `layout` and refilled for every series that is not in
    // `buffer` yet, so looking a series up allocates nothing and only a series
    // that is new allocates its labels.
    let mut tags: Vec<(&str, &str)> = Vec::with_capacity(layout.tag_column_indices.len() + 1);

    // prepare things...
    let tag_columns = layout
        .tag_column_indices
        .iter()
        .map(|i| batch.column(*i))
        .collect::<Vec<_>>();
    // The plan's own name column replaces the one name derived from the statement, because the rows
    // of one result may carry different names. It is a label of the series it names, so the runs of
    // rows sharing their labels break where it changes.
    let name_column = layout.name_column_index.map(|index| batch.column(index));
    let run_columns = if let Some(name_column) = name_column {
        tag_columns
            .iter()
            .copied()
            .chain(std::iter::once(name_column))
            .collect::<Vec<_>>()
    } else {
        tag_columns.clone()
    };
    let timestamp_column = batch
        .column(layout.timestamp_column_index)
        .as_primitive::<TimestampMillisecondType>();

    let field_array = layout
        .first_field_column_index
        .map(|index| arrow::compute::cast(batch.column(index), &DataType::Float64))
        .transpose()
        .context(ArrowSnafu)?;
    let field_column = field_array
        .as_ref()
        .map(|array| array.as_primitive::<Float64Type>());
    let native_histogram_column = layout
        .native_histogram_column_index
        .map(|index| {
            batch
                .column(index)
                .as_any()
                .downcast_ref::<StructArray>()
                .with_context(|| UnexpectedResultSnafu {
                    reason: "native histogram column is not a struct array",
                })
        })
        .transpose()?;

    // Read the labels once per run of rows that share them instead of
    // once per row. `label_runs` finds every boundary, so the probe only
    // decides whether looking for runs is worth its cost.
    let label_runs = if prefer_label_runs(&run_columns, batch.num_rows()) {
        Either::Left(label_runs(&run_columns, batch.num_rows())?.into_iter())
    } else {
        Either::Right((0..batch.num_rows()).map(|row| row..row + 1))
    };

    // assemble rows
    for run in label_runs {
        let mut run_entry_index = None;
        for row_index in run {
            let value = field_column.and_then(|field_column| {
                if !field_column.is_valid(row_index) {
                    return None;
                }
                let value = field_column.value(row_index);
                (!is_prometheus_stale_nan(value))
                    .then_some((timestamp_column.value(row_index), value))
            });
            let histogram = native_histogram_column
                .and_then(|column| {
                    read_histogram(column, row_index)
                        .context(DataFusionSnafu)
                        .transpose()
                })
                .transpose()?
                .filter(|histogram| !is_prometheus_stale_nan(histogram.sum))
                .map(|histogram| {
                    prometheus_native_histogram(&histogram)
                        .map(|histogram| (timestamp_column.value(row_index), histogram))
                })
                .transpose()?;

            if value.is_none() && histogram.is_none() {
                continue;
            }

            let entry_index = match run_entry_index {
                Some(index) => index,
                None => {
                    // retrieve tags
                    tags.clear();
                    if let Some(name_column) = name_column {
                        // A plan that names its rows says so with a column: a row it names reports
                        // its own name, and a row it leaves unnamed reports none. An empty name is
                        // one it leaves unnamed - a label with no value is not a label, which is
                        // how Prometheus reports it too.
                        if let Some(row_name) = string_array_value_at_index(name_column, row_index)
                            && !row_name.is_empty()
                        {
                            tags.push((METRIC_NAME, row_name));
                        }
                    } else if let Some(metric_name) = metric_name {
                        tags.push((METRIC_NAME, metric_name));
                    }
                    for (tag_column, tag_name) in tag_columns.iter().zip(layout.tag_names.iter()) {
                        if let Some(tag_value) = string_array_value_at_index(tag_column, row_index)
                        {
                            tags.push((tag_name.as_str(), tag_value));
                        }
                    }

                    // Borrowed and owned labels hash the same: both
                    // hash their `str` contents, so this hash serves the
                    // lookup and the insertion of a new series below.
                    let hash = buffer.hasher().hash_one(&tags);
                    let entry = buffer
                        .raw_entry_mut_v1()
                        .from_key_hashed_nocheck(hash, &SeriesKeyLookup(tags.as_slice()));
                    let index = entry.index();
                    if let RawEntryMut::Vacant(entry) = entry {
                        // A series that is new to the buffer takes
                        // ownership of its labels.
                        let key = tags
                            .iter()
                            .map(|(name, value)| (name.to_string(), value.to_string()))
                            .collect::<Vec<_>>();
                        entry.insert_hashed_nocheck(hash, key, PromSeriesSamples::default());
                    }
                    run_entry_index = Some(index);
                    index
                }
            };
            let samples = &mut buffer[entry_index];
            if let Some((timestamp_millis, histogram)) = histogram {
                samples
                    .histograms
                    .push((timestamp_millis as f64 / 1000.0, histogram));
            } else if let Some((timestamp_millis, value)) = value {
                samples.values.push((
                    timestamp_millis as f64 / 1000.0,
                    PromSampleValue::Number(value),
                ));
            }
        }
    }
    Ok(())
}

/// Assemble the per-series samples of `buffer` into the data of a Prometheus
/// HTTP API response of `result_type`.
fn samples_to_data(
    buffer: IndexMap<Vec<(String, String)>, PromSeriesSamples>,
    result_type: ValueType,
) -> Result<PrometheusResponse> {
    // initialize result to return
    let mut result = match result_type {
        ValueType::Vector => PromQueryResult::Vector(vec![]),
        ValueType::Matrix => PromQueryResult::Matrix(vec![]),
        ValueType::Scalar => PromQueryResult::Scalar(None),
        ValueType::String => PromQueryResult::String(None),
    };

    // accumulate data into result
    buffer.into_iter().for_each(|(tags, mut samples)| {
        let metric = tags.into_iter().collect::<BTreeMap<String, String>>();
        match result {
            PromQueryResult::Vector(ref mut v) => {
                let histogram = samples.histograms.pop();
                let value = if histogram.is_none() {
                    samples
                        .values
                        .pop()
                        .map(|(timestamp, value)| (timestamp, value.into_string()))
                } else {
                    None
                };
                v.push(PromSeriesVector {
                    metric,
                    value,
                    histogram,
                });
            }
            PromQueryResult::Matrix(ref mut v) => {
                // sort values by timestamp
                if !samples.values.is_sorted_by(|a, b| a.0 <= b.0) {
                    samples
                        .values
                        .sort_by(|a, b| a.0.partial_cmp(&b.0).unwrap_or(Ordering::Equal));
                }
                if !samples.histograms.is_sorted_by(|a, b| a.0 <= b.0) {
                    samples
                        .histograms
                        .sort_by(|a, b| a.0.partial_cmp(&b.0).unwrap_or(Ordering::Equal));
                }

                v.push(PromSeriesMatrix {
                    metric,
                    values: samples.values,
                    histograms: samples.histograms,
                });
            }
            PromQueryResult::Scalar(ref mut v) => {
                *v = samples
                    .values
                    .pop()
                    .map(|(timestamp, value)| (timestamp, value.into_string()));
            }
            PromQueryResult::String(ref mut _v) => {
                // TODO(ruihang): Not supported yet
            }
        }
    });

    // sort matrix by metric
    // see: https://prometheus.io/docs/prometheus/3.5/querying/api/#range-vectors
    if let PromQueryResult::Matrix(ref mut v) = result {
        v.sort_by(|a, b| a.metric.cmp(&b.metric));
    }

    let result_type_string = result_type.to_string();
    let data = PrometheusResponse::PromData(PromData {
        result_type: result_type_string,
        result,
    });

    Ok(data)
}

/// Ranges of consecutive rows whose label values are all equal.
///
/// `arrow::compute::partition` computes the same ranges, but its contract takes
/// lexicographically sorted columns, which query output is not: range queries
/// run without the plan's output sort, and `sort`/`topk` order by value.
/// `distinct` is element-wise, so it holds for any row order, and its null
/// handling is the one a series key needs: a null label and an empty one are
/// distinct, and two nulls are not.
fn label_runs(columns: &[&ArrayRef], rows: usize) -> Result<Vec<Range<usize>>> {
    let mut boundaries: Option<BooleanBuffer> = None;
    if rows >= 2 {
        for column in columns {
            let changed = distinct(&column.slice(0, rows - 1), &column.slice(1, rows - 1))
                .context(ArrowSnafu)?;
            boundaries = Some(match boundaries {
                Some(accumulated) => &accumulated | changed.values(),
                None => changed.values().clone(),
            });
        }
    }

    let mut runs = Vec::new();
    let mut start = 0;
    for boundary in boundaries.iter().flat_map(BooleanBuffer::set_indices) {
        runs.push(start..boundary + 1);
        start = boundary + 1;
    }
    runs.push(start..rows);
    Ok(runs)
}

/// Decides whether to group the rows of a batch into runs that share their
/// label values.
///
/// Sampling adjacent row pairs keeps the decision independent of the batch
/// size. Probe positions come from a xorshift sequence instead of a fixed
/// stride, which would alias with periodic series layouts. A wrong guess only
/// costs time: `partition` still validates every boundary, and the row-by-row
/// path builds the labels of every row.
fn prefer_label_runs(columns: &[&ArrayRef], rows: usize) -> bool {
    if columns.is_empty() {
        return true;
    }
    if rows < 2 {
        return false;
    }
    let mut position = 0x9e37_79b9_u32;
    let mut changes = 0;
    for _ in 0..8 {
        position ^= position << 13;
        position ^= position >> 17;
        position ^= position << 5;
        let row = position as usize % (rows - 1);
        if columns.iter().any(|column| {
            string_array_value_at_index(column, row) != string_array_value_at_index(column, row + 1)
        }) {
            changes += 1;
            if changes > 2 {
                return false;
            }
        }
    }
    true
}

fn merge_annotations(target: &mut Option<Vec<String>>, source: Option<Vec<String>>) {
    let Some(source) = source else {
        return;
    };
    let target = target.get_or_insert_default();
    target.extend(source);
    target.sort();
    target.dedup();
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow::array::StringViewArray;
    use axum::body::to_bytes;
    use axum::http;
    use common_query::native_histogram::{
        CUSTOM_BUCKETS_SCHEMA, CounterResetHint, NativeHistogram, Span, build_histogram_array,
        native_histogram_value_type,
    };
    use common_query::prometheus::PROMETHEUS_STALE_NAN_BITS;
    use common_query::promql_annotations::{
        PromqlAnnotationCollector, promql_annotation_collector,
    };
    use common_recordbatch::{RecordBatch, RecordBatches};
    use datatypes::data_type::ConcreteDataType;
    use datatypes::schema::{ColumnSchema, Schema, SchemaRef};
    use datatypes::vectors::{
        Float64Vector, StringVector, StructVector, TimestampMillisecondVector, VectorRef,
    };

    use super::*;

    #[tokio::test]
    async fn empty_stream_reads_as_empty_data() {
        // No timestamp column on purpose: if the empty-stream short-circuit ran
        // after `ColumnLayout::infer`, inference would fail with
        // "no timestamp column found" instead of returning empty data.
        let schema = Arc::new(Schema::new(vec![
            ColumnSchema::new("host", ConcreteDataType::string_datatype(), true),
            ColumnSchema::new("value", ConcreteDataType::float64_datatype(), false),
        ]));
        let stream = RecordBatches::try_new(schema, vec![]).unwrap().as_stream();

        let response =
            PrometheusJsonResponse::consume_stream_to_data(stream, None, ValueType::Matrix).await;

        assert!(matches!(
            response.unwrap(),
            PrometheusResponse::PromData(PromData {
                result: PromQueryResult::Matrix(series),
                ..
            }) if series.is_empty()
        ));
    }

    #[tokio::test]
    async fn stream_result_matches_record_batches_result() {
        let schema = Arc::new(Schema::new(vec![
            ColumnSchema::new(
                "timestamp",
                ConcreteDataType::timestamp_millisecond_datatype(),
                false,
            ),
            ColumnSchema::new("host", ConcreteDataType::string_datatype(), true),
            ColumnSchema::new("value", ConcreteDataType::float64_datatype(), false),
        ]));
        // Two batches, with series "a" split across them: batch 0 holds its
        // later samples, batch 1 its earlier ones plus series "b", so streaming
        // must merge samples of one series across a batch boundary.
        let batch_rows: [Vec<(&str, i64, f64)>; 2] = [
            vec![
                ("a", 4_000, 0.0),
                ("a", 5_000, 1.0),
                ("a", 6_000, 2.0),
                ("a", 7_000, 3.0),
            ],
            vec![
                ("a", 0, 4.0),
                ("a", 1_000, 5.0),
                ("b", 2_000, 6.0),
                ("b", 3_000, 7.0),
            ],
        ];
        let batches: Vec<_> = batch_rows
            .into_iter()
            .map(|rows| {
                RecordBatch::new(
                    schema.clone(),
                    vec![
                        Arc::new(TimestampMillisecondVector::from_values(
                            rows.iter().map(|(_, ts, _)| *ts),
                        )) as _,
                        Arc::new(StringVector::from(
                            rows.iter()
                                .map(|(host, _, _)| Some(*host))
                                .collect::<Vec<_>>(),
                        )) as _,
                        Arc::new(Float64Vector::from_values(rows.iter().map(|(_, _, v)| *v))) as _,
                    ],
                )
                .unwrap()
            })
            .collect();

        let streamed = PrometheusJsonResponse::consume_stream_to_data(
            RecordBatches::try_new(schema.clone(), batches.clone())
                .unwrap()
                .as_stream(),
            Some("metric".to_string()),
            ValueType::Matrix,
        )
        .await
        .unwrap();
        let eager = PrometheusJsonResponse::record_batches_to_data(
            RecordBatches::try_new(schema, batches).unwrap(),
            Some("metric".to_string()),
            ValueType::Matrix,
        )
        .unwrap();

        assert_eq!(
            serde_json::to_value(&streamed).unwrap(),
            serde_json::to_value(&eager).unwrap()
        );
        let PrometheusResponse::PromData(PromData {
            result: PromQueryResult::Matrix(series),
            ..
        }) = streamed
        else {
            panic!("expected matrix response");
        };
        assert_eq!(series.len(), 2);
        // Pin the merged content of the cross-batch series, not just the
        // two-path agreement: both paths share merge_batch, so a regression
        // there could make them agree on the same wrong output.
        let series_a = series
            .iter()
            .find(|s| s.metric.get("host").map(String::as_str) == Some("a"))
            .unwrap();
        let samples_a: Vec<(i64, f64)> = series_a
            .values
            .iter()
            .map(|(ts, value)| {
                let PromSampleValue::Number(v) = value else {
                    panic!("expected numeric sample");
                };
                ((ts * 1000.0) as i64, *v)
            })
            .collect();
        assert_eq!(
            samples_a,
            vec![
                (0, 4.0),
                (1_000, 5.0),
                (4_000, 0.0),
                (5_000, 1.0),
                (6_000, 2.0),
                (7_000, 3.0),
            ]
        );
    }

    #[tokio::test]
    async fn stream_mixed_histogram_result_matches_record_batches_result() {
        let schema = Arc::new(Schema::new(vec![
            ColumnSchema::new(
                "timestamp",
                ConcreteDataType::timestamp_millisecond_datatype(),
                false,
            ),
            ColumnSchema::new("kind", ConcreteDataType::string_datatype(), false),
            ColumnSchema::new("float", ConcreteDataType::float64_datatype(), true),
            ColumnSchema::new("histogram", native_histogram_value_type().clone(), true),
        ]));
        // The float series splits across the batch boundary so streaming must
        // merge its samples like the eager path; the histogram row only arrives
        // in the second batch.
        let first = RecordBatch::new(
            schema.clone(),
            vec![
                Arc::new(TimestampMillisecondVector::from_values([1_000, 2_000])) as _,
                Arc::new(StringVector::from(vec![Some("float"); 2])) as _,
                Arc::new(Float64Vector::from(vec![Some(1.25), Some(0.5)])) as _,
                histogram_vector(&[None, None]),
            ],
        )
        .unwrap();
        let second = RecordBatch::new(
            schema.clone(),
            vec![
                Arc::new(TimestampMillisecondVector::from_values([3_000, 3_000])) as _,
                Arc::new(StringVector::from(vec![Some("float"), Some("histogram")])) as _,
                Arc::new(Float64Vector::from(vec![Some(2.0), None])) as _,
                histogram_vector(&[None, Some(sample_histogram())]),
            ],
        )
        .unwrap();

        let streamed = PrometheusJsonResponse::consume_stream_to_data(
            RecordBatches::try_new(schema.clone(), vec![first.clone(), second.clone()])
                .unwrap()
                .as_stream(),
            Some("mixed_metric".to_string()),
            ValueType::Vector,
        )
        .await
        .unwrap();
        let eager = PrometheusJsonResponse::record_batches_to_data(
            RecordBatches::try_new(schema, vec![first, second]).unwrap(),
            Some("mixed_metric".to_string()),
            ValueType::Vector,
        )
        .unwrap();

        assert_eq!(
            serde_json::to_value(&streamed).unwrap(),
            serde_json::to_value(&eager).unwrap()
        );
        let PrometheusResponse::PromData(PromData {
            result: PromQueryResult::Vector(series),
            ..
        }) = streamed
        else {
            panic!("expected vector response");
        };
        assert_eq!(series.len(), 2);
        let histogram = series
            .iter()
            .find(|series| series.metric["kind"] == "histogram")
            .unwrap();
        assert!(histogram.histogram.is_some());
        assert!(histogram.value.is_none());
    }

    /// A stream that lazily creates one batch per poll and asserts the previous
    /// batch has been released before yielding the next one.
    ///
    /// Unlike `RecordBatches::as_stream`, this stream does not retain yielded
    /// batches, so it can verify the consumer drops each batch before polling
    /// the next one.
    struct LazyDropCheckingStream {
        schema: SchemaRef,
        batch_index: usize,
        /// Weak reference to the Arc wrapping the previously yielded batch.
        /// The consumer must have dropped its clone by the next poll.
        last_batch: Option<std::sync::Weak<RecordBatch>>,
    }

    impl LazyDropCheckingStream {
        fn new(schema: SchemaRef) -> Self {
            Self {
                schema,
                batch_index: 0,
                last_batch: None,
            }
        }

        fn make_batch(&self) -> RecordBatch {
            let base = self.batch_index as i64 * 1000;
            RecordBatch::new(
                self.schema.clone(),
                vec![
                    Arc::new(TimestampMillisecondVector::from_values([base])) as _,
                    Arc::new(StringVector::from(vec![Some("host")])) as _,
                    Arc::new(Float64Vector::from_values([base as f64])) as _,
                ],
            )
            .unwrap()
        }
    }

    impl futures::Stream for LazyDropCheckingStream {
        type Item = common_recordbatch::error::Result<RecordBatch>;

        fn poll_next(
            mut self: std::pin::Pin<&mut Self>,
            _cx: &mut std::task::Context<'_>,
        ) -> std::task::Poll<Option<Self::Item>> {
            // The consumer must have released the previous batch before polling
            // for the next one.
            if let Some(weak) = &self.last_batch {
                assert!(
                    weak.upgrade().is_none(),
                    "previous batch was not released before polling the next one"
                );
            }

            if self.batch_index >= 3 {
                return std::task::Poll::Ready(None);
            }

            let batch = Arc::new(self.make_batch());
            self.last_batch = Some(Arc::downgrade(&batch));
            self.batch_index += 1;
            std::task::Poll::Ready(Some(Ok((*batch).clone())))
        }
    }

    impl common_recordbatch::RecordBatchStream for LazyDropCheckingStream {
        fn schema(&self) -> SchemaRef {
            self.schema.clone()
        }

        fn output_ordering(&self) -> Option<&[common_recordbatch::OrderOption]> {
            None
        }

        fn metrics(&self) -> Option<common_recordbatch::adapter::RecordBatchMetrics> {
            None
        }
    }

    #[tokio::test]
    async fn stream_drops_each_batch_before_polling_next() {
        let schema = Arc::new(Schema::new(vec![
            ColumnSchema::new(
                "timestamp",
                ConcreteDataType::timestamp_millisecond_datatype(),
                false,
            ),
            ColumnSchema::new("host", ConcreteDataType::string_datatype(), true),
            ColumnSchema::new("value", ConcreteDataType::float64_datatype(), false),
        ]));
        let stream = LazyDropCheckingStream::new(schema);

        let response = PrometheusJsonResponse::consume_stream_to_data(
            Box::pin(stream),
            None,
            ValueType::Matrix,
        )
        .await;

        assert!(matches!(
            response.unwrap(),
            PrometheusResponse::PromData(PromData {
                result: PromQueryResult::Matrix(series),
                ..
            }) if series.len() == 1 && series[0].values.len() == 3
        ));
    }

    #[test]
    fn append_query_response_keeps_the_first_error() {
        let success = || {
            PrometheusJsonResponse::success(PrometheusResponse::PromData(PromData {
                result_type: "vector".to_string(),
                result: PromQueryResult::Vector(Vec::new()),
            }))
        };
        let error = |error_type, message| PrometheusJsonResponse::error(error_type, message);

        let mut response = error(StatusCode::Unsupported, "first");
        response.warnings = Some(vec!["first warning".to_string()]);
        let mut other = success();
        other.infos = Some(vec!["other info".to_string()]);
        response.append_query_response(other);
        assert_eq!(Some("first".to_string()), response.error);
        assert_eq!(Some(StatusCode::Unsupported), response.status_code);
        assert!(matches!(response.data, PrometheusResponse::None));
        assert_eq!(response.warnings, Some(vec!["first warning".to_string()]));
        assert_eq!(response.infos, Some(vec!["other info".to_string()]));

        let mut response = success();
        response.warnings = Some(vec!["left warning".to_string()]);
        response
            .resp_metrics
            .insert("metric".to_string(), serde_json::Value::from(1));
        let mut other = error(StatusCode::InvalidArguments, "last");
        other.warnings = Some(vec!["right warning".to_string()]);
        other.infos = Some(vec!["last info".to_string()]);
        response.append_query_response(other);
        assert_eq!(Some("last".to_string()), response.error);
        assert_eq!(Some(StatusCode::InvalidArguments), response.status_code);
        assert!(matches!(response.data, PrometheusResponse::None));
        assert!(response.resp_metrics.is_empty());
        assert_eq!(
            response.warnings,
            Some(vec![
                "left warning".to_string(),
                "right warning".to_string()
            ])
        );
        assert_eq!(response.infos, Some(vec!["last info".to_string()]));

        let mut response = error(StatusCode::Unsupported, "first");
        response.infos = Some(vec!["first info".to_string()]);
        let mut other = error(StatusCode::InvalidArguments, "last");
        other.infos = Some(vec!["first info".to_string(), "last info".to_string()]);
        response.append_query_response(other);
        assert_eq!(Some("first".to_string()), response.error);
        assert_eq!(Some(StatusCode::Unsupported), response.status_code);
        assert!(matches!(response.data, PrometheusResponse::None));
        assert_eq!(
            response.infos,
            Some(vec!["first info".to_string(), "last info".to_string()])
        );
    }

    #[tokio::test]
    async fn query_response_preserves_and_merges_promql_annotations() {
        let query_id = "query_response_preserves_and_merges_promql_annotations";
        let left = promql_annotation_collector(query_id);
        left.record_warning("shared warning");
        left.record_info("left info");
        let mut response = PrometheusJsonResponse::from_query_result(
            Ok(Output::new_with_record_batches(RecordBatches::empty())),
            None,
            ValueType::Vector,
            Some(left),
        )
        .await;

        let right = PromqlAnnotationCollector::default();
        right.record_warning("shared warning");
        right.record_info("right info");
        let mut other = PrometheusJsonResponse::success(PrometheusResponse::None);
        other.append_promql_annotations(&right);
        response.append_query_response(other);

        assert_eq!(response.warnings, Some(vec!["shared warning".to_string()]));
        assert_eq!(
            response.infos,
            Some(vec!["left info".to_string(), "right info".to_string()])
        );
        let json = serde_json::to_value(response).unwrap();
        assert_eq!(json["warnings"], serde_json::json!(["shared warning"]));
        assert_eq!(
            json["infos"],
            serde_json::json!(["left info", "right info"])
        );
    }

    fn sample_histogram() -> NativeHistogram {
        NativeHistogram {
            schema: 0,
            zero_threshold: 0.001,
            sum: 3.0,
            reset_hint: CounterResetHint::Unknown,
            start_timestamp: Some(0),
            custom_values: vec![],
            positive_spans: vec![Span {
                offset: 0,
                length: 1,
            }],
            negative_spans: vec![],
            count: 2.0,
            zero_count: 1.0,
            positive_buckets: vec![1.0],
            negative_buckets: vec![],
        }
    }

    fn histogram_vector(values: &[Option<NativeHistogram>]) -> VectorRef {
        let histogram_array = build_histogram_array(values);
        let histogram_array = histogram_array
            .as_any()
            .downcast_ref::<StructArray>()
            .unwrap()
            .clone();
        let ConcreteDataType::Struct(histogram_type) = native_histogram_value_type().clone() else {
            unreachable!("native histogram type must be a struct")
        };
        Arc::new(StructVector::try_new(histogram_type, histogram_array).unwrap())
    }

    #[test]
    fn format_prometheus_sample_value_uses_ryu_for_finite_values() {
        let values = [
            1.5,
            0.1,
            1.0,
            0.0,
            -0.0,
            100.0,
            1e-6,
            1e-7,
            1e21,
            1e30,
            f64::MAX,
            f64::MIN_POSITIVE,
        ];

        for value in values {
            let output = format_prometheus_sample_value(value);
            assert_eq!(output.parse::<f64>().unwrap().to_bits(), value.to_bits());
        }

        // Representative integral values use ryu's explicit .0 form.
        assert_eq!(format_prometheus_sample_value(1.0), "1.0");
        assert_eq!(format_prometheus_sample_value(-0.0), "-0.0");
        assert_eq!(format_prometheus_sample_value(100.0), "100.0");
        assert_eq!(format_prometheus_sample_value(1e-6), "1e-6");
        assert_eq!(format_prometheus_sample_value(1e-7), "1e-7");
        assert_eq!(format_prometheus_sample_value(1e21), "1e21");

        // These known shortest-roundtrip tie cases have different text but
        // remain numerically equivalent to Rust's representation.
        for value in [
            f64::from_bits(0x42374876e8000400),
            f64::from_bits(0x3ff0000800000000),
            f64::from_bits(0x430a8e5672bc7312),
        ] {
            let ryu_output = format_prometheus_sample_value(value);
            let std_output = value.to_string();
            assert_ne!(ryu_output, std_output);
            assert_eq!(ryu_output.parse::<f64>().unwrap(), value);
            assert_eq!(std_output.parse::<f64>().unwrap(), value);
        }
    }

    #[test]
    fn format_prometheus_sample_value_spells_nonfinite_values_like_prometheus() {
        assert_eq!(format_prometheus_sample_value(f64::NAN), "NaN");
        assert_eq!(format_prometheus_sample_value(f64::INFINITY), "+Inf");
        assert_eq!(format_prometheus_sample_value(f64::NEG_INFINITY), "-Inf");

        // Parsing a NaN does not preserve its payload bits, so NaN is checked
        // by its required semantic spelling rather than by to_bits().
        assert!(
            format_prometheus_sample_value(f64::NAN)
                .parse::<f64>()
                .unwrap()
                .is_nan()
        );
    }

    #[test]
    fn sample_value_serialization_matches_eager_formatting() {
        let mut values = vec![
            0.0,
            -0.0,
            f64::MAX,
            f64::MIN,
            f64::MIN_POSITIVE,
            f64::from_bits(1),
            1e-7,
            1e21,
            f64::NAN,
            f64::INFINITY,
            f64::NEG_INFINITY,
        ];
        let mut bits = 0x1234_5678_9876_5432_u64;
        for _ in 0..1000 {
            bits ^= bits << 13;
            bits ^= bits >> 7;
            bits ^= bits << 17;
            values.push(f64::from_bits(bits));
        }
        for value in values {
            assert_eq!(
                serde_json::to_string(&PromSampleValue::Number(value)).unwrap(),
                serde_json::to_string(&format_prometheus_sample_value(value)).unwrap()
            );
        }
        for value in ["1.00", "+Inf", "-0", "NaN", "not-a-number", "", "\"\\\n"] {
            let json = serde_json::to_string(value).unwrap();
            let parsed: PromSampleValue = serde_json::from_str(&json).unwrap();
            assert_eq!(serde_json::to_string(&parsed).unwrap(), json);
        }
        for value in ["1", "null", "true", "[]", "{}"] {
            assert!(serde_json::from_str::<PromSampleValue>(value).is_err());
        }
    }

    #[tokio::test]
    async fn matrix_response_body_matches_eagerly_formatted_json() {
        let schema = Arc::new(Schema::new(vec![
            ColumnSchema::new(
                "timestamp",
                ConcreteDataType::timestamp_millisecond_datatype(),
                false,
            ),
            ColumnSchema::new("host", ConcreteDataType::string_datatype(), false),
            ColumnSchema::new("value", ConcreteDataType::float64_datatype(), false),
        ]));
        let batches = RecordBatches::try_new(
            schema.clone(),
            vec![
                RecordBatch::new(
                    schema,
                    vec![
                        Arc::new(TimestampMillisecondVector::from_values([
                            1000, 2000, 3000, 4000, 5000,
                        ])) as _,
                        Arc::new(StringVector::from(vec![Some("a"); 5])) as _,
                        Arc::new(Float64Vector::from_values([
                            -0.0,
                            f64::NAN,
                            1e-7,
                            f64::INFINITY,
                            f64::NEG_INFINITY,
                        ])) as _,
                    ],
                )
                .unwrap(),
            ],
        )
        .unwrap();
        let actual = PrometheusJsonResponse::from_query_result(
            Ok(Output::new_with_record_batches(batches)),
            None,
            ValueType::Matrix,
            None,
        )
        .await;
        // Deserializing the expectation yields `PromSampleValue::Text`, so this
        // compares the deferred numeric encoding against eagerly built strings.
        let expected: PrometheusJsonResponse = serde_json::from_value(serde_json::json!({
            "status": "success",
            "data": {"resultType": "matrix", "result": [{
                "metric": {"host": "a"},
                "values": [[1.0, "-0.0"], [2.0, "NaN"], [3.0, "1e-7"], [4.0, "+Inf"], [5.0, "-Inf"]]
            }]}
        }))
        .unwrap();
        assert_eq!(
            serde_json::to_string(&actual).unwrap(),
            serde_json::to_string(&expected).unwrap()
        );
    }

    #[test]
    fn matrix_response_preserves_ordinary_nan_and_filters_stale_markers() {
        let schema = Arc::new(Schema::new(vec![
            ColumnSchema::new(
                "timestamp",
                ConcreteDataType::timestamp_millisecond_datatype(),
                false,
            ),
            ColumnSchema::new("value", ConcreteDataType::float64_datatype(), true),
        ]));
        let batch = RecordBatch::new(
            schema.clone(),
            vec![
                Arc::new(TimestampMillisecondVector::from_vec(vec![
                    1_000, 2_000, 3_000, 4_000,
                ])) as _,
                Arc::new(Float64Vector::from(vec![
                    Some(1.0),
                    Some(f64::from_bits(0x7ff8_0000_0000_0000)),
                    Some(f64::from_bits(0x7ff0_0000_0000_0002)),
                    None,
                ])) as _,
            ],
        )
        .unwrap();
        let batches = RecordBatches::try_new(schema, vec![batch]).unwrap();

        let response =
            PrometheusJsonResponse::record_batches_to_data(batches, None, ValueType::Matrix)
                .unwrap();
        let PrometheusResponse::PromData(data) = response else {
            panic!("expected Prometheus data response");
        };
        let PromQueryResult::Matrix(series) = data.result else {
            panic!("expected matrix result");
        };

        assert_eq!(series.len(), 1);
        assert_eq!(
            serde_json::to_value(&series[0].values).unwrap(),
            serde_json::json!([[1.0, "1.0"], [2.0, "NaN"]])
        );
    }

    #[test]
    fn record_batches_to_data_formats_values_with_ryu() {
        let schema = Arc::new(Schema::new(vec![
            ColumnSchema::new(
                "timestamp",
                ConcreteDataType::timestamp_millisecond_datatype(),
                false,
            ),
            ColumnSchema::new("value", ConcreteDataType::float64_datatype(), true),
        ]));
        let batch = RecordBatch::new(
            schema.clone(),
            vec![
                Arc::new(TimestampMillisecondVector::from_vec(vec![
                    1_000, 2_000, 3_000, 4_000, 5_000, 6_000,
                ])) as _,
                Arc::new(Float64Vector::from(vec![
                    Some(0.0),
                    Some(-0.0),
                    Some(1.25),
                    Some(1e30),
                    Some(1e-7),
                    Some(f64::MAX),
                ])) as _,
            ],
        )
        .unwrap();
        let batches = RecordBatches::try_new(schema, vec![batch]).unwrap();

        let response =
            PrometheusJsonResponse::record_batches_to_data(batches, None, ValueType::Matrix)
                .unwrap();
        let PrometheusResponse::PromData(PromData {
            result: PromQueryResult::Matrix(series),
            ..
        }) = response
        else {
            panic!("expected matrix response");
        };

        assert_eq!(series.len(), 1);
        let input_values = [0.0, -0.0, 1.25, 1e30, 1e-7, f64::MAX];
        // Keep this expected-value generation independent from the production
        // formatter while still asserting the Arrow/batch-to-Prometheus path.
        let expected = input_values
            .into_iter()
            .enumerate()
            .map(|(index, value)| {
                let expected_value = if value.is_finite() {
                    let mut buffer = Buffer::new();
                    buffer.format_finite(value).to_string()
                } else {
                    value.to_string()
                };
                ((index + 1) as f64, expected_value)
            })
            .collect::<Vec<_>>();
        assert_eq!(
            serde_json::to_value(&series[0].values).unwrap(),
            serde_json::to_value(expected).unwrap()
        );
    }

    #[test]
    fn record_batches_to_data_formats_nonfinite_values() {
        let schema = Arc::new(Schema::new(vec![
            ColumnSchema::new(
                "timestamp",
                ConcreteDataType::timestamp_millisecond_datatype(),
                false,
            ),
            ColumnSchema::new("value", ConcreteDataType::float64_datatype(), true),
        ]));
        let batch = RecordBatch::new(
            schema.clone(),
            vec![
                Arc::new(TimestampMillisecondVector::from_vec(vec![
                    1_000, 2_000, 3_000,
                ])) as _,
                Arc::new(Float64Vector::from(vec![
                    Some(f64::INFINITY),
                    Some(f64::NEG_INFINITY),
                    Some(f64::NAN),
                ])) as _,
            ],
        )
        .unwrap();
        let batches = RecordBatches::try_new(schema, vec![batch]).unwrap();

        let response =
            PrometheusJsonResponse::record_batches_to_data(batches, None, ValueType::Matrix)
                .unwrap();
        let PrometheusResponse::PromData(PromData {
            result: PromQueryResult::Matrix(series),
            ..
        }) = response
        else {
            panic!("expected matrix response");
        };

        assert_eq!(series.len(), 1);
        assert_eq!(
            serde_json::to_value(&series[0].values).unwrap(),
            serde_json::json!([[1.0, "+Inf"], [2.0, "-Inf"], [3.0, "NaN"]])
        );
    }

    #[test]
    fn record_batches_to_data_groups_clustered_series() {
        // Rows are clustered by series (a, b, a, a, b, c) and `a` is revisited
        // after `b`. The result must keep the first-occurrence order and
        // accumulate values per series.
        let schema = Arc::new(Schema::new(vec![
            ColumnSchema::new(
                "timestamp",
                ConcreteDataType::timestamp_millisecond_datatype(),
                false,
            ),
            ColumnSchema::new("host", ConcreteDataType::string_datatype(), false),
            ColumnSchema::new("value", ConcreteDataType::float64_datatype(), true),
        ]));
        let batch = RecordBatch::new(
            schema.clone(),
            vec![
                Arc::new(TimestampMillisecondVector::from_vec(vec![
                    1_000, 2_000, 3_000, 4_000, 5_000, 6_000,
                ])) as _,
                Arc::new(StringVector::from(vec![
                    Some("a"),
                    Some("b"),
                    Some("a"),
                    Some("a"),
                    Some("b"),
                    Some("c"),
                ])) as _,
                Arc::new(Float64Vector::from(vec![
                    Some(1.0),
                    Some(2.0),
                    Some(3.0),
                    Some(4.0),
                    Some(5.0),
                    Some(6.0),
                ])) as _,
            ],
        )
        .unwrap();
        let batches = RecordBatches::try_new(schema, vec![batch]).unwrap();

        let response = PrometheusJsonResponse::record_batches_to_data(
            batches,
            Some("metric".to_string()),
            ValueType::Vector,
        )
        .unwrap();
        let PrometheusResponse::PromData(PromData {
            result: PromQueryResult::Vector(series),
            ..
        }) = response
        else {
            panic!("expected vector response");
        };

        assert_eq!(series.len(), 3);
        // Output order is first-occurrence order: a, b, c.
        assert_eq!(
            series
                .iter()
                .map(|series| series.metric["host"].as_str())
                .collect::<Vec<_>>(),
            vec!["a", "b", "c"]
        );
        // Vector results keep the last sample of each series.
        assert_eq!(series[0].value, Some((4.0, "4.0".to_string())));
        assert_eq!(series[1].value, Some((5.0, "5.0".to_string())));
        assert_eq!(series[2].value, Some((6.0, "6.0".to_string())));
    }

    #[test]
    fn label_strategy_switches_preserve_all_rows_when_probes_miss_changes() {
        let schema = Arc::new(Schema::new(vec![
            ColumnSchema::new(
                "timestamp",
                ConcreteDataType::timestamp_millisecond_datatype(),
                false,
            ),
            ColumnSchema::new("host", ConcreteDataType::string_datatype(), false),
            ColumnSchema::new("value", ConcreteDataType::float64_datatype(), false),
        ]));
        let mut batches = Vec::new();
        let mut expected = BTreeMap::<String, Vec<(f64, PromSampleValue)>>::new();
        for layout in 0..3 {
            let labels = (0..1024)
                .map(|row| {
                    let alternating = match layout {
                        0 => true,
                        1 => row < 64,
                        _ => row >= 64,
                    };
                    if alternating && row % 2 != 0 {
                        "b"
                    } else {
                        "a"
                    }
                })
                .collect::<Vec<_>>();
            for (row, label) in labels.iter().enumerate() {
                let value = (layout * 1024 + row) as f64;
                expected
                    .entry((*label).to_string())
                    .or_default()
                    .push((value, PromSampleValue::Number(value)));
            }
            let batch = RecordBatch::new(
                schema.clone(),
                vec![
                    Arc::new(TimestampMillisecondVector::from_values(
                        (0..1024).map(|row| (layout * 1024 + row) as i64 * 1000),
                    )) as _,
                    Arc::new(StringVector::from(
                        labels.into_iter().map(Some).collect::<Vec<_>>(),
                    )) as _,
                    Arc::new(Float64Vector::from(
                        (0..1024)
                            .map(|row| Some((layout * 1024 + row) as f64))
                            .collect::<Vec<_>>(),
                    )) as _,
                ],
            )
            .unwrap();
            // The middle batch alternates only over a prefix the probes miss,
            // so it takes the run path even though most rows are not runs.
            assert_eq!(
                prefer_label_runs(&[batch.column(1)], batch.num_rows()),
                layout == 1
            );
            batches.push(batch);
        }
        let response = PrometheusJsonResponse::record_batches_to_data(
            RecordBatches::try_new(schema, batches).unwrap(),
            None,
            ValueType::Matrix,
        )
        .unwrap();
        let PrometheusResponse::PromData(PromData {
            result: PromQueryResult::Matrix(series),
            ..
        }) = response
        else {
            panic!("expected matrix response");
        };
        assert_eq!(series.len(), expected.len());
        for series in series {
            assert_eq!(series.metric.len(), 1);
            assert!(series.histograms.is_empty());
            assert_eq!(
                series.values,
                expected.remove(&series.metric["host"]).unwrap()
            );
        }
        assert!(expected.is_empty());
    }

    #[test]
    fn label_runs_keep_null_and_empty_labels_apart_across_batches() {
        let schema = Arc::new(Schema::new(vec![
            ColumnSchema::new(
                "timestamp",
                ConcreteDataType::timestamp_millisecond_datatype(),
                false,
            ),
            ColumnSchema::new("host", ConcreteDataType::string_datatype(), true),
            ColumnSchema::new("rack", ConcreteDataType::string_datatype(), true),
            ColumnSchema::new("value", ConcreteDataType::float64_datatype(), false),
        ]));
        // Two batches of two runs each, with only `rack` changing: a null label
        // and an empty one must not share a run, and the run opening the second
        // batch continues the series that ended the first one.
        let mut batches = Vec::new();
        let mut expected = vec![Vec::new(), Vec::new()];
        for (batch_index, leading_null) in [true, false].into_iter().enumerate() {
            let mut racks = Vec::new();
            let mut values = Vec::new();
            for row in 0..1024 {
                let value = (batch_index * 1024 + row) as f64;
                let null_rack = (row < 512) == leading_null;
                racks.push((!null_rack).then_some(""));
                values.push(Some(value));
                expected[usize::from(!null_rack)].push((value, PromSampleValue::Number(value)));
            }
            batches.push(
                RecordBatch::new(
                    schema.clone(),
                    vec![
                        Arc::new(TimestampMillisecondVector::from_values(
                            values.iter().map(|value| value.unwrap() as i64 * 1000),
                        )) as _,
                        Arc::new(StringVector::from(vec![Some("a"); 1024])) as _,
                        Arc::new(StringVector::from(racks)) as _,
                        Arc::new(Float64Vector::from(values)) as _,
                    ],
                )
                .unwrap(),
            );
        }
        for batch in &batches {
            assert!(prefer_label_runs(
                &[batch.column(1), batch.column(2)],
                batch.num_rows()
            ));
        }
        for series in &mut expected {
            series.sort_by(|left, right| left.0.total_cmp(&right.0));
        }

        let response = PrometheusJsonResponse::record_batches_to_data(
            RecordBatches::try_new(schema, batches).unwrap(),
            None,
            ValueType::Matrix,
        )
        .unwrap();
        let PrometheusResponse::PromData(PromData {
            result: PromQueryResult::Matrix(series),
            ..
        }) = response
        else {
            panic!("expected matrix response");
        };
        assert_eq!(series.len(), 2);
        assert_eq!(
            series[0].metric,
            BTreeMap::from([("host".into(), "a".into())])
        );
        assert_eq!(series[0].values, expected[0]);
        assert_eq!(
            series[1].metric,
            BTreeMap::from([("host".into(), "a".into()), ("rack".into(), "".into())])
        );
        assert_eq!(series[1].values, expected[1]);
    }

    #[test]
    fn matrix_response_is_independent_of_input_row_order() {
        // Range queries run without the plan's output sort, so this function sees
        // series interleaved across batches with timestamps out of order. The
        // serialized matrix must be the same either way.
        let schema = Arc::new(Schema::new(vec![
            ColumnSchema::new(
                "timestamp",
                ConcreteDataType::timestamp_millisecond_datatype(),
                false,
            ),
            ColumnSchema::new("host", ConcreteDataType::string_datatype(), true),
            ColumnSchema::new("rack", ConcreteDataType::string_datatype(), true),
            ColumnSchema::new("value", ConcreteDataType::float64_datatype(), true),
            ColumnSchema::new("histogram", native_histogram_value_type().clone(), true),
        ]));
        let histogram = |sum: f64| NativeHistogram {
            sum,
            ..sample_histogram()
        };
        // timestamp, host, rack, float value, histogram value
        type Row = (
            i64,
            Option<&'static str>,
            Option<&'static str>,
            Option<f64>,
            Option<NativeHistogram>,
        );
        let rows: Vec<Row> = vec![
            (1_000, Some("a"), Some("r"), Some(1.0), None),
            (3_000, Some("a"), Some("r"), Some(3.0), None),
            (2_000, Some("a"), Some("r"), Some(2.0), None),
            (5_000, Some("a"), None, Some(5.0), None),
            (4_000, Some("a"), None, Some(4.0), None),
            (7_000, Some(""), None, Some(7.0), None),
            (8_000, None, None, Some(8.0), None),
            (6_000, None, None, Some(6.0), None),
            (2_000, Some("h"), None, None, Some(histogram(20.0))),
            (1_000, Some("h"), None, None, Some(histogram(10.0))),
        ];
        let matrix = |order: &[usize], splits: &[usize]| {
            let batch = RecordBatch::new(
                schema.clone(),
                vec![
                    Arc::new(TimestampMillisecondVector::from_vec(
                        order.iter().map(|&row| rows[row].0).collect(),
                    )) as _,
                    Arc::new(StringVector::from(
                        order.iter().map(|&row| rows[row].1).collect::<Vec<_>>(),
                    )) as _,
                    Arc::new(StringVector::from(
                        order.iter().map(|&row| rows[row].2).collect::<Vec<_>>(),
                    )) as _,
                    Arc::new(Float64Vector::from(
                        order.iter().map(|&row| rows[row].3).collect::<Vec<_>>(),
                    )) as _,
                    histogram_vector(
                        &order
                            .iter()
                            .map(|&row| rows[row].4.clone())
                            .collect::<Vec<_>>(),
                    ),
                ],
            )
            .unwrap();
            let mut batches = Vec::new();
            let mut start = 0;
            for &end in splits.iter().chain(std::iter::once(&order.len())) {
                batches.push(batch.slice(start, end - start).unwrap());
                start = end;
            }
            let response = PrometheusJsonResponse::record_batches_to_data(
                RecordBatches::try_new(schema.clone(), batches).unwrap(),
                Some("metric".to_string()),
                ValueType::Matrix,
            )
            .unwrap();
            let PrometheusResponse::PromData(PromData {
                result: PromQueryResult::Matrix(series),
                ..
            }) = response
            else {
                panic!("expected matrix response");
            };
            series
        };

        let clustered = matrix(&[0, 2, 1, 4, 3, 5, 7, 6, 9, 8], &[5]);
        let interleaved = matrix(&[8, 5, 1, 6, 0, 3, 9, 2, 7, 4], &[3, 6]);
        assert_eq!(
            serde_json::to_value(&interleaved).unwrap(),
            serde_json::to_value(&clustered).unwrap()
        );

        // Pin the canonical arrangement itself, not only its stability.
        assert_eq!(
            serde_json::to_value(&clustered[..4]).unwrap(),
            serde_json::json!([
                {"metric": {"__name__": "metric"}, "values": [[6.0, "6.0"], [8.0, "8.0"]]},
                {"metric": {"__name__": "metric", "host": ""}, "values": [[7.0, "7.0"]]},
                {"metric": {"__name__": "metric", "host": "a"},
                 "values": [[4.0, "4.0"], [5.0, "5.0"]]},
                {"metric": {"__name__": "metric", "host": "a", "rack": "r"},
                 "values": [[1.0, "1.0"], [2.0, "2.0"], [3.0, "3.0"]]},
            ])
        );
        assert_eq!(clustered[4].metric["host"], "h");
        assert_eq!(
            clustered[4]
                .histograms
                .iter()
                .map(|(timestamp, histogram)| (*timestamp, histogram.sum.as_str()))
                .collect::<Vec<_>>(),
            vec![(1.0, "10"), (2.0, "20")]
        );
    }

    #[test]
    fn record_batches_to_data_preserves_mixed_float_and_histogram_rows() {
        let schema = Arc::new(Schema::new(vec![
            ColumnSchema::new(
                "timestamp",
                ConcreteDataType::timestamp_millisecond_datatype(),
                false,
            ),
            ColumnSchema::new("kind", ConcreteDataType::string_datatype(), false),
            ColumnSchema::new("float", ConcreteDataType::float64_datatype(), true),
            ColumnSchema::new("histogram", native_histogram_value_type().clone(), true),
        ]));
        let batch = RecordBatch::new(
            schema.clone(),
            vec![
                Arc::new(TimestampMillisecondVector::from_values([1_000, 1_000])) as _,
                Arc::new(StringVector::from(vec![Some("float"), Some("histogram")])) as _,
                Arc::new(Float64Vector::from(vec![Some(1.25), None])) as _,
                histogram_vector(&[None, Some(sample_histogram())]),
            ],
        )
        .unwrap();
        let batches = RecordBatches::try_new(schema, vec![batch]).unwrap();

        let response = PrometheusJsonResponse::record_batches_to_data(
            batches,
            Some("mixed_metric".to_string()),
            ValueType::Vector,
        )
        .unwrap();
        let PrometheusResponse::PromData(PromData {
            result: PromQueryResult::Vector(series),
            ..
        }) = response
        else {
            panic!("expected vector response");
        };

        assert_eq!(series.len(), 2);
        let float = series
            .iter()
            .find(|series| series.metric["kind"] == "float")
            .unwrap();
        assert_eq!(float.value, Some((1.0, "1.25".to_string())));
        assert!(float.histogram.is_none());

        let histogram = series
            .iter()
            .find(|series| series.metric["kind"] == "histogram")
            .unwrap();
        assert!(histogram.value.is_none());
        let (timestamp, histogram) = histogram.histogram.as_ref().unwrap();
        assert_eq!(*timestamp, 1.0);
        assert_eq!(histogram.count, "2");
        assert_eq!(histogram.sum, "3");
    }

    #[test]
    fn label_replace_with_utf8view_labels_does_not_panic() {
        // A PromQL `label_replace` query produces its new label through DataFusion's
        // `regexp_replace`, whose output materializes as a `Utf8View` array even when
        // the source label is a plain `Utf8`. Serializing such labels must not assume
        // the column is a `StringArray`.
        let schema = Arc::new(Schema::new(vec![
            ColumnSchema::new(
                "timestamp",
                ConcreteDataType::timestamp_millisecond_datatype(),
                false,
            ),
            ColumnSchema::new("host", ConcreteDataType::string_datatype(), false),
            ColumnSchema::new("host_copy", ConcreteDataType::utf8_view_datatype(), false),
            ColumnSchema::new("value", ConcreteDataType::float64_datatype(), true),
        ]));
        let batch = RecordBatch::new(
            schema.clone(),
            vec![
                Arc::new(TimestampMillisecondVector::from_values([1_000])) as _,
                Arc::new(StringVector::from(vec![Some("server-01")])) as _,
                Arc::new(StringVector::from(StringViewArray::from(vec![Some(
                    "server-01",
                )]))) as _,
                Arc::new(Float64Vector::from(vec![Some(1.0)])) as _,
            ],
        )
        .unwrap();
        let batches = RecordBatches::try_new(schema, vec![batch]).unwrap();

        let response = PrometheusJsonResponse::record_batches_to_data(
            batches,
            Some("label_replace_repro".to_string()),
            ValueType::Vector,
        )
        .unwrap();
        let PrometheusResponse::PromData(PromData {
            result: PromQueryResult::Vector(series),
            ..
        }) = response
        else {
            panic!("expected vector response");
        };

        assert_eq!(series.len(), 1);
        assert_eq!(series[0].metric["__name__"], "label_replace_repro");
        assert_eq!(series[0].metric["host"], "server-01");
        assert_eq!(series[0].metric["host_copy"], "server-01");
        assert_eq!(series[0].value, Some((1.0, "1.0".to_string())));
    }

    #[test]
    fn matrix_response_preserves_ordinary_histogram_nan_and_filters_stale_marker() {
        let schema = Arc::new(Schema::new(vec![
            ColumnSchema::new(
                "timestamp",
                ConcreteDataType::timestamp_millisecond_datatype(),
                false,
            ),
            ColumnSchema::new("histogram", native_histogram_value_type().clone(), true),
        ]));
        let mut ordinary_nan = sample_histogram();
        ordinary_nan.sum = f64::NAN;
        let mut stale = sample_histogram();
        stale.sum = f64::from_bits(PROMETHEUS_STALE_NAN_BITS);
        let batch = RecordBatch::new(
            schema.clone(),
            vec![
                Arc::new(TimestampMillisecondVector::from_values([1_000, 2_000])) as _,
                histogram_vector(&[Some(ordinary_nan), Some(stale)]),
            ],
        )
        .unwrap();
        let batches = RecordBatches::try_new(schema, vec![batch]).unwrap();

        let response =
            PrometheusJsonResponse::record_batches_to_data(batches, None, ValueType::Matrix)
                .unwrap();
        let PrometheusResponse::PromData(PromData {
            result: PromQueryResult::Matrix(series),
            ..
        }) = response
        else {
            panic!("expected matrix response");
        };

        assert_eq!(series.len(), 1);
        assert_eq!(series[0].histograms.len(), 1);
        assert_eq!(series[0].histograms[0].0, 1.0);
        assert_eq!(series[0].histograms[0].1.sum, "NaN");
    }

    #[test]
    fn native_histogram_json_closes_custom_bucket_zero() {
        let mut histogram = sample_histogram();
        histogram.schema = CUSTOM_BUCKETS_SCHEMA;
        histogram.zero_threshold = 0.0;
        histogram.custom_values = vec![1.0];
        histogram.positive_spans = vec![Span {
            offset: 0,
            length: 1,
        }];
        histogram.count = 1.0;
        histogram.sum = 0.0;
        histogram.zero_count = 0.0;

        let json = serde_json::to_value(prometheus_native_histogram(&histogram).unwrap()).unwrap();
        assert_eq!(json["buckets"], serde_json::json!([[3, "-Inf", "1", "1"]]));
    }

    /// The rows of an `or` result, as the plan above them produces them: the time index, the
    /// column declaring each row's metric name, the union of both sides' labels, and the value.
    fn or_batches() -> RecordBatches {
        let name = || {
            ColumnSchema::new(
                "__promql_or_name_0",
                ConcreteDataType::string_datatype(),
                true,
            )
            .with_metric_name(true)
        };
        let schema = Arc::new(Schema::new(vec![
            ColumnSchema::new(
                "timestamp",
                ConcreteDataType::timestamp_millisecond_datatype(),
                false,
            ),
            name(),
            ColumnSchema::new("host", ConcreteDataType::string_datatype(), true),
            ColumnSchema::new("kind", ConcreteDataType::string_datatype(), true),
            ColumnSchema::new("site", ConcreteDataType::string_datatype(), true),
            ColumnSchema::new("value", ConcreteDataType::float64_datatype(), true),
        ]));
        // `left_metric{host="a",kind="x"}=10`, `left_metric{host="b",kind="y"}=20`,
        // `right_metric{host="a",site="z1"}=2` and `right_metric{host="c",site="z2"}=4`. A side
        // that does not carry a label of the other side leaves it null, and a null label is absent.
        let batch = RecordBatch::new(
            schema.clone(),
            vec![
                Arc::new(TimestampMillisecondVector::from_vec(vec![1_000; 4])) as _,
                Arc::new(StringVector::from(vec![
                    Some("left_metric"),
                    Some("left_metric"),
                    Some("right_metric"),
                    Some("right_metric"),
                ])) as _,
                Arc::new(StringVector::from(vec![
                    Some("a"),
                    Some("b"),
                    Some("a"),
                    Some("c"),
                ])) as _,
                Arc::new(StringVector::from(vec![Some("x"), Some("y"), None, None])) as _,
                Arc::new(StringVector::from(vec![None, None, Some("z1"), Some("z2")])) as _,
                Arc::new(Float64Vector::from(vec![
                    Some(10.0),
                    Some(20.0),
                    Some(2.0),
                    Some(4.0),
                ])) as _,
            ],
        )
        .unwrap();
        RecordBatches::try_new(schema, vec![batch]).unwrap()
    }

    /// A result whose rows report different names keeps each row's own name.
    ///
    /// The statement's own name is passed in as the response layer derives it, and must not be used:
    /// it can only describe one of the two sides.
    #[test]
    fn or_result_names_each_row_after_the_side_it_came_from() {
        let response = PrometheusJsonResponse::record_batches_to_data(
            or_batches(),
            Some("left_metric".to_string()),
            ValueType::Vector,
        )
        .unwrap();
        let PrometheusResponse::PromData(PromData {
            result: PromQueryResult::Vector(series),
            ..
        }) = response
        else {
            panic!("expected vector response");
        };

        assert_eq!(
            serde_json::to_value(&series).unwrap(),
            serde_json::json!([
                {
                    "metric": {"__name__": "left_metric", "host": "a", "kind": "x"},
                    "value": [1.0, "10.0"],
                },
                {
                    "metric": {"__name__": "left_metric", "host": "b", "kind": "y"},
                    "value": [1.0, "20.0"],
                },
                {
                    "metric": {"__name__": "right_metric", "host": "a", "site": "z1"},
                    "value": [1.0, "2.0"],
                },
                {
                    "metric": {"__name__": "right_metric", "host": "c", "site": "z2"},
                    "value": [1.0, "4.0"],
                },
            ])
        );
    }

    /// A row a plan leaves unnamed reports no name at all.
    ///
    /// A declared name column says "this row has no name" with an empty value as well as with a
    /// null, because a plan that carries the name of each row carries it as a string: Prometheus
    /// drops an empty label value, so a row without a name carries no `__name__` label rather than
    /// an empty one. A statement-derived name is not a fallback for such a row: the column is what
    /// names the rows of a plan that declares it.
    #[test]
    fn an_empty_declared_name_reports_no_name() {
        let schema = Arc::new(Schema::new(vec![
            ColumnSchema::new(
                "timestamp",
                ConcreteDataType::timestamp_millisecond_datatype(),
                false,
            ),
            // The column this branch declares: nullable, because a row an operator leaves unnamed
            // has no name, and marked as the name column rather than named after the old internal
            // projection the plan used to carry.
            ColumnSchema::new(METRIC_NAME, ConcreteDataType::string_datatype(), true)
                .with_metric_name(true),
            ColumnSchema::new("host", ConcreteDataType::string_datatype(), true),
            ColumnSchema::new("value", ConcreteDataType::float64_datatype(), true),
        ]));
        let batch = RecordBatch::new(
            schema.clone(),
            vec![
                Arc::new(TimestampMillisecondVector::from_vec(vec![
                    1_000, 1_000, 1_000,
                ])) as _,
                Arc::new(StringVector::from(vec![
                    Some(""),
                    None,
                    Some("other_metric"),
                ])) as _,
                Arc::new(StringVector::from(vec![Some("a"), Some("b"), Some("c")])) as _,
                Arc::new(Float64Vector::from(vec![Some(1.0), Some(2.0), Some(3.0)])) as _,
            ],
        )
        .unwrap();
        let batches = RecordBatches::try_new(schema, vec![batch]).unwrap();

        let response = PrometheusJsonResponse::record_batches_to_data(
            batches,
            Some("left_metric".to_string()),
            ValueType::Vector,
        )
        .unwrap();
        let PrometheusResponse::PromData(PromData {
            result: PromQueryResult::Vector(series),
            ..
        }) = response
        else {
            panic!("expected vector response");
        };

        assert_eq!(
            serde_json::to_value(&series).unwrap(),
            serde_json::json!([
                {"metric": {"host": "a"}, "value": [1.0, "1.0"]},
                {"metric": {"host": "b"}, "value": [1.0, "2.0"]},
                {"metric": {"__name__": "other_metric", "host": "c"}, "value": [1.0, "3.0"]},
            ])
        );
    }

    /// A result that declares no name column is named after the statement, as it always was.
    #[test]
    fn result_without_a_name_column_is_named_after_the_statement() {
        let schema = Arc::new(Schema::new(vec![
            ColumnSchema::new(
                "timestamp",
                ConcreteDataType::timestamp_millisecond_datatype(),
                false,
            ),
            ColumnSchema::new("host", ConcreteDataType::string_datatype(), true),
            ColumnSchema::new("value", ConcreteDataType::float64_datatype(), true),
        ]));
        let batch = RecordBatch::new(
            schema.clone(),
            vec![
                Arc::new(TimestampMillisecondVector::from_vec(vec![1_000])) as _,
                Arc::new(StringVector::from(vec![Some("a")])) as _,
                Arc::new(Float64Vector::from(vec![Some(1.5)])) as _,
            ],
        )
        .unwrap();
        let batches = RecordBatches::try_new(schema, vec![batch]).unwrap();

        let response = PrometheusJsonResponse::record_batches_to_data(
            batches,
            Some("some_metric".to_string()),
            ValueType::Vector,
        )
        .unwrap();
        let PrometheusResponse::PromData(PromData {
            result: PromQueryResult::Vector(series),
            ..
        }) = response
        else {
            panic!("expected vector response");
        };

        assert_eq!(
            serde_json::to_value(&series).unwrap(),
            serde_json::json!([
                {"metric": {"__name__": "some_metric", "host": "a"}, "value": [1.0, "1.5"]},
            ])
        );
    }

    /// A column that happens to be called `__name__` is an ordinary label.
    ///
    /// `count_values("__name__", metric)` generates such a column, and its values are counts rather
    /// than metric names. The declaration is what says a column holds names, so this one keeps
    /// naming the result after the statement and keeps its values as a label.
    #[test]
    fn a_column_called_name_that_is_not_declared_is_an_ordinary_label() {
        let schema = Arc::new(Schema::new(vec![
            ColumnSchema::new(
                "timestamp",
                ConcreteDataType::timestamp_millisecond_datatype(),
                false,
            ),
            ColumnSchema::new("__name__", ConcreteDataType::string_datatype(), false),
            ColumnSchema::new("value", ConcreteDataType::float64_datatype(), true),
        ]));
        let layout = ColumnLayout::infer(&schema).unwrap();
        assert!(
            layout.name_column_index.is_none(),
            "a column that is not declared is not read as the name"
        );
        assert_eq!(vec![1], layout.tag_column_indices);

        let batch = RecordBatch::new(
            schema.clone(),
            vec![
                Arc::new(TimestampMillisecondVector::from_vec(vec![1_000])) as _,
                Arc::new(StringVector::from(vec![Some("5")])) as _,
                Arc::new(Float64Vector::from(vec![Some(5.0)])) as _,
            ],
        )
        .unwrap();
        let batches = RecordBatches::try_new(schema, vec![batch]).unwrap();

        let response = PrometheusJsonResponse::record_batches_to_data(
            batches,
            Some("some_metric".to_string()),
            ValueType::Vector,
        )
        .unwrap();
        let PrometheusResponse::PromData(PromData {
            result: PromQueryResult::Vector(series),
            ..
        }) = response
        else {
            panic!("expected vector response");
        };

        // The generated label is an ordinary label, so it labels the series as it always has: the
        // statement names the series and the label set carries the count.
        assert_eq!(
            serde_json::to_value(&series).unwrap(),
            serde_json::json!([
                {"metric": {"__name__": "5"}, "value": [1.0, "5.0"]},
            ])
        );
    }

    /// A result that declares more than one name column is an error rather than a guess.
    #[test]
    fn more_than_one_name_column_is_an_error() {
        let schema = Arc::new(Schema::new(vec![
            ColumnSchema::new(
                "timestamp",
                ConcreteDataType::timestamp_millisecond_datatype(),
                false,
            ),
            ColumnSchema::new("first_name", ConcreteDataType::string_datatype(), true)
                .with_metric_name(true),
            ColumnSchema::new("second_name", ConcreteDataType::string_datatype(), true)
                .with_metric_name(true),
            ColumnSchema::new("value", ConcreteDataType::float64_datatype(), true),
        ]));

        let error = match ColumnLayout::infer(&schema) {
            Ok(_) => panic!("a result that declares two name columns is an error"),
            Err(error) => error,
        };
        assert!(
            error
                .to_string()
                .contains("more than one metric name column"),
            "{error}"
        );
    }

    /// A declared name column that does not hold strings is an error rather than a guess.
    #[test]
    fn a_name_column_that_is_not_a_string_column_is_an_error() {
        let schema = Arc::new(Schema::new(vec![
            ColumnSchema::new(
                "timestamp",
                ConcreteDataType::timestamp_millisecond_datatype(),
                false,
            ),
            ColumnSchema::new("name", ConcreteDataType::float64_datatype(), true)
                .with_metric_name(true),
            ColumnSchema::new("value", ConcreteDataType::float64_datatype(), true),
        ]));

        let error = match ColumnLayout::infer(&schema) {
            Ok(_) => panic!("a name column that is not a string column is an error"),
            Err(error) => error,
        };
        assert!(
            error.to_string().contains("is not a string column"),
            "{error}"
        );
    }

    #[test]
    fn native_histogram_json_preserves_terminal_finite_bucket() {
        let mut histogram = sample_histogram();
        histogram.positive_spans = vec![Span {
            offset: 1024,
            length: 2,
        }];
        histogram.positive_buckets = vec![1.0, 1.0];
        histogram.zero_count = 0.0;

        let json = serde_json::to_value(prometheus_native_histogram(&histogram).unwrap()).unwrap();
        assert_eq!(
            json["buckets"],
            serde_json::json!([
                [0, 2.0_f64.powi(1023).to_string(), f64::MAX.to_string(), "1"],
                [0, f64::MAX.to_string(), "+Inf", "1"]
            ])
        );
    }

    fn matrix_response(series: Vec<PromSeriesMatrix>) -> PrometheusJsonResponse {
        PrometheusJsonResponse::success(PrometheusResponse::PromData(PromData {
            result_type: "matrix".to_string(),
            result: PromQueryResult::Matrix(series),
        }))
    }

    fn numeric_series(
        host: &str,
        timestamps: impl IntoIterator<Item = f64>,
        value: impl Fn(usize) -> f64,
    ) -> PromSeriesMatrix {
        PromSeriesMatrix {
            metric: BTreeMap::from([("host".to_string(), host.to_string())]),
            values: timestamps
                .into_iter()
                .enumerate()
                .map(|(position, timestamp)| (timestamp, PromSampleValue::Number(value(position))))
                .collect(),
            histograms: Vec::new(),
        }
    }

    fn timestamp_differential_cases() -> Vec<f64> {
        let mut timestamps = vec![
            0.0,
            -0.0,
            1.001,
            0.0005,
            0.000999,
            -1e-7,
            123456789012345.0,
            -1.0,
            -1.5,
            -2.0,
            -4096.0,
            f64::from_bits(1),
            1e21,
            -1e21,
            f64::MAX,
            f64::MIN,
            f64::NAN,
            f64::INFINITY,
            f64::NEG_INFINITY,
            4_294_967_295.0,
            4_294_967_295.999,
            f64::from_bits(0x41ef_ffff_ffff_ffff),
            4_294_967_296.0,
            f64::from_bits(0x41f0_0000_0000_0001),
        ];
        timestamps.extend((0..1000_i64).map(|millis| millis as f64 / 1000.0));
        timestamps.extend((0..1000_i64).map(|millis| (1_700_000_000_000 + millis) as f64 / 1000.0));
        timestamps
    }

    async fn assert_http_json_matches_serde_json(response: PrometheusJsonResponse) {
        let expected_body = serde_json::to_vec(&response).unwrap();
        let expected_status = response
            .status_code
            .as_ref()
            .map(status_code_to_http_status)
            .unwrap_or(http::StatusCode::OK);
        let expected_metrics = (!response.resp_metrics.is_empty())
            .then(|| serde_json::to_string(&response.resp_metrics).unwrap());
        let response = response.into_response();
        assert_eq!(response.status(), expected_status);
        assert_eq!(
            response.headers()[http::header::CONTENT_TYPE],
            "application/json"
        );
        assert_eq!(
            response
                .headers()
                .get(&GREPTIME_DB_HEADER_METRICS)
                .map(|value| value.to_str().unwrap()),
            expected_metrics.as_deref()
        );
        let body = to_bytes(response.into_body(), usize::MAX).await.unwrap();
        assert_eq!(&body[..], expected_body.as_slice());
    }

    #[test]
    fn timestamp_fast_path_is_conservative() {
        assert_eq!(timestamp_fast_path_millis(0.0), Some(0));
        assert_eq!(
            timestamp_fast_path_millis(1_700_000_000.123),
            Some(1_700_000_000_123)
        );
        assert_eq!(
            timestamp_fast_path_millis(4_294_967_295.999),
            Some(4_294_967_295_999)
        );
        for timestamp in [
            -0.0,
            f64::from_bits(1),
            0.0005,
            f64::NAN,
            f64::INFINITY,
            f64::MAX,
            f64::from_bits(0x41ef_ffff_ffff_ffff),
            4_294_967_296.0,
        ] {
            assert_eq!(timestamp_fast_path_millis(timestamp), None, "{timestamp:?}");
        }
    }

    #[tokio::test]
    async fn matrix_http_json_matches_serde_json_for_timestamp_boundaries_and_fractional_endings() {
        let series = vec![numeric_series(
            "timestamps",
            timestamp_differential_cases(),
            |_| 1.5,
        )];
        assert_http_json_matches_serde_json(matrix_response(series)).await;
    }

    #[tokio::test]
    async fn matrix_http_json_matches_serde_json_for_signed_zero_and_nonfinite() {
        let timestamps = || {
            (0..24).map(|position| match position % 8 {
                0 => f64::NAN,
                1 => f64::INFINITY,
                2 => f64::NEG_INFINITY,
                3 => -0.0,
                4 => 0.0,
                5 => f64::from_bits(1),
                6 => -1e-7,
                _ => 1e21,
            })
        };
        let sample_values = [
            f64::NAN,
            f64::INFINITY,
            f64::NEG_INFINITY,
            -0.0,
            0.0,
            f64::MIN_POSITIVE,
            f64::MAX,
            f64::MIN,
            1.0 / 3.0,
        ];
        let mut other_timestamps = timestamps().collect::<Vec<_>>();
        other_timestamps[0] = f64::from_bits(0x7ff8_0000_0000_0001);
        other_timestamps[1] = 1.0;
        other_timestamps[3] = 0.0;
        let series = vec![
            numeric_series("a", timestamps(), |position| {
                sample_values[position % sample_values.len()]
            }),
            numeric_series("b", other_timestamps, |position| {
                sample_values[(position + 3) % sample_values.len()]
            }),
        ];
        assert_http_json_matches_serde_json(matrix_response(series)).await;
    }

    #[tokio::test]
    async fn matrix_http_json_matches_serde_json_for_escaped_values_and_response_fields() {
        let timestamps = (0..24)
            .map(|position| -1.0 + position as f64 * 0.25)
            .collect::<Vec<_>>();
        let special_text = "quote\" slash\\ newline\n tab\t control\u{0001} unicode λ😀";
        let special_label = "label\" backslash\\ newline\n control\u{001f} λ";
        let text_series = PromSeriesMatrix {
            metric: BTreeMap::from([
                ("weird\"key".to_string(), special_label.to_string()),
                ("normal".to_string(), "ok\\".to_string()),
            ]),
            values: timestamps
                .iter()
                .enumerate()
                .map(|(position, timestamp)| {
                    let text = if position % 2 == 0 {
                        special_text.to_string()
                    } else {
                        format!("value {position}\n\"\\\u{0001}")
                    };
                    (*timestamp, PromSampleValue::Text(text))
                })
                .collect(),
            histograms: Vec::new(),
        };
        let mut response = matrix_response(vec![
            text_series,
            numeric_series("plain", timestamps.iter().copied(), |_| 1.5),
        ]);
        response.status = "error".to_string();
        response.error = Some("query \"failed\"\nline".to_string());
        response.error_type = Some("BadData \\ type".to_string());
        response.warnings = Some(vec!["warn \"one\"".to_string(), "warn\t二".to_string()]);
        response.infos = Some(vec!["info\\path".to_string()]);
        response.status_code = Some(StatusCode::InvalidArguments);
        response.resp_metrics = HashMap::from([("plan".to_string(), Value::from(7))]);
        assert_http_json_matches_serde_json(response).await;
    }

    #[tokio::test]
    async fn matrix_http_json_matches_serde_json_for_native_histograms_and_empty() {
        let histogram = || PromNativeHistogram {
            count: "3".to_string(),
            sum: "-1.5".to_string(),
            buckets: vec![
                (0, "-Inf".to_string(), "0.5".to_string(), "1".to_string()),
                (
                    3,
                    "\"quoted\"".to_string(),
                    "slash\\".to_string(),
                    "line\nbreak".to_string(),
                ),
            ],
        };
        let series = vec![
            PromSeriesMatrix {
                metric: BTreeMap::from([("kind".to_string(), "mixed".to_string())]),
                values: vec![
                    (1.0, PromSampleValue::Number(1.25)),
                    (2.0, PromSampleValue::Number(f64::NAN)),
                ],
                histograms: vec![(1.5, histogram())],
            },
            PromSeriesMatrix {
                metric: BTreeMap::from([("kind".to_string(), "histogram".to_string())]),
                values: Vec::new(),
                histograms: vec![(1.0, histogram()), (2.5, histogram())],
            },
            PromSeriesMatrix::default(),
        ];
        assert_http_json_matches_serde_json(matrix_response(series)).await;
        assert_http_json_matches_serde_json(matrix_response(Vec::new())).await;
    }
}
