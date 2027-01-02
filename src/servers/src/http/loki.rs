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

use std::collections::{BTreeMap, VecDeque};
use std::sync::Arc;
use std::time::Instant;

use api::v1::value::ValueData;
use api::v1::{
    ColumnDataType, ColumnDataTypeExtension, ColumnSchema, JsonTypeExtension, Row,
    RowInsertRequest, Rows, SemanticType, Value as GreptimeValue,
};
use axum::Extension;
use axum::extract::State;
use axum_extra::TypedHeader;
use bytes::Bytes;
use chrono::DateTime;
use common_query::prelude::greptime_timestamp;
use headers::ContentType;
use jsonb::Value;
use lazy_static::lazy_static;
use loki_proto::logproto::{EntryAdapter, LabelPairAdapter, StreamAdapter};
use loki_proto::prost_types::Timestamp as LokiTimestamp;
use pipeline::util::to_pipeline_version;
use pipeline::{
    ContextReq, GreptimePipelineParams, PipelineContext, PipelineDefinition, SchemaInfo,
};
use promql_parser::util::unquote_string;
use prost::Message;
use servers_api::error::{
    DecodeLokiRequestSnafu, DecompressSnappyLokiRequestSnafu, Error, InvalidLokiLabelsSnafu,
    InvalidLokiPayloadSnafu, ParseJsonSnafu, PipelineSnafu, Result, UnsupportedContentTypeSnafu,
};
use session::context::{Channel, QueryContext, QueryContextRef};
use snafu::{OptionExt, ResultExt, ensure};
use snap::raw::Decoder;
use table::requests::{SEMANTIC_SIGNAL_TYPE, SEMANTIC_SOURCE, SIGNAL_TYPE_LOG, SOURCE_LOKI};
use vrl::value::{KeyString, Value as VrlValue};

use crate::http::HttpResponse;
use crate::http::event::{
    JSON_CONTENT_TYPE, LogState, PB_CONTENT_TYPE, PipelineIngestRequest, execute_log_context_req,
};
use crate::http::extractor::{LogTableName, PipelineInfo};
use crate::metrics::{METRIC_LOKI_LOGS_INGESTION_COUNTER, METRIC_LOKI_LOGS_INGESTION_ELAPSED};
use crate::pipeline::run_pipeline;
use crate::query_handler::PipelineHandlerRef;

const LOKI_TABLE_NAME: &str = "loki_logs";
const LOKI_LINE_COLUMN: &str = "line";
const LOKI_STRUCTURED_METADATA_COLUMN: &str = "structured_metadata";

const LOKI_LINE_COLUMN_NAME: &str = "loki_line";

const LOKI_PIPELINE_METADATA_PREFIX: &str = "loki_metadata_";
const LOKI_PIPELINE_LABEL_PREFIX: &str = "loki_label_";

const STREAMS_KEY: &str = "streams";
const LABEL_KEY: &str = "stream";
const LINES_KEY: &str = "values";

lazy_static! {
    static ref LOKI_INIT_SCHEMAS: Vec<ColumnSchema> = vec![
        ColumnSchema {
            column_name: greptime_timestamp().to_string(),
            datatype: ColumnDataType::TimestampNanosecond.into(),
            semantic_type: SemanticType::Timestamp.into(),
            datatype_extension: None,
            options: None,
        },
        ColumnSchema {
            column_name: LOKI_LINE_COLUMN.to_string(),
            datatype: ColumnDataType::String.into(),
            semantic_type: SemanticType::Field.into(),
            datatype_extension: None,
            options: None,
        },
        ColumnSchema {
            column_name: LOKI_STRUCTURED_METADATA_COLUMN.to_string(),
            datatype: ColumnDataType::Binary.into(),
            semantic_type: SemanticType::Field.into(),
            datatype_extension: Some(ColumnDataTypeExtension {
                type_ext: Some(api::v1::column_data_type_extension::TypeExt::JsonType(
                    JsonTypeExtension::JsonBinary.into()
                ))
            }),
            options: None,
        }
    ];
}

#[axum_macros::debug_handler]
pub async fn loki_ingest(
    State(log_state): State<LogState>,
    Extension(mut ctx): Extension<QueryContext>,
    TypedHeader(content_type): TypedHeader<ContentType>,
    LogTableName(table_name): LogTableName,
    pipeline_info: PipelineInfo,
    Extension(memory_limiter): Extension<crate::request_memory_limiter::ServerMemoryLimiter>,
    bytes: Bytes,
) -> Result<HttpResponse> {
    ctx.set_channel(Channel::Loki);
    ctx.set_extension(SEMANTIC_SIGNAL_TYPE, SIGNAL_TYPE_LOG);
    ctx.set_extension(SEMANTIC_SOURCE, SOURCE_LOKI);
    let ctx = Arc::new(ctx);
    let table_name = table_name.unwrap_or_else(|| LOKI_TABLE_NAME.to_string());
    let handler = log_state.log_handler;
    // Preserve the old elapsed metric boundary: it includes parsing, optional
    // pipeline execution, and insertion.
    let exec_timer = Instant::now();

    let ctx_req = build_loki_context_req(
        &handler,
        content_type,
        table_name,
        pipeline_info,
        bytes,
        &ctx,
        &memory_limiter,
    )
    .await?;

    execute_log_context_req(
        handler,
        ctx_req,
        ctx,
        exec_timer,
        &METRIC_LOKI_LOGS_INGESTION_COUNTER,
        &METRIC_LOKI_LOGS_INGESTION_ELAPSED,
    )
    .await
}

/// This is the holder of the loki lines parsed from json or protobuf.
/// The generic here is either [VrlValue] or [Vec<LabelPairAdapter>].
/// Depending on the target destination, this can be converted to [LokiRawItem] or [LokiPipeline].
pub struct LokiMiddleItem<T> {
    pub ts: i64,
    pub line: String,
    pub structured_metadata: Option<T>,
    pub labels: BTreeMap<String, String>,
}

/// This is the line item for the Loki raw ingestion.
/// We'll persist the line in its whole, set labels into tags,
/// and structured metadata into a big JSON.
pub struct LokiRawItem {
    pub ts: i64,
    pub line: String,
    pub structured_metadata: Vec<u8>,
    pub labels: BTreeMap<String, String>,
}

/// This is the line item prepared for the pipeline engine.
pub struct LokiPipeline {
    pub map: VrlValue,
}

struct LokiPipelineContextReq {
    content_type: ContentType,
    table_name: String,
    pipeline_name: String,
    pipeline_version: Option<String>,
    pipeline_params: GreptimePipelineParams,
    bytes: Bytes,
}

async fn build_loki_context_req(
    handler: &PipelineHandlerRef,
    content_type: ContentType,
    table_name: String,
    pipeline_info: PipelineInfo,
    bytes: Bytes,
    ctx: &QueryContextRef,
    memory_limiter: &crate::request_memory_limiter::ServerMemoryLimiter,
) -> Result<ContextReq> {
    // A pipeline header switches Loki into the generic pipeline path; without
    // it, Loki writes directly to the target log table.
    match pipeline_info.pipeline_name {
        Some(pipeline_name) => {
            let pipeline_req = LokiPipelineContextReq {
                content_type,
                table_name,
                pipeline_name,
                pipeline_version: pipeline_info.pipeline_version,
                pipeline_params: pipeline_info.pipeline_params,
                bytes,
            };
            build_loki_pipeline_context_req(handler, pipeline_req, ctx, memory_limiter).await
        }
        None => {
            let req =
                build_loki_raw_insert_request(content_type, table_name, bytes, memory_limiter)
                    .await?;
            Ok(ContextReq::default_opt_with_reqs(vec![req]))
        }
    }
}

async fn build_loki_pipeline_context_req(
    handler: &PipelineHandlerRef,
    pipeline_req: LokiPipelineContextReq,
    ctx: &QueryContextRef,
    memory_limiter: &crate::request_memory_limiter::ServerMemoryLimiter,
) -> Result<ContextReq> {
    let LokiPipelineContextReq {
        content_type,
        table_name,
        pipeline_name,
        pipeline_version,
        pipeline_params,
        bytes,
    } = pipeline_req;

    let version = to_pipeline_version(pipeline_version.as_deref()).context(PipelineSnafu)?;
    let def =
        PipelineDefinition::from_name(&pipeline_name, version, None).context(PipelineSnafu)?;
    let pipeline_ctx = PipelineContext::new(&def, &pipeline_params, Channel::Loki);

    let mut values = Vec::new();
    for item in extract_item::<LokiPipeline>(content_type, bytes, memory_limiter).await? {
        values.push(item?.map);
    }

    let req = PipelineIngestRequest {
        table: table_name,
        values,
    };

    run_pipeline(handler, &pipeline_ctx, req, ctx, true).await
}

async fn build_loki_raw_insert_request(
    content_type: ContentType,
    table_name: String,
    bytes: Bytes,
    memory_limiter: &crate::request_memory_limiter::ServerMemoryLimiter,
) -> Result<RowInsertRequest> {
    let mut schema_info =
        SchemaInfo::from_schema_list(LOKI_INIT_SCHEMAS.clone()).context(PipelineSnafu)?;
    let mut rows = Vec::with_capacity(256);
    let loki_rows = extract_item::<LokiRawItem>(content_type, bytes, memory_limiter).await?;
    for loki_row in loki_rows {
        let loki_row = loki_row?;
        let mut row = init_row(
            schema_info.schema.len(),
            loki_row.ts,
            loki_row.line,
            loki_row.structured_metadata,
        );
        process_labels(&mut schema_info, &mut row, loki_row.labels)?;
        rows.push(row);
    }

    let schemas = schema_info.column_schemas()?;
    // Labels can introduce new tag columns after earlier rows were built.
    for row in rows.iter_mut() {
        row.resize(schemas.len(), GreptimeValue::default());
    }
    let rows = Rows {
        rows: rows.into_iter().map(|values| Row { values }).collect(),
        schema: schemas,
    };

    Ok(RowInsertRequest {
        table_name,
        rows: Some(rows),
    })
}

/// Extract Loki entries from the supported wire format into the caller's
/// destination type.
///
/// JSON push bodies become `LokiMiddleItem<VrlValue>`, protobuf push bodies
/// become `LokiMiddleItem<Vec<LabelPairAdapter>>`, and the generic `Into<T>`
/// conversion selects either direct-write `LokiRawItem` or pipeline `LokiPipeline`.
async fn extract_item<T>(
    content_type: ContentType,
    bytes: Bytes,
    memory_limiter: &crate::request_memory_limiter::ServerMemoryLimiter,
) -> Result<Box<dyn Iterator<Item = Result<T>>>>
where
    LokiMiddleItem<VrlValue>: Into<T>,
    LokiMiddleItem<Vec<LabelPairAdapter>>: Into<T>,
{
    match content_type {
        x if x == *JSON_CONTENT_TYPE => Ok(Box::new(
            LokiJsonParser::from_bytes(bytes)?.map(|item| item.map(Into::into)),
        )),
        x if x == *PB_CONTENT_TYPE => Ok(Box::new(
            LokiPbParser::from_bytes(bytes, memory_limiter)
                .await?
                .map(|item| item.map(Into::into)),
        )),
        _ => UnsupportedContentTypeSnafu { content_type }.fail(),
    }
}

struct LokiJsonParser {
    streams: std::iter::Enumerate<std::vec::IntoIter<VrlValue>>,
    current_stream: Option<JsonStreamParser>,
}

struct JsonStreamParser {
    stream_index: usize,
    lines: std::iter::Enumerate<std::vec::IntoIter<VrlValue>>,
    labels: BTreeMap<String, String>,
}

impl LokiJsonParser {
    pub fn from_bytes(bytes: Bytes) -> Result<Self> {
        let payload: VrlValue = serde_json::from_slice(bytes.as_ref()).context(ParseJsonSnafu)?;

        let VrlValue::Object(mut map) = payload else {
            return InvalidLokiPayloadSnafu {
                msg: "payload is not an object",
            }
            .fail();
        };

        let streams = map.remove(STREAMS_KEY).context(InvalidLokiPayloadSnafu {
            msg: "missing streams",
        })?;

        let VrlValue::Array(streams) = streams else {
            return InvalidLokiPayloadSnafu {
                msg: "streams is not an array",
            }
            .fail();
        };

        Ok(Self {
            streams: streams.into_iter().enumerate(),
            current_stream: None,
        })
    }
}

fn invalid_loki_payload<T>(msg: String) -> Result<T> {
    InvalidLokiPayloadSnafu { msg }.fail()
}

fn parse_json_stream(stream_index: usize, stream: VrlValue) -> Result<JsonStreamParser> {
    let VrlValue::Object(mut map) = stream else {
        return invalid_loki_payload(format!("stream {stream_index} is not an object"));
    };

    let lines = match map.remove(LINES_KEY) {
        None | Some(VrlValue::Null) => Vec::new(),
        Some(VrlValue::Array(lines)) => lines,
        Some(_) => {
            return invalid_loki_payload(format!(
                "stream {stream_index} field `{LINES_KEY}` is not an array"
            ));
        }
    };

    let labels_value = map
        .remove(LABEL_KEY)
        .with_context(|| InvalidLokiPayloadSnafu {
            msg: format!("stream {stream_index} is missing `{LABEL_KEY}`"),
        })?;
    let VrlValue::Object(label_map) = labels_value else {
        return invalid_loki_payload(format!(
            "stream {stream_index} field `{LABEL_KEY}` is not an object"
        ));
    };
    let mut labels = BTreeMap::new();
    for (key, value) in label_map {
        let key: String = key.into();
        let value = match value {
            VrlValue::Bytes(value) => String::from_utf8_lossy(&value).to_string(),
            VrlValue::Integer(value) => value.to_string(),
            VrlValue::Float(value) => value.to_string(),
            VrlValue::Boolean(value) => value.to_string(),
            VrlValue::Null => "null".to_string(),
            // Loki stores object and array label values as their raw JSON text.
            VrlValue::Object(_) | VrlValue::Array(_) => match serde_json::to_string(&value) {
                Ok(text) => text,
                Err(_) => {
                    return invalid_loki_payload(format!(
                        "stream {stream_index} label `{key}` value is not serializable"
                    ));
                }
            },
            // serde_json never yields other value kinds (e.g. Timestamp or Regex).
            value => {
                return invalid_loki_payload(format!(
                    "stream {stream_index} label `{key}` value has unsupported type {}",
                    value.kind_str()
                ));
            }
        };
        labels.insert(key, value);
    }

    Ok(JsonStreamParser {
        stream_index,
        lines: lines.into_iter().enumerate(),
        labels,
    })
}

fn parse_json_line(
    stream_index: usize,
    line_index: usize,
    line: VrlValue,
    labels: &BTreeMap<String, String>,
) -> Result<LokiMiddleItem<VrlValue>> {
    let VrlValue::Array(line) = line else {
        return invalid_loki_payload(format!(
            "stream {stream_index} line {line_index} is not an array"
        ));
    };
    let mut line: VecDeque<VrlValue> = line.into();

    let Some(ts_value) = line.pop_front() else {
        return invalid_loki_payload(format!(
            "stream {stream_index} line {line_index} has fewer than two elements"
        ));
    };
    let VrlValue::Bytes(ts) = ts_value else {
        return invalid_loki_payload(format!(
            "stream {stream_index} line {line_index} timestamp is not a string"
        ));
    };
    let ts = String::from_utf8_lossy(&ts);
    let Ok(ts) = ts.parse::<i64>() else {
        return invalid_loki_payload(format!(
            "stream {stream_index} line {line_index} timestamp is not an integer string"
        ));
    };

    // Loki accepts a bare `[timestamp]` entry and stores an empty line.
    let line_text = match line.pop_front() {
        None => Bytes::new(),
        Some(VrlValue::Bytes(line_text)) => line_text,
        Some(_) => {
            return invalid_loki_payload(format!(
                "stream {stream_index} line {line_index} body is not a string"
            ));
        }
    };

    let structured_metadata = line.pop_front();
    if structured_metadata
        .as_ref()
        .is_some_and(|metadata| !matches!(metadata, VrlValue::Object(_)))
    {
        return invalid_loki_payload(format!(
            "stream {stream_index} line {line_index} structured metadata is not an object"
        ));
    }

    Ok(LokiMiddleItem {
        ts,
        line: String::from_utf8_lossy(&line_text).to_string(),
        structured_metadata,
        labels: labels.clone(),
    })
}

impl Iterator for LokiJsonParser {
    type Item = Result<LokiMiddleItem<VrlValue>>;

    fn next(&mut self) -> Option<Self::Item> {
        loop {
            if let Some(stream) = self.current_stream.as_mut() {
                if let Some((line_index, line)) = stream.lines.next() {
                    // Loki skips null entries inside `values`; the original line
                    // index is preserved by the enumeration.
                    if matches!(line, VrlValue::Null) {
                        continue;
                    }
                    return Some(parse_json_line(
                        stream.stream_index,
                        line_index,
                        line,
                        &stream.labels,
                    ));
                }
                self.current_stream = None;
            }

            let (stream_index, stream) = self.streams.next()?;
            if matches!(stream, VrlValue::Null) {
                continue;
            }
            match parse_json_stream(stream_index, stream) {
                Ok(stream) => self.current_stream = Some(stream),
                Err(error) => return Some(Err(error)),
            }
        }
    }
}

type LokiPipelineMap = BTreeMap<KeyString, VrlValue>;

fn vrl_metadata_to_jsonb(structured_metadata: Option<VrlValue>) -> Vec<u8> {
    // JSON push structured metadata arrives as a VRL object.
    let structured_metadata = structured_metadata
        .and_then(|metadata| match metadata {
            VrlValue::Object(metadata) => Some(metadata),
            _ => None,
        })
        .map(|metadata| {
            metadata
                .into_iter()
                .filter_map(|(key, value)| match value {
                    VrlValue::Bytes(bytes) => Some((
                        key.into(),
                        Value::String(String::from_utf8_lossy(&bytes).to_string().into()),
                    )),
                    _ => None,
                })
                .collect::<BTreeMap<String, Value>>()
        })
        .unwrap_or_default();

    Value::Object(structured_metadata).to_vec()
}

fn label_pair_metadata_to_jsonb(structured_metadata: Option<Vec<LabelPairAdapter>>) -> Vec<u8> {
    // Protobuf push structured metadata arrives as Loki label pairs.
    let structured_metadata = structured_metadata
        .unwrap_or_default()
        .into_iter()
        .map(|metadata| (metadata.name, Value::String(metadata.value.into())))
        .collect::<BTreeMap<String, Value>>();

    Value::Object(structured_metadata).to_vec()
}

fn new_loki_pipeline_map(ts: i64, line: String) -> LokiPipelineMap {
    let mut map = BTreeMap::new();
    map.insert(
        KeyString::from(greptime_timestamp()),
        VrlValue::Timestamp(DateTime::from_timestamp_nanos(ts)),
    );
    map.insert(
        KeyString::from(LOKI_LINE_COLUMN_NAME),
        VrlValue::Bytes(line.into()),
    );
    map
}

fn append_vrl_pipeline_metadata(map: &mut LokiPipelineMap, structured_metadata: Option<VrlValue>) {
    if let Some(VrlValue::Object(metadata)) = structured_metadata {
        for (key, value) in metadata {
            map.insert(
                KeyString::from(format!("{}{}", LOKI_PIPELINE_METADATA_PREFIX, key)),
                value,
            );
        }
    }
}

fn append_label_pair_pipeline_metadata(
    map: &mut LokiPipelineMap,
    structured_metadata: Option<Vec<LabelPairAdapter>>,
) {
    for metadata in structured_metadata.unwrap_or_default() {
        map.insert(
            KeyString::from(format!(
                "{}{}",
                LOKI_PIPELINE_METADATA_PREFIX, metadata.name
            )),
            VrlValue::Bytes(metadata.value.into()),
        );
    }
}

fn append_pipeline_labels(map: &mut LokiPipelineMap, labels: BTreeMap<String, String>) {
    for (key, value) in labels {
        map.insert(
            KeyString::from(format!("{}{}", LOKI_PIPELINE_LABEL_PREFIX, key)),
            VrlValue::Bytes(value.into()),
        );
    }
}

impl From<LokiMiddleItem<VrlValue>> for LokiRawItem {
    fn from(val: LokiMiddleItem<VrlValue>) -> Self {
        let LokiMiddleItem {
            ts,
            line,
            structured_metadata,
            labels,
        } = val;

        LokiRawItem {
            ts,
            line,
            structured_metadata: vrl_metadata_to_jsonb(structured_metadata),
            labels,
        }
    }
}

impl From<LokiMiddleItem<VrlValue>> for LokiPipeline {
    fn from(value: LokiMiddleItem<VrlValue>) -> Self {
        let LokiMiddleItem {
            ts,
            line,
            structured_metadata,
            labels,
        } = value;

        let mut map = new_loki_pipeline_map(ts, line);
        append_vrl_pipeline_metadata(&mut map, structured_metadata);
        append_pipeline_labels(&mut map, labels);

        LokiPipeline {
            map: VrlValue::Object(map),
        }
    }
}

pub struct LokiPbParser {
    streams: std::iter::Enumerate<std::vec::IntoIter<StreamAdapter>>,
    current_stream: Option<LokiPbStreamParser>,
}

struct LokiPbStreamParser {
    stream_index: usize,
    entries: std::iter::Enumerate<std::vec::IntoIter<EntryAdapter>>,
    labels: BTreeMap<String, String>,
}

impl LokiPbParser {
    pub async fn from_bytes(
        bytes: Bytes,
        memory_limiter: &crate::request_memory_limiter::ServerMemoryLimiter,
    ) -> Result<Self> {
        // `decompressed` carries the memory permits for the decoded bytes and
        // keeps them alive until the protobuf decoding below is finished.
        let decompressed = snappy_decompress_loki_request(&bytes, memory_limiter).await?;
        let req = loki_proto::logproto::PushRequest::decode(&decompressed[..])
            .context(DecodeLokiRequestSnafu)?;

        Ok(Self {
            streams: req.streams.into_iter().enumerate(),
            current_stream: None,
        })
    }
}

fn parse_pb_stream(stream_index: usize, stream: StreamAdapter) -> Result<LokiPbStreamParser> {
    let labels = parse_loki_labels(&stream.labels).map_err(|error| match error {
        Error::InvalidLokiLabels { msg, location } => Error::InvalidLokiLabels {
            msg: format!("stream {stream_index}: {msg}"),
            location,
        },
        error => error,
    })?;

    Ok(LokiPbStreamParser {
        stream_index,
        entries: stream.entries.into_iter().enumerate(),
        labels,
    })
}

fn parse_pb_entry(
    stream_index: usize,
    entry_index: usize,
    entry: EntryAdapter,
    labels: &BTreeMap<String, String>,
) -> Result<LokiMiddleItem<Vec<LabelPairAdapter>>> {
    let Some(ts) = entry.timestamp else {
        return InvalidLokiPayloadSnafu {
            msg: format!("stream {stream_index} entry {entry_index} is missing a timestamp"),
        }
        .fail();
    };

    Ok(LokiMiddleItem {
        ts: prost_ts_to_nano(&ts),
        line: entry.line,
        structured_metadata: Some(entry.structured_metadata),
        labels: labels.clone(),
    })
}

async fn snappy_decompress_loki_request(
    buf: &[u8],
    limiter: &crate::request_memory_limiter::ServerMemoryLimiter,
) -> Result<crate::prom_store::ChargedBuffer> {
    // Loki's protobuf push body is Snappy-compressed independent of HTTP
    // content-encoding, so keep this decode step explicit.
    //
    // The decoded size is validated before the output buffer is allocated:
    // the raw Snappy header carries the decoded length, and without this cap
    // a tiny body could declare multiple GiB of output. The declared size is
    // also charged to the aggregate request-memory limiter before the
    // allocation, so concurrent Loki pushes cannot bypass the quota. The
    // returned buffer carries the permits, keeping the reservation alive
    // until the caller is done with the decoded bytes.
    let decoded_len = snap::raw::decompress_len(buf).context(DecompressSnappyLokiRequestSnafu)?;
    ensure!(
        decoded_len <= crate::prom_store::MAX_DECOMPRESSED_REQUEST_SIZE,
        crate::error::DecompressedBodyTooLargeSnafu {
            size: decoded_len as u64,
            limit: crate::prom_store::MAX_DECOMPRESSED_REQUEST_SIZE as u64,
        }
    );
    let guard = limiter.acquire(decoded_len as u64).await?;
    let mut decoder = Decoder::new();
    let data = decoder
        .decompress_vec(buf)
        .context(DecompressSnappyLokiRequestSnafu)?;
    Ok(crate::prom_store::ChargedBuffer::new(data, vec![guard]))
}

impl Iterator for LokiPbParser {
    type Item = Result<LokiMiddleItem<Vec<LabelPairAdapter>>>;

    fn next(&mut self) -> Option<Self::Item> {
        loop {
            if let Some(stream) = self.current_stream.as_mut() {
                if let Some((entry_index, entry)) = stream.entries.next() {
                    return Some(parse_pb_entry(
                        stream.stream_index,
                        entry_index,
                        entry,
                        &stream.labels,
                    ));
                }
                self.current_stream = None;
            }

            let (stream_index, stream) = self.streams.next()?;
            match parse_pb_stream(stream_index, stream) {
                Ok(stream) => self.current_stream = Some(stream),
                Err(error) => return Some(Err(error)),
            }
        }
    }
}

impl From<LokiMiddleItem<Vec<LabelPairAdapter>>> for LokiRawItem {
    fn from(val: LokiMiddleItem<Vec<LabelPairAdapter>>) -> Self {
        let LokiMiddleItem {
            ts,
            line,
            structured_metadata,
            labels,
        } = val;

        LokiRawItem {
            ts,
            line,
            structured_metadata: label_pair_metadata_to_jsonb(structured_metadata),
            labels,
        }
    }
}

impl From<LokiMiddleItem<Vec<LabelPairAdapter>>> for LokiPipeline {
    fn from(value: LokiMiddleItem<Vec<LabelPairAdapter>>) -> Self {
        let LokiMiddleItem {
            ts,
            line,
            structured_metadata,
            labels,
        } = value;

        let mut map = new_loki_pipeline_map(ts, line);
        append_label_pair_pipeline_metadata(&mut map, structured_metadata);
        append_pipeline_labels(&mut map, labels);

        LokiPipeline {
            map: VrlValue::Object(map),
        }
    }
}

/// Parses Loki stream labels into key-value pairs.
///
/// Public for benchmark usage.
/// References:
/// 1. encoding: https://github.com/grafana/alloy/blob/be34410b9e841cc0c37c153f9550d9086a304bca/internal/component/common/loki/client/batch.go#L114-L145
/// 2. test data: https://github.com/grafana/loki/blob/a24ef7b206e0ca63ee74ca6ecb0a09b745cd2258/pkg/push/types_test.go
pub fn parse_loki_labels(labels: &str) -> Result<BTreeMap<String, String>> {
    let mut labels = labels.trim();
    ensure!(
        labels.len() >= 2,
        InvalidLokiLabelsSnafu {
            msg: "labels string too short"
        }
    );
    ensure!(
        labels.starts_with("{"),
        InvalidLokiLabelsSnafu {
            msg: "missing `{` at the beginning"
        }
    );
    ensure!(
        labels.ends_with("}"),
        InvalidLokiLabelsSnafu {
            msg: "missing `}` at the end"
        }
    );

    let mut result = BTreeMap::new();
    labels = labels[1..labels.len() - 1].trim();

    while !labels.is_empty() {
        // parse key
        let first_index = labels.find("=").with_context(|| InvalidLokiLabelsSnafu {
            msg: format!("missing `=` near: {}", labels),
        })?;
        let key = labels[..first_index].trim_end();
        labels = labels[first_index + 1..].trim_start();

        // Find the closing quote, leaving Go-style escapes to the PromQL decoder.
        let mut chars = labels.char_indices();
        ensure!(
            chars.next() == Some((0, '"')),
            InvalidLokiLabelsSnafu {
                msg: "expected a quoted label value"
            }
        );
        let end = loop {
            match chars.next() {
                Some((i, '"')) => break i + 1,
                Some((_, '\\')) => {
                    ensure!(
                        chars.next().is_some_and(|(_, escaped)| escaped.is_ascii()),
                        InvalidLokiLabelsSnafu {
                            msg: "expected an ASCII escape after backslash"
                        }
                    );
                }
                Some(_) => {}
                None => {
                    return InvalidLokiLabelsSnafu {
                        msg: "unterminated label value",
                    }
                    .fail();
                }
            }
        };
        let value =
            unquote_string(&labels[..end]).map_err(|msg| InvalidLokiLabelsSnafu { msg }.build())?;
        result.insert(key.to_string(), value);
        labels = labels[end..].trim_start();

        if labels.is_empty() {
            break;
        }
        ensure!(
            labels.starts_with(","),
            InvalidLokiLabelsSnafu { msg: "missing `,`" }
        );
        labels = labels[1..].trim_start();
    }

    Ok(result)
}

#[inline]
fn prost_ts_to_nano(ts: &LokiTimestamp) -> i64 {
    ts.seconds * 1_000_000_000 + ts.nanos as i64
}

fn init_row(
    schema_len: usize,
    ts: i64,
    line: String,
    structured_metadata: Vec<u8>,
) -> Vec<GreptimeValue> {
    // create and init row
    let mut row = Vec::with_capacity(schema_len);
    // set ts and line
    row.push(GreptimeValue {
        value_data: Some(ValueData::TimestampNanosecondValue(ts)),
    });
    row.push(GreptimeValue {
        value_data: Some(ValueData::StringValue(line)),
    });
    row.push(GreptimeValue {
        value_data: Some(ValueData::BinaryValue(structured_metadata)),
    });
    for _ in 0..(schema_len - 3) {
        row.push(GreptimeValue { value_data: None });
    }
    row
}

fn process_labels(
    schema_info: &mut SchemaInfo,
    row: &mut Vec<GreptimeValue>,
    labels: BTreeMap<String, String>,
) -> Result<()> {
    let column_indexer = &mut schema_info.index;
    let schemas = &mut schema_info.schema;

    // insert labels
    for (k, v) in labels {
        if let Some(index) = column_indexer.get(&k) {
            // The fixed columns come first; a label must not overwrite the log
            // line or retype the timestamp / structured metadata column.
            ensure!(
                *index >= LOKI_INIT_SCHEMAS.len(),
                InvalidLokiLabelsSnafu {
                    msg: format!("label `{k}` conflicts with a reserved Loki column"),
                }
            );
            row[*index] = GreptimeValue {
                value_data: Some(ValueData::StringValue(v)),
            };
        } else {
            // not exist
            // add schema and append to values
            schemas.push(
                ColumnSchema {
                    column_name: k.clone(),
                    datatype: ColumnDataType::String.into(),
                    semantic_type: SemanticType::Tag.into(),
                    datatype_extension: None,
                    options: None,
                }
                .try_into()?,
            );
            column_indexer.insert(k, schemas.len() - 1);

            row.push(GreptimeValue {
                value_data: Some(ValueData::StringValue(v)),
            });
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use bytes::Bytes;
    use common_error::ext::ErrorExt;
    use common_error::status_code::StatusCode;
    use loki_proto::logproto::{EntryAdapter, PushRequest, StreamAdapter};
    use loki_proto::prost_types::Timestamp;
    use prost::Message;

    use super::*;
    use crate::error::Error::{DecompressSnappyLokiRequest, InvalidLokiLabels, InvalidLokiPayload};
    use crate::prom_store::snappy_compress;
    use crate::request_memory_limiter::ServerMemoryLimiter;

    const JSON_PAYLOAD: &[u8] = br#"{
        "streams": [
            {
                "stream": {
                    "job": "api",
                    "namespace": "prod"
                },
                "values": [
                    ["1731748568804293888", "line one", {"trace_id": "abc"}]
                ]
            },
            {
                "stream": {
                    "job": "worker",
                    "pod": "worker-0"
                },
                "values": [
                    ["1731748568804293889", "line two"]
                ]
            }
        ]
    }"#;

    fn row_string_value(row: &Row, index: usize) -> Option<&str> {
        match row.values[index].value_data.as_ref() {
            Some(ValueData::StringValue(value)) => Some(value.as_str()),
            _ => None,
        }
    }

    fn pipeline_bytes_value(map: &BTreeMap<KeyString, VrlValue>, key: &str) -> Option<String> {
        match map.get(&KeyString::from(key))? {
            VrlValue::Bytes(value) => Some(String::from_utf8_lossy(value.as_ref()).to_string()),
            _ => None,
        }
    }

    #[test]
    fn test_ts_to_nano() {
        // ts = 1731748568804293888
        // seconds = 1731748568
        // nano = 804293888
        let ts = Timestamp {
            seconds: 1731748568,
            nanos: 804293888,
        };
        assert_eq!(prost_ts_to_nano(&ts), 1731748568804293888);
    }

    #[tokio::test]
    async fn test_json_direct_ingest_builds_schema_and_pads_rows() {
        let request = build_loki_raw_insert_request(
            JSON_CONTENT_TYPE.clone(),
            "custom_loki".to_string(),
            Bytes::from_static(JSON_PAYLOAD),
            &ServerMemoryLimiter::default(),
        )
        .await
        .unwrap();

        assert_eq!(request.table_name, "custom_loki");
        let rows = request.rows.unwrap();
        let column_names = rows
            .schema
            .iter()
            .map(|schema| schema.column_name.as_str())
            .collect::<Vec<_>>();
        assert_eq!(
            column_names,
            vec![
                greptime_timestamp(),
                LOKI_LINE_COLUMN,
                LOKI_STRUCTURED_METADATA_COLUMN,
                "job",
                "namespace",
                "pod",
            ]
        );
        assert_eq!(rows.schema[3].semantic_type, SemanticType::Tag as i32);
        assert_eq!(rows.schema[4].semantic_type, SemanticType::Tag as i32);
        assert_eq!(rows.schema[5].semantic_type, SemanticType::Tag as i32);
        assert_eq!(rows.rows.len(), 2);

        let first = &rows.rows[0];
        assert_eq!(first.values.len(), rows.schema.len());
        assert_eq!(row_string_value(first, 1), Some("line one"));
        assert_eq!(row_string_value(first, 3), Some("api"));
        assert_eq!(row_string_value(first, 4), Some("prod"));
        assert!(first.values[5].value_data.is_none());

        let second = &rows.rows[1];
        assert_eq!(second.values.len(), rows.schema.len());
        assert_eq!(row_string_value(second, 1), Some("line two"));
        assert_eq!(row_string_value(second, 3), Some("worker"));
        assert!(second.values[4].value_data.is_none());
        assert_eq!(row_string_value(second, 5), Some("worker-0"));
    }

    #[tokio::test]
    async fn test_direct_ingest_rejects_labels_named_like_fixed_columns() {
        for label in [
            greptime_timestamp(),
            LOKI_LINE_COLUMN,
            LOKI_STRUCTURED_METADATA_COLUMN,
        ] {
            let payload = format!(
                r#"{{"streams":[{{"stream":{{"{label}":"x"}},"values":[["1731748568804293888","body"]]}}]}}"#
            );
            let err = build_loki_raw_insert_request(
                JSON_CONTENT_TYPE.clone(),
                "custom_loki".to_string(),
                Bytes::from(payload),
                &ServerMemoryLimiter::default(),
            )
            .await
            .err()
            .unwrap_or_else(|| panic!("label `{label}` should be rejected"));
            assert!(matches!(err, InvalidLokiLabels { .. }), "{err:?}");
            assert!(err.to_string().contains(label), "{err}");
        }
    }

    #[tokio::test]
    async fn test_json_pipeline_conversion_names_loki_fields() {
        let items = extract_item::<LokiPipeline>(
            JSON_CONTENT_TYPE.clone(),
            Bytes::from_static(JSON_PAYLOAD),
            &ServerMemoryLimiter::default(),
        )
        .await
        .unwrap()
        .collect::<Result<Vec<_>>>()
        .unwrap();

        assert_eq!(items.len(), 2);
        let VrlValue::Object(map) = &items[0].map else {
            panic!("expected pipeline object");
        };
        assert!(matches!(
            map.get(&KeyString::from(greptime_timestamp())),
            Some(VrlValue::Timestamp(_))
        ));
        assert_eq!(
            pipeline_bytes_value(map, LOKI_LINE_COLUMN_NAME),
            Some("line one".to_string())
        );
        assert_eq!(
            pipeline_bytes_value(map, "loki_label_job"),
            Some("api".to_string())
        );
        assert_eq!(
            pipeline_bytes_value(map, "loki_label_namespace"),
            Some("prod".to_string())
        );
        assert_eq!(
            pipeline_bytes_value(map, "loki_metadata_trace_id"),
            Some("abc".to_string())
        );
    }

    #[tokio::test]
    async fn test_protobuf_parser_decodes_snappy_push_request() {
        let request = PushRequest {
            streams: vec![StreamAdapter {
                labels: r#"{job = "api", filename="/var/log/日志.log" }"#.to_string(),
                entries: vec![EntryAdapter {
                    timestamp: Some(Timestamp {
                        seconds: 1731748568,
                        nanos: 804293888,
                    }),
                    line: "line one".to_string(),
                    structured_metadata: vec![LabelPairAdapter {
                        name: "trace_id".to_string(),
                        value: "abc".to_string(),
                    }],
                    ..Default::default()
                }],
                ..Default::default()
            }],
        };
        let bytes = snappy_compress(&request.encode_to_vec()).unwrap();

        let items = extract_item::<LokiRawItem>(
            PB_CONTENT_TYPE.clone(),
            Bytes::from(bytes),
            &ServerMemoryLimiter::default(),
        )
        .await
        .unwrap()
        .collect::<Result<Vec<_>>>()
        .unwrap();

        assert_eq!(items.len(), 1);
        assert_eq!(items[0].ts, 1731748568804293888);
        assert_eq!(items[0].line, "line one");
        assert_eq!(items[0].labels.get("job"), Some(&"api".to_string()));
        assert_eq!(items[0].labels["filename"], "/var/log/日志.log");
        assert!(!items[0].structured_metadata.is_empty());
    }

    #[tokio::test]
    async fn test_protobuf_parser_rejects_invalid_snappy_payload() {
        let err = match LokiPbParser::from_bytes(
            Bytes::from_static(b"not-snappy"),
            &ServerMemoryLimiter::default(),
        )
        .await
        {
            Ok(_) => panic!("expected invalid snappy payload to fail"),
            Err(err) => err,
        };

        assert!(matches!(err, DecompressSnappyLokiRequest { .. }));
    }

    #[tokio::test]
    async fn test_protobuf_push_charges_decoded_size() {
        use common_memory_manager::OnExhaustedPolicy;

        // A valid snappy payload whose decoded size exceeds the 1 KiB quota.
        let request = loki_proto::logproto::PushRequest {
            streams: vec![loki_proto::logproto::StreamAdapter {
                labels: "{job=\"quota\"}".to_string(),
                entries: std::iter::repeat_with(|| loki_proto::logproto::EntryAdapter {
                    timestamp: Some(Timestamp {
                        seconds: 1,
                        nanos: 0,
                    }),
                    line: "x".repeat(256),
                    ..Default::default()
                })
                .take(8)
                .collect(),
                ..Default::default()
            }],
        };
        let bytes = Bytes::from(snappy_compress(&request.encode_to_vec()).unwrap());

        let limiter = ServerMemoryLimiter::new(1024, OnExhaustedPolicy::Fail);
        let err = match LokiPbParser::from_bytes(bytes.clone(), &limiter).await {
            Ok(_) => panic!("expected quota exhaustion to fail"),
            Err(err) => err,
        };
        assert!(matches!(
            err,
            crate::error::Error::MemoryLimitExceeded { .. }
        ));
        assert_eq!(0, limiter.used_bytes(), "failed charge must be released");

        // The same payload fits an adequately sized quota.
        let limiter = ServerMemoryLimiter::new(64 * 1024, OnExhaustedPolicy::Fail);
        let items = LokiPbParser::from_bytes(bytes, &limiter)
            .await
            .unwrap()
            .collect::<Result<Vec<_>>>()
            .unwrap();
        assert_eq!(8, items.len());
        assert_eq!(
            0,
            limiter.used_bytes(),
            "guards must be released after decode"
        );
    }

    async fn insert_error(content_type: ContentType, bytes: Bytes) -> crate::error::Error {
        match build_loki_raw_insert_request(
            content_type,
            "custom_loki".to_string(),
            bytes,
            &ServerMemoryLimiter::default(),
        )
        .await
        {
            Ok(_) => panic!("expected malformed payload to fail"),
            Err(err) => {
                assert_eq!(err.status_code(), StatusCode::InvalidArguments);
                err
            }
        }
    }

    #[tokio::test]
    async fn test_json_parser_rejects_malformed_streams_and_lines() {
        let cases: [(&str, &[u8]); 9] = [
            ("stream is not an object", br#"{"streams":[1]}"#),
            (
                "stream labels are missing",
                br#"{"streams":[{"values":[["1700000000000000000","x"]]}]}"#,
            ),
            (
                "stream labels are not an object",
                br#"{"streams":[{"stream":[],"values":[["1700000000000000000","x"]]}]}"#,
            ),
            (
                "values is not an array",
                br#"{"streams":[{"stream":{"job":"a"},"values":{}}]}"#,
            ),
            (
                "line is not an array",
                br#"{"streams":[{"stream":{"job":"a"},"values":["line"]}]}"#,
            ),
            (
                "line is an empty array",
                br#"{"streams":[{"stream":{"job":"a"},"values":[[]]}]}"#,
            ),
            (
                "timestamp is not a string",
                br#"{"streams":[{"stream":{"job":"a"},"values":[[1700000000000000000,"x"]]}]}"#,
            ),
            (
                "timestamp is not an integer string",
                br#"{"streams":[{"stream":{"job":"a"},"values":[["not-a-ts","x"]]}]}"#,
            ),
            (
                "line body is not a string",
                br#"{"streams":[{"stream":{"job":"a"},"values":[["1700000000000000000",{}]]}]}"#,
            ),
        ];

        for (case, payload) in cases {
            let err = insert_error(JSON_CONTENT_TYPE.clone(), Bytes::from_static(payload)).await;
            assert!(
                matches!(err, InvalidLokiPayload { .. }),
                "case `{case}` returned {err}"
            );
        }
    }

    #[tokio::test]
    async fn test_json_parser_stringifies_number_and_boolean_label_values() {
        let request = build_loki_raw_insert_request(
            JSON_CONTENT_TYPE.clone(),
            "custom_loki".to_string(),
            Bytes::from_static(
                br#"{"streams":[{"stream":{"job":"api","code":200,"ok":true,"obj":{"a":1},"arr":[1,2]},"values":[["1700000000000000000","x"]]}]}"#,
            ),
            &ServerMemoryLimiter::default(),
        )
        .await
        .unwrap();

        let rows = request.rows.unwrap();
        let column_index = |name: &str| {
            rows.schema
                .iter()
                .position(|schema| schema.column_name == name)
                .unwrap()
        };
        let row = &rows.rows[0];
        assert_eq!(row_string_value(row, column_index("code")), Some("200"));
        assert_eq!(row_string_value(row, column_index("ok")), Some("true"));
        assert_eq!(row_string_value(row, column_index("job")), Some("api"));
        assert_eq!(
            row_string_value(row, column_index("obj")),
            Some(r#"{"a":1}"#)
        );
        assert_eq!(row_string_value(row, column_index("arr")), Some("[1,2]"));
    }

    #[tokio::test]
    async fn test_direct_write_rejects_object_labels_with_reserved_names() {
        for name in [
            greptime_timestamp(),
            LOKI_LINE_COLUMN,
            LOKI_STRUCTURED_METADATA_COLUMN,
        ] {
            let payload = serde_json::json!({
                "streams": [{"stream": {(name): {"n": 1}}, "values": [["1", "original"]]}]
            });
            let err =
                insert_error(JSON_CONTENT_TYPE.clone(), Bytes::from(payload.to_string())).await;
            assert!(matches!(err, InvalidLokiLabels { .. }), "{err}");
        }
    }

    #[tokio::test]
    async fn test_json_parser_treats_missing_or_null_values_as_empty() {
        let cases: [(&str, &[u8]); 4] = [
            (
                "null entries inside streams",
                br#"{"streams":[null,{"stream":{"job":"api"},"values":[["1700000000000000000","valid"]]}]}"#,
            ),
            (
                "missing values",
                br#"{"streams":[{"stream":{"job":"empty"}},{"stream":{"job":"api"},"values":[["1700000000000000000","valid"]]}]}"#,
            ),
            (
                "null values",
                br#"{"streams":[{"stream":{"job":"empty"},"values":null},{"stream":{"job":"api"},"values":[["1700000000000000000","valid"]]}]}"#,
            ),
            (
                "null entries inside values",
                br#"{"streams":[{"stream":{"job":"api"},"values":[null,["1700000000000000000","valid"]]}]}"#,
            ),
        ];

        for (case, payload) in cases {
            let request = build_loki_raw_insert_request(
                JSON_CONTENT_TYPE.clone(),
                "custom_loki".to_string(),
                Bytes::from_static(payload),
                &ServerMemoryLimiter::default(),
            )
            .await
            .unwrap_or_else(|err| panic!("case `{case}` returned {err}"));

            let rows = request.rows.unwrap();
            assert_eq!(rows.rows.len(), 1, "case `{case}`");
            assert_eq!(row_string_value(&rows.rows[0], 1), Some("valid"));
            assert_eq!(row_string_value(&rows.rows[0], 3), Some("api"));
        }
    }

    #[tokio::test]
    async fn test_json_parser_accepts_bare_timestamp_entry_as_empty_line() {
        let request = build_loki_raw_insert_request(
            JSON_CONTENT_TYPE.clone(),
            "custom_loki".to_string(),
            Bytes::from_static(
                br#"{"streams":[{"stream":{"job":"api"},"values":[["1700000000000000000"]]}]}"#,
            ),
            &ServerMemoryLimiter::default(),
        )
        .await
        .unwrap();

        let rows = request.rows.unwrap();
        assert_eq!(rows.rows.len(), 1);
        assert_eq!(row_string_value(&rows.rows[0], 1), Some(""));
    }

    #[tokio::test]
    async fn test_json_parser_rejects_non_object_structured_metadata() {
        let err = insert_error(
            JSON_CONTENT_TYPE.clone(),
            Bytes::from_static(
                br#"{"streams":[{"stream":{"job":"api"},"values":[["1700000000000000000","x",42]]}]}"#,
            ),
        )
        .await;

        assert!(matches!(err, InvalidLokiPayload { .. }), "{err}");
        assert!(
            err.to_string().contains("stream 0 line 0"),
            "error does not identify the metadata line: {err}"
        );
    }

    #[tokio::test]
    async fn test_json_parser_rejects_malformed_line_after_valid_prefix() {
        let err = insert_error(
            JSON_CONTENT_TYPE.clone(),
            Bytes::from_static(
                br#"{"streams":[{"stream":{"job":"a"},"values":[["1700000000000000000","valid"],["not-a-ts","bad"]]}]}"#,
            ),
        )
        .await;

        assert!(matches!(err, InvalidLokiPayload { .. }), "{err}");
        assert!(
            err.to_string().contains("stream 0 line 1"),
            "error does not identify the second line: {err}"
        );
    }

    fn protobuf_push_bytes(stream: StreamAdapter) -> Bytes {
        let request = PushRequest {
            streams: vec![stream],
        };
        Bytes::from(snappy_compress(&request.encode_to_vec()).unwrap())
    }

    #[tokio::test]
    async fn test_protobuf_parser_rejects_invalid_stream_labels() {
        let bytes = protobuf_push_bytes(StreamAdapter {
            labels: "not-labels".to_string(),
            entries: vec![EntryAdapter {
                timestamp: Some(Timestamp {
                    seconds: 1,
                    nanos: 0,
                }),
                line: "line".to_string(),
                ..Default::default()
            }],
            ..Default::default()
        });

        let err = insert_error(PB_CONTENT_TYPE.clone(), bytes).await;
        assert!(matches!(err, InvalidLokiLabels { .. }), "{err}");
    }

    #[tokio::test]
    async fn test_protobuf_parser_rejects_malformed_entry_after_valid_prefix() {
        let bytes = protobuf_push_bytes(StreamAdapter {
            labels: r#"{job="api"}"#.to_string(),
            entries: vec![
                EntryAdapter {
                    timestamp: Some(Timestamp {
                        seconds: 1,
                        nanos: 0,
                    }),
                    line: "valid".to_string(),
                    ..Default::default()
                },
                EntryAdapter {
                    timestamp: None,
                    line: "bad".to_string(),
                    ..Default::default()
                },
            ],
            ..Default::default()
        });

        let err = insert_error(PB_CONTENT_TYPE.clone(), bytes).await;
        assert!(matches!(err, InvalidLokiPayload { .. }), "{err}");
        assert!(
            err.to_string().contains("stream 0 entry 1"),
            "error does not identify the second entry: {err}"
        );
    }

    #[test]
    fn test_parse_loki_labels() {
        let mut expected = BTreeMap::new();
        expected.insert("job".to_string(), "foobar".to_string());
        expected.insert("cluster".to_string(), "foo-central1".to_string());
        expected.insert("namespace".to_string(), "bar".to_string());
        expected.insert("container_name".to_string(), "buzz".to_string());

        // perfect case
        let valid_labels =
            r#"{job="foobar", cluster="foo-central1", namespace="bar", container_name="buzz"}"#;
        let re = parse_loki_labels(valid_labels);
        assert!(re.is_ok());
        assert_eq!(re.unwrap(), expected);

        let escaped = parse_loki_labels(r#"{job="a\",b\\c\x21"}"#).unwrap();
        assert_eq!(escaped["job"], "a\",b\\c!");

        let invalid_escape = parse_loki_labels(r#"{path="C:\日志"}"#);
        assert!(matches!(invalid_escape, Err(InvalidLokiLabels { .. })));
        let escaped_path = parse_loki_labels(r#"{path="C:\\日志"}"#).unwrap();
        assert_eq!(escaped_path["path"], r"C:\日志");

        // too short
        let too_short = r#"}"#;
        let re = parse_loki_labels(too_short);
        assert!(matches!(re.err().unwrap(), InvalidLokiLabels { .. }));

        // missing start
        let missing_start = r#"job="foobar"}"#;
        let re = parse_loki_labels(missing_start);
        assert!(matches!(re.err().unwrap(), InvalidLokiLabels { .. }));

        // missing start
        let missing_end = r#"{job="foobar""#;
        let re = parse_loki_labels(missing_end);
        assert!(matches!(re.err().unwrap(), InvalidLokiLabels { .. }));

        // missing equal
        let missing_equal = r#"{job"foobar"}"#;
        let re = parse_loki_labels(missing_equal);
        assert!(matches!(re.err().unwrap(), InvalidLokiLabels { .. }));

        // missing quote
        let missing_quote = r#"{job=foobar}"#;
        let re = parse_loki_labels(missing_quote);
        assert!(matches!(re.err().unwrap(), InvalidLokiLabels { .. }));

        // missing comma
        let missing_comma = r#"{job="foobar" cluster="foo-central1"}"#;
        let re = parse_loki_labels(missing_comma);
        assert!(matches!(re.err().unwrap(), InvalidLokiLabels { .. }));
    }
}
