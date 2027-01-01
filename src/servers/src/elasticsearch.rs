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

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Arc;
use std::time::Instant;

use axum::Extension;
use axum::extract::{Path, Query, State};
use axum::http::{HeaderMap, HeaderName, HeaderValue, Method, StatusCode, Uri};
use axum::response::{IntoResponse, Response};
use axum_extra::TypedHeader;
use common_base::regex_pattern::{NAME_PATTERN, NAME_PATTERN_REG};
use common_error::ext::ErrorExt;
use common_query::{Output, OutputData};
use common_telemetry::{debug, error};
use common_time::timestamp::TimeUnit;
use headers::ContentType;
use once_cell::sync::Lazy;
use pipeline::util::to_pipeline_version;
use pipeline::{
    BatchKey, ContextReq, GREPTIME_INTERNAL_IDENTITY_PIPELINE_NAME, GreptimePipelineParams,
    IdentityTimeIndex, PipelineContext, PipelineDefinition, identity_pipeline,
};
use serde_json::{Deserializer, Value, json};
use servers_api::error::{
    InternalSnafu, InvalidElasticsearchInputSnafu, ParseJsonSnafu, PipelineSnafu,
    Result as ServersResult, status_code_to_http_status,
};
use session::context::{Channel, QueryContext, QueryContextRef};
use snafu::{ResultExt, ensure};
use table::TableRef;
use table::requests::{
    SEMANTIC_SIGNAL_TYPE, SEMANTIC_SOURCE, SIGNAL_TYPE_LOG, SOURCE_ELASTICSEARCH,
};
use vrl::value::Value as VrlValue;

use crate::http::event::{
    LogIngesterQueryParams, LogState, PipelineIngestRequest,
    extract_pipeline_params_map_from_headers, record_ingestion_metrics,
};
use crate::http::extractor::string_value_from_header;
use crate::http::header::constants::{
    GREPTIME_PIPELINE_NAME_HEADER_NAME, GREPTIME_PIPELINE_VERSION_HEADER_NAME,
};
use crate::metrics::{
    METRIC_ELASTICSEARCH_LOGS_DOCS_COUNT, METRIC_ELASTICSEARCH_LOGS_INGESTION_ELAPSED,
    METRIC_HTTP_LOGS_INGESTION_COUNTER, METRIC_HTTP_LOGS_INGESTION_ELAPSED,
};
use crate::pipeline::run_pipeline;
use crate::query_handler::PipelineHandlerRef;

mod coerce;
mod mapping;
mod templates;

pub use templates::{
    handle_delete_index_template, handle_delete_legacy_template, handle_get_data_stream,
    handle_get_index, handle_get_index_template, handle_get_index_templates,
    handle_get_legacy_template, handle_get_legacy_templates, handle_head_index,
    handle_head_index_template, handle_head_legacy_template, handle_put_data_stream,
    handle_put_index, handle_put_index_template, handle_put_legacy_template,
};

// The headers for every response of Elasticsearch API.
static ELASTICSEARCH_HEADERS: Lazy<HeaderMap> = Lazy::new(|| {
    HeaderMap::from_iter([
        (
            axum::http::header::CONTENT_TYPE,
            HeaderValue::from_static("application/json"),
        ),
        (
            HeaderName::from_static("x-elastic-product"),
            HeaderValue::from_static("Elasticsearch"),
        ),
    ])
});

// The Elasticsearch version reported by the root (`GET /`) response.
const ELASTICSEARCH_VERSION: &str = "8.16.0";

/// Fake response for the Elasticsearch root (`GET /`) request, in the shape Elasticsearch
/// 8.16 returns. The Java clients parse every field and fail on a missing one.
#[axum_macros::debug_handler]
pub async fn handle_get_version() -> impl IntoResponse {
    let body = serde_json::json!({
        "name": "greptimedb",
        "cluster_name": "greptimedb",
        "cluster_uuid": "_na_",
        "version": {
            "number": ELASTICSEARCH_VERSION,
            "build_flavor": "default",
            "build_type": "tar",
            "build_hash": "unknown",
            "build_date": "2024-11-08T10:05:56.292914697Z",
            "build_snapshot": false,
            "lucene_version": "9.12.0",
            "minimum_wire_compatibility_version": "7.17.0",
            "minimum_index_compatibility_version": "7.0.0"
        },
        "tagline": "You Know, for Search"
    });
    (StatusCode::OK, elasticsearch_headers(), axum::Json(body))
}

// Return fake response for Elasticsearch license request.
// Reference: https://www.elastic.co/guide/en/elasticsearch/reference/current/get-license.html.
#[axum_macros::debug_handler]
pub async fn handle_get_license() -> impl IntoResponse {
    let body = serde_json::json!({
        "license": {
            "uid": "cbff45e7-c553-41f7-ae4f-9205eabd80xx",
            "type": "oss",
            "status": "active",
            "expiry_date_in_millis": 4891198687000_i64,
        }
    });
    (StatusCode::OK, elasticsearch_headers(), axum::Json(body))
}

/// Process `_bulk` API requests. Only support to create logs.
/// Reference: https://www.elastic.co/guide/en/elasticsearch/reference/current/docs-bulk.html#docs-bulk-api-request.
#[axum_macros::debug_handler]
pub async fn handle_bulk_api(
    State(log_state): State<LogState>,
    Query(params): Query<LogIngesterQueryParams>,
    Extension(query_ctx): Extension<QueryContext>,
    TypedHeader(_content_type): TypedHeader<ContentType>,
    headers: HeaderMap,
    payload: String,
) -> impl IntoResponse {
    do_handle_bulk_api(log_state, None, params, query_ctx, headers, payload).await
}

/// Process `/${index}/_bulk` API requests. Only support to create logs.
/// Reference: https://www.elastic.co/guide/en/elasticsearch/reference/current/docs-bulk.html#docs-bulk-api-request.
#[axum_macros::debug_handler]
pub async fn handle_bulk_api_with_index(
    State(log_state): State<LogState>,
    Path(index): Path<String>,
    Query(params): Query<LogIngesterQueryParams>,
    Extension(query_ctx): Extension<QueryContext>,
    TypedHeader(_content_type): TypedHeader<ContentType>,
    headers: HeaderMap,
    payload: String,
) -> impl IntoResponse {
    do_handle_bulk_api(log_state, Some(index), params, query_ctx, headers, payload).await
}

async fn do_handle_bulk_api(
    log_state: LogState,
    index: Option<String>,
    params: LogIngesterQueryParams,
    mut query_ctx: QueryContext,
    headers: HeaderMap,
    payload: String,
) -> Response {
    let start = Instant::now();
    debug!(
        "Received bulk request, params: {:?}, payload: {:?}",
        params, payload
    );

    // The `schema` is already set in the query_ctx in auth process.
    query_ctx.set_channel(Channel::Elasticsearch);
    query_ctx.set_extension(SEMANTIC_SIGNAL_TYPE, SIGNAL_TYPE_LOG);
    query_ctx.set_extension(SEMANTIC_SOURCE, SOURCE_ELASTICSEARCH);

    let db = query_ctx.current_schema();

    // Record the ingestion time histogram.
    let _timer = METRIC_ELASTICSEARCH_LOGS_INGESTION_ELAPSED
        .with_label_values(&[&db])
        .start_timer();

    // If pipeline_name is not provided, use the internal pipeline.
    let pipeline_name = params.pipeline_name.as_deref().unwrap_or_else(|| {
        headers
            .get(GREPTIME_PIPELINE_NAME_HEADER_NAME)
            .and_then(|v| v.to_str().ok())
            .unwrap_or(GREPTIME_INTERNAL_IDENTITY_PIPELINE_NAME)
    });

    // The pipeline version can be selected with the `version` query parameter or the
    // `x-greptime-pipeline-version` header; the query parameter takes precedence, consistent
    // with how `pipeline_name` is resolved above. Without either, the latest version is used.
    // Read the header through the shared extractor so a present but non-UTF-8 value is
    // rejected with 400 instead of silently falling back to the latest pipeline.
    let header_version = if params.version.is_none() {
        match string_value_from_header(&headers, &[GREPTIME_PIPELINE_VERSION_HEADER_NAME]) {
            Ok(version) => version,
            Err((status, reason)) => {
                return es_error(status, "illegal_argument_exception", &reason);
            }
        }
    } else {
        None
    };
    let pipeline_version = params.version.as_deref().or(header_version.as_deref());

    // Read the ndjson payload and convert it to a vector of Value.
    let ParsedBulk {
        mut items,
        requests,
    } = match parse_bulk_request(&payload, &index, &params.msg_field) {
        Ok(parsed) => parsed,
        Err(e) => {
            return es_error(
                StatusCode::BAD_REQUEST,
                "illegal_argument_exception",
                &e.output_msg(),
            );
        }
    };
    let executed: Vec<usize> = requests.iter().map(|(item, _)| *item).collect();

    let ignore_errors = params
        .ignore_errors
        .unwrap_or(log_state.log_handler.pipeline_options().ignore_errors);
    let custom_time_index = params.custom_time_index.map(|s| (s, ignore_errors));
    let pipeline_result = to_pipeline_version(pipeline_version).and_then(|version| {
        PipelineDefinition::from_name(pipeline_name, version, custom_time_index)
    });
    match pipeline_result {
        Err(e) => {
            error!(e; "Failed to ingest logs");
            fail_pending(&mut items, &e);
        }
        Ok(_) if requests.is_empty() => {}
        Ok(pipeline) => {
            let pipeline_params = GreptimePipelineParams::from_map(
                extract_pipeline_params_map_from_headers(&headers),
            );
            // A document the pipeline cannot process is a failed item, not a skipped one.
            let _ = pipeline_params.skip_error.set(false);
            if let Err(e) = ingest_bulk(
                &log_state.log_handler,
                pipeline,
                ignore_errors,
                requests,
                &mut items,
                Arc::new(query_ctx),
                pipeline_params,
            )
            .await
            {
                error!(e; "Failed to ingest logs");
                fail_pending(&mut items, &e);
            }
        }
    }

    let created = items
        .iter()
        .filter(|item| item.result == ItemResult::Created)
        .count();
    METRIC_ELASTICSEARCH_LOGS_DOCS_COUNT
        .with_label_values(&[&db])
        .inc_by(created as u64);

    // Like before per-item results, a request none of whose documents could be written
    // answers with the status of the failure; items rejected while parsing do not count.
    let written = executed
        .iter()
        .any(|i| matches!(items[*i].result, ItemResult::Created | ItemResult::Noop));
    let status = if written {
        StatusCode::OK
    } else {
        executed
            .iter()
            .find_map(|i| match &items[*i].result {
                ItemResult::Failed(status, _) => Some(*status),
                _ => None,
            })
            .unwrap_or(StatusCode::OK)
    };
    (
        status,
        elasticsearch_headers(),
        axum::Json(bulk_items_response(
            start.elapsed().as_millis() as i64,
            &items,
            accepts_v7_compatibility(&headers),
        )),
    )
        .into_response()
}

/// Runs the pipeline over each document and writes the rows, with the index options that
/// the stored Elasticsearch mappings ask for on new string columns, and sets the result of
/// each document's item. An error is a failure before any write, shared by the items that
/// have no result yet.
async fn ingest_bulk(
    handler: &PipelineHandlerRef,
    pipeline: PipelineDefinition,
    ignore_errors: bool,
    requests: Vec<(usize, PipelineIngestRequest)>,
    items: &mut [BulkItem],
    query_ctx: QueryContextRef,
    pipeline_params: GreptimePipelineParams,
) -> ServersResult<()> {
    let exec_timer = Instant::now();
    let mut tables: HashMap<String, Option<TableRef>> = HashMap::new();
    for (_, req) in &requests {
        if !tables.contains_key(&req.table) {
            let table = handler.get_table(&req.table, &query_ctx).await?;
            tables.insert(req.table.clone(), table);
        }
    }

    // With the identity pipeline and no explicit time index, a new table takes `@timestamp`
    // as its time index, in milliseconds, when its first document has it, like the `date`
    // field Elasticsearch maps it to. A table whose time index is already `@timestamp`
    // keeps reading it at the column's precision.
    let mut date_units: HashMap<String, TimeUnit> = HashMap::new();
    if matches!(pipeline, PipelineDefinition::GreptimeIdentityPipeline(None)) {
        let mut decided = HashSet::new();
        for (_, req) in &requests {
            if !decided.insert(req.table.as_str()) {
                continue;
            }
            let unit = match &tables[&req.table] {
                Some(table) => table
                    .schema()
                    .timestamp_column()
                    .filter(|c| c.name == ES_TIMESTAMP_FIELD)
                    .and_then(|c| c.data_type.as_timestamp())
                    .map(|t| t.unit()),
                None => req
                    .values
                    .first()
                    .and_then(VrlValue::as_object)
                    .filter(|doc| doc.contains_key(ES_TIMESTAMP_FIELD))
                    .map(|_| TimeUnit::Millisecond),
            };
            if let Some(unit) = unit {
                date_units.insert(req.table.clone(), unit);
            }
        }
    }
    let date_pipelines = [
        TimeUnit::Second,
        TimeUnit::Millisecond,
        TimeUnit::Microsecond,
        TimeUnit::Nanosecond,
    ]
    .map(|unit| {
        (
            unit,
            PipelineDefinition::GreptimeIdentityPipeline(Some(
                IdentityTimeIndex::ElasticsearchDate(
                    ES_TIMESTAMP_FIELD.to_string(),
                    unit,
                    ignore_errors,
                ),
            )),
        )
    });
    let channel = query_ctx.channel();
    let pipeline_ctx = PipelineContext::new(&pipeline, &pipeline_params, channel);
    let date_pipeline_ctxs = date_pipelines
        .iter()
        .map(|(unit, pipeline)| {
            (
                *unit,
                PipelineContext::new(pipeline, &pipeline_params, channel),
            )
        })
        .collect::<Vec<_>>();

    let mut docs = Vec::with_capacity(requests.len());
    for (item, req) in requests {
        let ctx = date_units
            .get(&req.table)
            .and_then(|unit| date_pipeline_ctxs.iter().find(|(u, _)| u == unit))
            .map_or(&pipeline_ctx, |(_, ctx)| ctx);
        let result = if ctx.pipeline_definition.is_identity() {
            let table = tables.get(&req.table).cloned().flatten();
            identity_pipeline(req.values, table, ctx)
                .map(|rows| ContextReq::from_opt_map(rows, req.table))
                .context(PipelineSnafu)
        } else {
            run_pipeline(handler, ctx, req, &query_ctx, true).await
        };
        match result {
            Err(e) => items[item].result = ItemResult::failed(&e),
            // The pipeline dropped the document, like an Elasticsearch `drop` processor.
            Ok(req)
                if req
                    .ref_all_req()
                    .all(|r| r.rows.as_ref().is_none_or(|rows| rows.rows.is_empty())) =>
            {
                items[item].result = ItemResult::Noop
            }
            Ok(req) => docs.push((item, req)),
        }
    }

    // A custom pipeline may route documents to other tables.
    for (_, req) in &docs {
        for insert in req.ref_all_req() {
            if !tables.contains_key(&insert.table_name) {
                let table = handler.get_table(&insert.table_name, &query_ctx).await?;
                tables.insert(insert.table_name.clone(), table);
            }
        }
    }

    // Leaving out an existing column with a default or `NOT NULL` is not the same as
    // writing null to it, so rows that differ in those columns are not merged.
    let keeps_omission = |table: &str, column: &str| {
        tables
            .get(table)
            .and_then(Option::as_ref)
            .and_then(|t| t.schema().column_schema_by_name(column).cloned())
            .is_some_and(|c| c.default_constraint().is_some() || !c.is_nullable())
    };
    let mut seen_types = HashMap::new();
    let mut merged = ContextReq::default();
    let mut doc_batches = Vec::with_capacity(docs.len());
    for (item, mut req) in docs {
        if let Err(error) = coerce::coerce_document(&mut req, &tables, &mut seen_types) {
            items[item].result = ItemResult::Failed(StatusCode::BAD_REQUEST, error);
            continue;
        }
        let keys = req.batch_keys(&keeps_omission);
        doc_batches.push((item, keys));
        merged.merge(req);
    }
    if doc_batches.is_empty() {
        return Ok(());
    }

    let mut metadata = templates::BulkMetadata::default();
    templates::apply_string_mappings(handler, &mut merged, &tables, &mut metadata, &query_ctx)
        .await?;
    let (keys, batches): (Vec<_>, Vec<_>) = merged
        .into_table_batches(query_ctx.clone(), &keeps_omission)
        .into_iter()
        .map(|(key, ctx, inserts)| (key, (ctx, inserts)))
        .unzip();
    let expected_rows: Vec<usize> = batches
        .iter()
        .map(|(_, inserts)| {
            inserts
                .inserts
                .iter()
                .map(|insert| insert.rows.as_ref().map_or(0, |rows| rows.rows.len()))
                .sum()
        })
        .collect();
    let mut outputs = handler.insert_all(batches).await?.into_iter();
    // A batch is written only when its insert reports its rows.
    let outputs: Vec<_> = keys
        .iter()
        .zip(expected_rows)
        .map(|(key, expected)| match outputs.next() {
            Some(Ok(Output {
                data: OutputData::AffectedRows(0),
                ..
            })) if expected > 0 => InternalSnafu {
                err_msg: format!("the write of table [{}] reported no rows", key.table),
            }
            .fail(),
            Some(output) => output,
            None => InternalSnafu {
                err_msg: format!("the write of table [{}] reported no result", key.table),
            }
            .fail(),
        })
        .collect();
    record_ingestion_metrics(
        &query_ctx.get_db_string(),
        &outputs,
        exec_timer,
        &METRIC_HTTP_LOGS_INGESTION_COUNTER,
        &METRIC_HTTP_LOGS_INGESTION_ELAPSED,
    );

    // Documents of one batch share one write, and its result. A document whose rows went
    // to several batches fails if any of them failed, though the others are written.
    let results: HashMap<BatchKey, Option<ItemResult>> = keys
        .into_iter()
        .zip(outputs)
        .map(|(key, output)| (key, output.err().map(|e| ItemResult::failed(&e))))
        .collect();
    for (item, keys) in doc_batches {
        let failure = keys
            .iter()
            .find_map(|key| results.get(key).cloned().flatten());
        items[item].result = failure.unwrap_or(ItemResult::Created);
    }

    let mut created: Vec<String> = results
        .iter()
        .filter(|(key, failure)| {
            failure.is_none() && tables.get(&key.table).is_some_and(Option::is_none)
        })
        .map(|(key, _)| key.table.clone())
        .collect();
    created.sort();
    created.dedup();
    // The documents are written; failing to record what the new tables mean to
    // Elasticsearch must not report them as failed.
    if let Err(e) =
        templates::record_created_tables(handler, &created, &mut metadata, &query_ctx).await
    {
        error!(e; "Failed to record the Elasticsearch indices created by a bulk request");
    }
    Ok(())
}

/// The field Elasticsearch clients put a document's time in.
const ES_TIMESTAMP_FIELD: &str = "@timestamp";

/// Whether the client asked for Elasticsearch 7 compatible responses, as the 7.x
/// high-level REST client does against Elasticsearch 8.
fn accepts_v7_compatibility(headers: &HeaderMap) -> bool {
    headers
        .get_all(axum::http::header::ACCEPT)
        .iter()
        .chain(headers.get_all(axum::http::header::CONTENT_TYPE).iter())
        .filter_map(|v| v.to_str().ok())
        .any(|v| v.replace(' ', "").contains("compatible-with=7"))
}

/// One action of a `_bulk` request, in request order.
#[derive(Debug, PartialEq)]
struct BulkItem {
    /// `create` or `index`.
    action: &'static str,
    index: String,
    id: Option<String>,
    result: ItemResult,
}

#[derive(Debug, Clone, PartialEq)]
enum ItemResult {
    /// Accepted and not processed yet.
    Pending,
    Created,
    /// Dropped by the pipeline.
    Noop,
    /// The HTTP status and the Elasticsearch error of the item.
    Failed(StatusCode, Value),
}

impl ItemResult {
    fn failed(error: &impl ErrorExt) -> Self {
        // Elasticsearch clients inspect `items[].<action>.status`, so report the
        // HTTP status rather than GreptimeDB's internal status code.
        ItemResult::Failed(
            status_code_to_http_status(&error.status_code()),
            json!({"type": "illegal_argument_exception", "reason": error.output_msg()}),
        )
    }
}

/// Every item still pending carries the error, so a client that reads the items, not
/// the HTTP status, does not take an unwritten document as created.
fn fail_pending(items: &mut [BulkItem], error: &impl ErrorExt) {
    let failed = ItemResult::failed(error);
    for item in items
        .iter_mut()
        .filter(|item| item.result == ItemResult::Pending)
    {
        item.result = failed.clone();
    }
}

#[derive(Debug, PartialEq)]
struct ParsedBulk {
    items: Vec<BulkItem>,
    /// The documents of the items not rejected while parsing, with their item's position.
    requests: Vec<(usize, PipelineIngestRequest)>,
}

/// The response of a bulk request in the shape of Elasticsearch's, e.g.
/// `{"took":1,"errors":false,"items":[{"index":{"_index":"logs","_id":"1","_version":1,"result":"created",...,"status":201}}]}`.
/// Clients such as the Elasticsearch Java client require the `_shards`, `_seq_no` and
/// `_primary_term` of a written document.
fn bulk_items_response(took_ms: i64, items: &[BulkItem], v7_compatibility: bool) -> Value {
    let mut errors = false;
    let items = items
        .iter()
        .map(|item| {
            let mut body = serde_json::Map::new();
            body.insert("_index".to_string(), json!(item.index));
            if v7_compatibility {
                body.insert("_type".to_string(), json!("_doc"));
            }
            if let Some(id) = &item.id {
                body.insert("_id".to_string(), json!(id));
            }
            match &item.result {
                ItemResult::Created => {
                    body.insert("_version".to_string(), json!(1));
                    body.insert("result".to_string(), json!("created"));
                    body.insert(
                        "_shards".to_string(),
                        json!({"total": 1, "successful": 1, "failed": 0}),
                    );
                    body.insert("_seq_no".to_string(), json!(0));
                    body.insert("_primary_term".to_string(), json!(1));
                    body.insert("status".to_string(), json!(StatusCode::CREATED.as_u16()));
                }
                ItemResult::Noop => {
                    body.insert("_version".to_string(), json!(-1));
                    body.insert("result".to_string(), json!("noop"));
                    body.insert(
                        "_shards".to_string(),
                        json!({"total": 0, "successful": 0, "failed": 0}),
                    );
                    body.insert("status".to_string(), json!(StatusCode::OK.as_u16()));
                }
                ItemResult::Failed(status, error) => {
                    errors = true;
                    body.insert("status".to_string(), json!(status.as_u16()));
                    body.insert("error".to_string(), error.clone());
                }
                ItemResult::Pending => {
                    errors = true;
                    body.insert(
                        "status".to_string(),
                        json!(StatusCode::INTERNAL_SERVER_ERROR.as_u16()),
                    );
                    body.insert(
                        "error".to_string(),
                        json!({"type": "exception", "reason": "the document was not processed"}),
                    );
                }
            }
            json!({ item.action: body })
        })
        .collect::<Vec<_>>();
    json!({
        "took": took_ms,
        "errors": errors,
        "items": items,
    })
}

/// An Elasticsearch error response:
/// `{"error":{"root_cause":[{"type":"...","reason":"..."}],"type":"...","reason":"..."},"status":400}`.
pub(crate) fn es_error(status: StatusCode, ty: &str, reason: &str) -> Response {
    (
        status,
        elasticsearch_headers(),
        axum::Json(json!({
            "error": {
                "root_cause": [{"type": ty, "reason": reason}],
                "type": ty,
                "reason": reason,
            },
            "status": status.as_u16(),
        })),
    )
        .into_response()
}

/// Answers a request no route handles the way Elasticsearch does.
pub async fn handle_unknown_request(method: Method, uri: Uri) -> Response {
    (
        StatusCode::BAD_REQUEST,
        elasticsearch_headers(),
        axum::Json(json!({
            "error": format!("no handler found for uri [{uri}] and method [{method}]"),
        })),
    )
        .into_response()
}

/// `_refresh`: written rows are visible to queries without a refresh.
pub async fn handle_refresh() -> Response {
    (
        StatusCode::OK,
        elasticsearch_headers(),
        axum::Json(json!({"_shards": {"total": 1, "successful": 1, "failed": 0}})),
    )
        .into_response()
}

/// Returns the headers for every response of Elasticsearch API.
pub fn elasticsearch_headers() -> HeaderMap {
    ELASTICSEARCH_HEADERS.clone()
}

/// The column that stores the `_id` of a document from the action line.
const ID_COLUMN: &str = "_id";

// Parse the Elasticsearch bulk request and convert it to multiple LogIngestRequests.
// The input will be Elasticsearch bulk request in NDJSON format.
// For example, the input will be like this:
// { "index" : { "_index" : "test", "_id" : "1" } }
// { "field1" : "value1" }
// { "index" : { "_index" : "test", "_id" : "2" } }
// { "field2" : "value2" }
//
// The `_id` of an action is stored in the `_id` column of the document's row. `create` and
// `index` both append: nothing checks that an `_id` is unique, so a document written twice
// with the same `_id` is stored twice, and `index` does not replace the earlier one.
fn parse_bulk_request(
    input: &str,
    index_from_url: &Option<String>,
    msg_field: &Option<String>,
) -> ServersResult<ParsedBulk> {
    // Read the ndjson payload and convert it to `Vec<Value>`. Return error if the input is not a valid JSON.
    let values: Vec<VrlValue> = Deserializer::from_str(input)
        .into_iter::<VrlValue>()
        .collect::<Result<_, _>>()
        .context(ParseJsonSnafu)?;

    // Check if the input is empty.
    ensure!(
        !values.is_empty(),
        InvalidElasticsearchInputSnafu {
            reason: "empty bulk request".to_string(),
        }
    );

    let mut items = Vec::with_capacity(values.len() / 2);
    let mut requests = Vec::with_capacity(values.len() / 2);
    let mut values = values.into_iter();

    // Read the ndjson payload and convert it to a (index, value) vector.
    // For Elasticsearch post `_bulk` API, each chunk contains two objects:
    //   1. The first object is the command, it should be `create` or `index`.
    //   2. The second object is the document data.
    while let Some(cmd) = values.next() {
        let mut cmd = cmd.into_object();
        let (action, (index, id)) = if let Some(cmd) = cmd.as_mut().and_then(|c| c.remove("create"))
        {
            ("create", parse_action(cmd)?)
        } else if let Some(cmd) = cmd.as_mut().and_then(|c| c.remove("index")) {
            ("index", parse_action(cmd)?)
        } else {
            return InvalidElasticsearchInputSnafu {
                reason: format!(
                    "invalid bulk request, expected 'create' or 'index' but got {:?}",
                    cmd
                ),
            }
            .fail();
        };

        // Read the second object to get the document data. An action without one fails
        // the whole request before anything is written, so no item goes unanswered.
        let Some(document) = values.next() else {
            return InvalidElasticsearchInputSnafu {
                reason: format!(
                    "the [{action}] action of item [{}] has no document",
                    items.len()
                ),
            }
            .fail();
        };
        // If the msg_field is provided, fetch the value of the field from the document data.
        let mut log_value = if let Some(msg_field) = msg_field {
            get_log_value_from_msg_field(document, msg_field)
        } else {
            document
        };

        let Some(index) = index.or_else(|| index_from_url.clone()) else {
            return InvalidElasticsearchInputSnafu {
                reason: "missing index in bulk request".to_string(),
            }
            .fail();
        };

        let error =
            invalid_index_error(&index).or_else(|| attach_id(&mut log_value, id.as_deref()));
        let result = match error {
            Some(error) => ItemResult::Failed(StatusCode::BAD_REQUEST, error),
            None => {
                requests.push((
                    items.len(),
                    PipelineIngestRequest {
                        table: index.clone(),
                        values: vec![log_value],
                    },
                ));
                ItemResult::Pending
            }
        };
        items.push(BulkItem {
            action,
            index,
            id,
            result,
        });
    }

    debug!(
        "Received {} log ingest requests: {:?}",
        requests.len(),
        requests
    );

    Ok(ParsedBulk { items, requests })
}

/// Reads `_index` and `_id` from an action. We take the index as the table name in GreptimeDB.
fn parse_action(v: VrlValue) -> ServersResult<(Option<String>, Option<String>)> {
    let Some(mut action) = v.into_object() else {
        return Ok((None, None));
    };

    let index = match action.remove("_index") {
        None => None,
        Some(VrlValue::Bytes(index)) => Some(String::from_utf8_lossy(&index).to_string()),
        // If the `_index` exists, it should be a string.
        Some(_) => {
            return InvalidElasticsearchInputSnafu {
                reason: "index is not a string in bulk request",
            }
            .fail();
        }
    };

    // Elasticsearch takes the string form of a scalar `_id`.
    let id = match action.remove("_id") {
        None | Some(VrlValue::Null) => None,
        Some(VrlValue::Bytes(id)) => Some(String::from_utf8_lossy(&id).to_string()),
        Some(id @ (VrlValue::Integer(_) | VrlValue::Float(_) | VrlValue::Boolean(_))) => {
            Some(id.to_string())
        }
        Some(_) => {
            return InvalidElasticsearchInputSnafu {
                reason: "_id is not a string in bulk request",
            }
            .fail();
        }
    };

    Ok((index, id))
}

/// Why `index` cannot name an index. `PUT /<index>` and `_bulk` share the rule: the
/// table name rule `_bulk` applied before. It accepts some names Elasticsearch rejects,
/// such as uppercase ones or ones with `:` or `#`, so that writes that worked keep working.
pub(crate) fn invalid_index_reason(index: &str) -> Option<String> {
    if NAME_PATTERN_REG.is_match(index) {
        None
    } else {
        Some(format!("must match {NAME_PATTERN}"))
    }
}

/// Rejects the document of an invalid index on its own, so the other documents of the
/// request are still written.
fn invalid_index_error(index: &str) -> Option<Value> {
    let reason = invalid_index_reason(index)?;
    Some(json!({
        "type": "invalid_index_name_exception",
        "reason": format!("Invalid index name [{index}], {reason}"),
        "index": index,
        "index_uuid": "_na_",
    }))
}

/// Puts the action's `_id` into the document, or returns the Elasticsearch error that rejects
/// the document.
fn attach_id(document: &mut VrlValue, id: Option<&str>) -> Option<Value> {
    let VrlValue::Object(fields) = document else {
        // Without an `_id`, the pipeline decides what a non-object document means.
        return id.map(|_| {
            json!({
                "type": "document_parsing_exception",
                "reason": "Malformed content, must start with an object",
            })
        });
    };

    if let Some(value) = fields.get(ID_COLUMN) {
        let preview = match value {
            VrlValue::Bytes(bytes) => String::from_utf8_lossy(bytes).to_string(),
            value => value.to_string(),
        };
        let document_id = id
            .map(|id| format!(" in document with id '{id}'"))
            .unwrap_or_default();
        return Some(json!({
            "type": "document_parsing_exception",
            "reason": format!(
                "failed to parse field [_id] of type [_id]{document_id}. Preview of field's value: '{preview}'"
            ),
            "caused_by": {
                "type": "document_parsing_exception",
                "reason": "Field [_id] is a metadata field and cannot be added inside a document. Use the index API request parameters.",
            },
        }));
    }

    if let Some(id) = id {
        fields.insert(ID_COLUMN.into(), VrlValue::Bytes(id.to_string().into()));
    }
    None
}

// If the msg_field is provided, fetch the value of the field from the document data.
// For example, if the `msg_field` is `message`, and the document data is `{"message":"hello"}`, the log value will be Value::String("hello").
fn get_log_value_from_msg_field(v: VrlValue, msg_field: &str) -> VrlValue {
    let VrlValue::Object(mut m) = v else {
        return v;
    };

    if let Some(message) = m.remove(msg_field) {
        match message {
            VrlValue::Bytes(bytes) => {
                match serde_json::from_slice::<VrlValue>(&bytes) {
                    Ok(v) => v,
                    // If the message is not a valid JSON, return a map with the original message key and value.
                    Err(_) => {
                        let map = BTreeMap::from([(
                            msg_field.to_string().into(),
                            VrlValue::Bytes(bytes),
                        )]);
                        VrlValue::Object(map)
                    }
                }
            }
            // If the message is not a string, just use the original message as the log value.
            _ => message,
        }
    } else {
        // If the msg_field is not found, just use the original message as the log value.
        VrlValue::Object(m)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_failed_items_mask_internal_errors() {
        let err = servers_api::error::InternalSnafu {
            err_msg: "region worker crashed",
        }
        .build();
        let mut items = [BulkItem {
            action: "create",
            index: "logs".to_string(),
            id: None,
            result: ItemResult::Pending,
        }];
        fail_pending(&mut items, &err);
        let body = bulk_items_response(1, &items, false);
        assert_eq!(
            body["items"][0]["create"],
            json!({
                "_index": "logs",
                "status": 500,
                "error": {"type": "illegal_argument_exception", "reason": err.output_msg()}
            })
        );
        assert!(!err.output_msg().contains("region worker crashed"));
    }

    #[test]
    fn test_invalid_index_reason() {
        for (index, valid) in [
            ("logs-app.1@x_y", true),
            ("logs", true),
            // Accepted by `_bulk` before, though Elasticsearch rejects them.
            ("Logs", true),
            ("_logs", true),
            ("logs:a#b", true),
            ("1logs", false),
            (".hidden", false),
            ("logs*", false),
            ("logs a", false),
            ("日志", false),
        ] {
            assert_eq!(invalid_index_reason(index).is_none(), valid, "{index}");
        }
    }

    #[test]
    fn test_parse_bulk_request() {
        let test_cases = vec![
            // Normal case.
            (
                r#"
                {"create":{"_index":"test","_id":"1"}}
                {"foo1":"foo1_value", "bar1":"bar1_value"}
                {"create":{"_index":"test","_id":"2"}}
                {"foo2":"foo2_value","bar2":"bar2_value"}
                "#,
                None,
                None,
                Ok(vec![
                    PipelineIngestRequest {
                        table: "test".to_string(),
                        values: vec![
                            json!({"foo1": "foo1_value", "bar1": "bar1_value", "_id": "1"}).into(),
                        ],
                    },
                    PipelineIngestRequest {
                        table: "test".to_string(),
                        values: vec![
                            json!({"foo2": "foo2_value", "bar2": "bar2_value", "_id": "2"}).into(),
                        ],
                    },
                ]),
            ),
            // Case with index.
            (
                r#"
                {"create":{"_index":"test","_id":"1"}}
                {"foo1":"foo1_value", "bar1":"bar1_value"}
                {"create":{"_index":"logs","_id":"2"}}
                {"foo2":"foo2_value","bar2":"bar2_value"}
                "#,
                Some("logs".to_string()),
                None,
                Ok(vec![
                    PipelineIngestRequest {
                        table: "test".to_string(),
                        values: vec![
                            json!({"foo1": "foo1_value", "bar1": "bar1_value", "_id": "1"}).into(),
                        ],
                    },
                    PipelineIngestRequest {
                        table: "logs".to_string(),
                        values: vec![
                            json!({"foo2": "foo2_value", "bar2": "bar2_value", "_id": "2"}).into(),
                        ],
                    },
                ]),
            ),
            // Case with index.
            (
                r#"
                {"create":{"_index":"test","_id":"1"}}
                {"foo1":"foo1_value", "bar1":"bar1_value"}
                {"create":{"_index":"logs","_id":"2"}}
                {"foo2":"foo2_value","bar2":"bar2_value"}
                "#,
                Some("logs".to_string()),
                None,
                Ok(vec![
                    PipelineIngestRequest {
                        table: "test".to_string(),
                        values: vec![
                            json!({"foo1": "foo1_value", "bar1": "bar1_value", "_id": "1"}).into(),
                        ],
                    },
                    PipelineIngestRequest {
                        table: "logs".to_string(),
                        values: vec![
                            json!({"foo2": "foo2_value", "bar2": "bar2_value", "_id": "2"}).into(),
                        ],
                    },
                ]),
            ),
            // An action without a document fails the request.
            (
                r#"
                {"create":{"_index":"test","_id":"1"}}
                {"foo1":"foo1_value", "bar1":"bar1_value"}
                {"create":{"_index":"logs","_id":"2"}}
                "#,
                Some("logs".to_string()),
                None,
                Err(InvalidElasticsearchInputSnafu {
                    reason: "no document".to_string(),
                }),
            ),
            (
                r#"{"create":{"_index":"logs"}}"#,
                None,
                None,
                Err(InvalidElasticsearchInputSnafu {
                    reason: "no document".to_string(),
                }),
            ),
            // Specify the `data` field as the message field and the value is a JSON string.
            (
                r#"
                {"create":{"_index":"test","_id":"1"}}
                {"data":"{\"foo1\":\"foo1_value\", \"bar1\":\"bar1_value\"}", "not_data":"not_data_value"}
                {"create":{"_index":"test","_id":"2"}}
                {"data":"{\"foo2\":\"foo2_value\", \"bar2\":\"bar2_value\"}", "not_data":"not_data_value"}
                "#,
                None,
                Some("data".to_string()),
                Ok(vec![
                    PipelineIngestRequest {
                        table: "test".to_string(),
                        values: vec![
                            json!({"foo1": "foo1_value", "bar1": "bar1_value", "_id": "1"}).into(),
                        ],
                    },
                    PipelineIngestRequest {
                        table: "test".to_string(),
                        values: vec![
                            json!({"foo2": "foo2_value", "bar2": "bar2_value", "_id": "2"}).into(),
                        ],
                    },
                ]),
            ),
            // Simulate the log data from Logstash.
            (
                r#"
                {"create":{"_id":null,"_index":"logs-generic-default","routing":null}}
                {"message":"172.16.0.1 - - [25/May/2024:20:19:37 +0000] \"GET /contact HTTP/1.1\" 404 162 \"-\" \"Mozilla/5.0 (iPhone; CPU iPhone OS 14_0 like Mac OS X) AppleWebKit/605.1.15 (KHTML, like Gecko) Version/14.0 Mobile/15E148 Safari/604.1\"","@timestamp":"2025-01-04T04:32:13.868962186Z","event":{"original":"172.16.0.1 - - [25/May/2024:20:19:37 +0000] \"GET /contact HTTP/1.1\" 404 162 \"-\" \"Mozilla/5.0 (iPhone; CPU iPhone OS 14_0 like Mac OS X) AppleWebKit/605.1.15 (KHTML, like Gecko) Version/14.0 Mobile/15E148 Safari/604.1\""},"host":{"name":"orbstack"},"log":{"file":{"path":"/var/log/nginx/access.log"}},"@version":"1","data_stream":{"type":"logs","dataset":"generic","namespace":"default"}}
                {"create":{"_id":null,"_index":"logs-generic-default","routing":null}}
                {"message":"10.0.0.1 - - [25/May/2024:20:18:37 +0000] \"GET /images/logo.png HTTP/1.1\" 304 0 \"-\" \"Mozilla/5.0 (X11; Ubuntu; Linux x86_64; rv:89.0) Gecko/20100101 Firefox/89.0\"","@timestamp":"2025-01-04T04:32:13.868723810Z","event":{"original":"10.0.0.1 - - [25/May/2024:20:18:37 +0000] \"GET /images/logo.png HTTP/1.1\" 304 0 \"-\" \"Mozilla/5.0 (X11; Ubuntu; Linux x86_64; rv:89.0) Gecko/20100101 Firefox/89.0\""},"host":{"name":"orbstack"},"log":{"file":{"path":"/var/log/nginx/access.log"}},"@version":"1","data_stream":{"type":"logs","dataset":"generic","namespace":"default"}}
                "#,
                None,
                Some("message".to_string()),
                Ok(vec![
                    PipelineIngestRequest {
                        table: "logs-generic-default".to_string(),
                        values: vec![
                            json!({"message": "172.16.0.1 - - [25/May/2024:20:19:37 +0000] \"GET /contact HTTP/1.1\" 404 162 \"-\" \"Mozilla/5.0 (iPhone; CPU iPhone OS 14_0 like Mac OS X) AppleWebKit/605.1.15 (KHTML, like Gecko) Version/14.0 Mobile/15E148 Safari/604.1\""}).into(),
                        ],
                    },
                    PipelineIngestRequest {
                        table: "logs-generic-default".to_string(),
                        values: vec![
                            json!({"message": "10.0.0.1 - - [25/May/2024:20:18:37 +0000] \"GET /images/logo.png HTTP/1.1\" 304 0 \"-\" \"Mozilla/5.0 (X11; Ubuntu; Linux x86_64; rv:89.0) Gecko/20100101 Firefox/89.0\""}).into(),
                        ],
                    },
                ]),
            ),
            // With invalid bulk request.
            (
                r#"
                { "not_create_or_index" : { "_index" : "test", "_id" : "1" } }
                { "foo1" : "foo1_value", "bar1" : "bar1_value" }
                "#,
                None,
                None,
                Err(InvalidElasticsearchInputSnafu {
                    reason: "it's a invalid bulk request".to_string(),
                }),
            ),
        ];

        for (input, index, msg_field, expected) in test_cases {
            let requests = parse_bulk_request(input, &index, &msg_field)
                .map(|p| p.requests.into_iter().map(|(_, r)| r).collect::<Vec<_>>());
            if let Ok(expected) = expected {
                assert_eq!(requests.unwrap(), expected);
            } else {
                assert!(requests.is_err());
            }
        }
    }

    #[test]
    fn test_parse_bulk_request_ids() {
        let input = r#"
            {"index":{"_index":"logs","_id":7}}
            {"a":"x"}
            {"create":{"_index":"logs"}}
            {"a":"y"}
            {"create":{"_index":"logs","_id":"3"}}
            {"_id":"q","a":"z"}
            {"index":{"_index":"logs"}}
            {"_id":"q"}
            {"index":{"_index":"logs","_id":"5"}}
            "not an object"
            {"create":{"_index":"logs"}}
            "no id"
        "#;
        let ParsedBulk {
            mut items,
            requests,
        } = parse_bulk_request(input, &None, &None).unwrap();
        assert_eq!(
            requests.iter().map(|(i, _)| *i).collect::<Vec<_>>(),
            vec![0, 1, 5]
        );
        for item in items.iter_mut() {
            if item.result == ItemResult::Pending {
                item.result = ItemResult::Created;
            }
        }

        let requests: Vec<VrlValue> = requests
            .into_iter()
            .flat_map(|(_, r)| {
                assert_eq!(r.table, "logs");
                r.values
            })
            .collect();
        assert_eq!(
            requests,
            vec![
                json!({"a": "x", "_id": "7"}).into(),
                json!({"a": "y"}).into(),
                VrlValue::from("no id"),
            ]
        );

        let response = bulk_items_response(1, &items, false);
        assert_eq!(response["errors"], json!(true));
        let source_id_error = |reason: &str| {
            json!({
                "type": "document_parsing_exception",
                "reason": reason,
                "caused_by": {
                    "type": "document_parsing_exception",
                    "reason": "Field [_id] is a metadata field and cannot be added inside a document. Use the index API request parameters.",
                },
            })
        };
        let created = |action: &str, id: Option<&str>| {
            let mut item = json!({
                "_index": "logs",
                "_version": 1,
                "result": "created",
                "_shards": {"total": 1, "successful": 1, "failed": 0},
                "_seq_no": 0,
                "_primary_term": 1,
                "status": 201,
            });
            if let Some(id) = id {
                item["_id"] = json!(id);
            }
            json!({ action: item })
        };
        assert_eq!(
            response["items"],
            json!([
                created("index", Some("7")),
                created("create", None),
                {"create": {"_index": "logs", "_id": "3", "status": 400, "error": source_id_error(
                    "failed to parse field [_id] of type [_id] in document with id '3'. Preview of field's value: 'q'"
                )}},
                {"index": {"_index": "logs", "status": 400, "error": source_id_error(
                    "failed to parse field [_id] of type [_id]. Preview of field's value: 'q'"
                )}},
                {"index": {"_index": "logs", "_id": "5", "status": 400, "error": {
                    "type": "document_parsing_exception",
                    "reason": "Malformed content, must start with an object",
                }}},
                created("create", None),
            ])
        );

        assert!(
            parse_bulk_request(
                r#"{"index":{"_index":"logs","_id":{"a":1}}}
            {"a":"x"}"#,
                &None,
                &None
            )
            .is_err()
        );
    }
}
