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

//! Elasticsearch index template, index creation and data stream APIs, as far as log
//! shippers call them before writing with `_bulk`: they store the mappings that decide
//! which new string columns are `text` and which are `keyword`.
//!
//! Elasticsearch keeps templates cluster-wide. Here they belong to the database of the
//! request, like the tables `_bulk` writes, so a writer of one database cannot change how
//! another database indexes its columns.

use std::collections::HashMap;
use std::sync::{Arc, LazyLock};

use api::v1::column_def::{options_from_fulltext, options_from_skipping};
use api::v1::{ColumnDataType, ColumnOptions, SemanticType};
use axum::Extension;
use axum::extract::{Path, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use common_error::ext::ErrorExt;
use datatypes::schema::{FulltextOptions, SkippingIndexOptions};
use pipeline::ContextReq;
use serde_json::{Map, Value, json};
use servers_api::error::{ParseJsonSnafu, Result as ServersResult, status_code_to_http_status};
use servers_api::query_handler::{ElasticsearchMetadataKind, PipelineHandlerRef};
use session::context::{QueryContext, QueryContextRef};
use snafu::ResultExt;
use table::TableRef;

use crate::elasticsearch::mapping::{self, StringIntent};
use crate::elasticsearch::{elasticsearch_headers, es_error, invalid_index_reason};
use crate::http::event::LogState;

static TEXT_OPTIONS: LazyLock<ColumnOptions> = LazyLock::new(|| {
    let options = FulltextOptions {
        enable: true,
        ..Default::default()
    };
    options_from_fulltext(&options)
        .expect("fulltext options serialize")
        .expect("fulltext options are not empty")
});

static KEYWORD_OPTIONS: LazyLock<ColumnOptions> = LazyLock::new(|| {
    options_from_skipping(&SkippingIndexOptions::default())
        .expect("skipping index options serialize")
        .expect("skipping index options are not empty")
});

type Documents = Vec<(String, Value)>;

/// The stored metadata one `_bulk` request reads: the templates at most once, and the
/// `PUT /<index>` body of each table at most once, so the index options of new columns
/// and the data stream decision for a new table come from the same read.
#[derive(Default)]
pub(super) struct BulkMetadata {
    templates: Option<(Documents, Documents)>,
    indices: HashMap<String, Option<Value>>,
}

impl BulkMetadata {
    async fn templates(
        &mut self,
        handler: &PipelineHandlerRef,
        query_ctx: &QueryContextRef,
    ) -> ServersResult<&(Documents, Documents)> {
        if self.templates.is_none() {
            let db = query_ctx.current_schema();
            let index_templates = list_documents(
                handler,
                ElasticsearchMetadataKind::IndexTemplate,
                &db,
                None,
                query_ctx,
            )
            .await?;
            let legacy_templates = list_documents(
                handler,
                ElasticsearchMetadataKind::LegacyTemplate,
                &db,
                None,
                query_ctx,
            )
            .await?;
            self.templates = Some((index_templates, legacy_templates));
        }
        // SAFETY: set above.
        Ok(self.templates.as_ref().unwrap())
    }

    /// The stored `PUT /<index>` body of `index`, live or not.
    async fn stored_index(
        &mut self,
        handler: &PipelineHandlerRef,
        index: &str,
        query_ctx: &QueryContextRef,
    ) -> ServersResult<Option<&Value>> {
        if !self.indices.contains_key(index) {
            let stored =
                stored_document(handler, ElasticsearchMetadataKind::Index, index, query_ctx)
                    .await?;
            self.indices.insert(index.to_string(), stored);
        }
        Ok(self.indices[index].as_ref())
    }
}

/// Gives the new string columns of the inserts the index options their Elasticsearch
/// mapping asks for: a full-text index for `text`, a skipping index for `keyword`.
///
/// Options only take effect where an insert creates the table or adds the column, so
/// the stored mappings are read only when an insert brings a string column the table does
/// not have yet. `tables` holds every table of `reqs`, `None` for one that does not exist
/// yet. Columns that already carry options, or that no mapping covers, are left alone.
pub(super) async fn apply_string_mappings(
    handler: &PipelineHandlerRef,
    reqs: &mut [ContextReq],
    tables: &HashMap<String, Option<TableRef>>,
    metadata: &mut BulkMetadata,
    query_ctx: &QueryContextRef,
) -> ServersResult<()> {
    let mut mappings: HashMap<String, mapping::StringMapping> = HashMap::new();
    for insert in reqs.iter_mut().flat_map(ContextReq::all_req_mut) {
        let Some(rows) = insert.rows.as_mut() else {
            continue;
        };
        let table = tables.get(&insert.table_name).and_then(Option::as_ref);
        let new_columns: Vec<usize> = rows
            .schema
            .iter()
            .enumerate()
            .filter(|(_, c)| {
                c.datatype() == ColumnDataType::String
                    && c.semantic_type() == SemanticType::Field
                    && c.options.is_none()
                    && table
                        .is_none_or(|t| t.schema().column_schema_by_name(&c.column_name).is_none())
            })
            .map(|(i, _)| i)
            .collect();
        if new_columns.is_empty() {
            continue;
        }

        if !mappings.contains_key(&insert.table_name) {
            let own = metadata
                .stored_index(handler, &insert.table_name, query_ctx)
                .await?
                .filter(|body| is_live(body, table))
                .and_then(|body| body.get("mappings"))
                .cloned();
            let (index_templates, legacy_templates) =
                metadata.templates(handler, query_ctx).await?;
            let resolved = mapping::resolve(
                &insert.table_name,
                index_templates,
                legacy_templates,
                own.as_ref(),
            );
            mappings.insert(insert.table_name.clone(), resolved);
        }
        let mapping = &mappings[&insert.table_name];
        for i in new_columns {
            let column = &mut rows.schema[i];
            column.options = match mapping.intent(&column.column_name) {
                Some(StringIntent::Text) => Some(TEXT_OPTIONS.clone()),
                Some(StringIntent::Keyword) => Some(KEYWORD_OPTIONS.clone()),
                None => None,
            };
        }
    }
    Ok(())
}

/// Set in a stored `PUT /<index>` or data stream body once a write created its table: the
/// body belongs to that table, and is gone with it when the table is dropped, even if a
/// table of the same name is created again.
const TABLE_ID_KEY: &str = "greptime_table_id";

/// Whether a stored index or data stream body still describes an index: one bound to the
/// current table, or one whose table no write has created yet.
fn is_live(body: &Value, table: Option<&TableRef>) -> bool {
    match body.get(TABLE_ID_KEY).and_then(Value::as_u64) {
        Some(id) => table.is_some_and(|t| u64::from(t.table_info().table_id()) == id),
        None => true,
    }
}

/// Binds what the tables a `_bulk` request created mean to Elasticsearch to those tables:
/// the index created by `PUT /<index>` or the data stream created by
/// `PUT /_data_stream/<name>` before the write, or else the data stream a matching index
/// template asks for. A table is one or the other, never both.
///
/// When this fails, the rows are already written; the bodies stay unbound, so they also
/// describe a table of the same name created after this one is dropped.
pub(super) async fn record_created_tables(
    handler: &PipelineHandlerRef,
    created: &[String],
    metadata: &mut BulkMetadata,
    query_ctx: &QueryContextRef,
) -> ServersResult<()> {
    let db = query_ctx.current_schema();
    for name in created {
        let Some(table) = handler.get_table(name, query_ctx).await? else {
            continue;
        };
        let table_id = u64::from(table.table_info().table_id());
        let unbound = |body: &Value| body.get(TABLE_ID_KEY).is_none();
        let pending_index = metadata
            .stored_index(handler, name, query_ctx)
            .await?
            .filter(|body| unbound(body))
            .cloned();
        let (kind, body) = match pending_index {
            Some(body) => (ElasticsearchMetadataKind::Index, body),
            None => {
                let pending_stream = stored_document(
                    handler,
                    ElasticsearchMetadataKind::DataStream,
                    name,
                    query_ctx,
                )
                .await?
                .filter(unbound);
                match pending_stream {
                    Some(body) => (ElasticsearchMetadataKind::DataStream, body),
                    None => {
                        let (index_templates, _) = metadata.templates(handler, query_ctx).await?;
                        match data_stream_template(name, index_templates) {
                            Some(template) => (
                                ElasticsearchMetadataKind::DataStream,
                                json!({"template": template}),
                            ),
                            None => continue,
                        }
                    }
                }
            }
        };
        let Value::Object(mut body) = body else {
            continue;
        };
        body.insert(TABLE_ID_KEY.to_string(), json!(table_id));
        handler
            .put_elasticsearch_metadata(
                kind,
                &db,
                name,
                &Value::Object(body).to_string(),
                query_ctx.clone(),
            )
            .await?;
    }
    Ok(())
}

async fn stored_document(
    handler: &PipelineHandlerRef,
    kind: ElasticsearchMetadataKind,
    name: &str,
    query_ctx: &QueryContextRef,
) -> ServersResult<Option<Value>> {
    Ok(list_documents(
        handler,
        kind,
        &query_ctx.current_schema(),
        Some(name),
        query_ctx,
    )
    .await?
    .into_iter()
    .next()
    .map(|(_, body)| body))
}

/// The name of the index template that makes `name` a data stream.
fn data_stream_template<'a>(name: &str, index_templates: &'a [(String, Value)]) -> Option<&'a str> {
    mapping::matching_index_template(name, index_templates)
        .filter(|(_, template)| template.get("data_stream").is_some())
        .map(|(template_name, _)| template_name.as_str())
}

async fn list_documents(
    handler: &PipelineHandlerRef,
    kind: ElasticsearchMetadataKind,
    db: &str,
    name: Option<&str>,
    query_ctx: &QueryContextRef,
) -> ServersResult<Vec<(String, Value)>> {
    handler
        .list_elasticsearch_metadata(kind, db, name, query_ctx.clone())
        .await?
        .into_iter()
        .map(|(name, body)| Ok((name, serde_json::from_str(&body).context(ParseJsonSnafu)?)))
        .collect()
}

fn internal_error(error: impl ErrorExt) -> Response {
    let status = status_code_to_http_status(&error.status_code());
    es_error(status, "exception", &error.output_msg())
}

fn ok(body: Value) -> Response {
    (StatusCode::OK, elasticsearch_headers(), axum::Json(body)).into_response()
}

fn acknowledged() -> Response {
    ok(json!({"acknowledged": true}))
}

fn empty(status: StatusCode) -> Response {
    (status, elasticsearch_headers()).into_response()
}

fn parse_object(body: &str) -> Result<Map<String, Value>, Response> {
    if body.trim().is_empty() {
        return Ok(Map::new());
    }
    match serde_json::from_str(body) {
        Ok(Value::Object(object)) => Ok(object),
        Ok(_) => Err(es_error(
            StatusCode::BAD_REQUEST,
            "parse_exception",
            "request body must be a JSON object",
        )),
        Err(e) => Err(es_error(
            StatusCode::BAD_REQUEST,
            "parse_exception",
            &format!("failed to parse request body: {e}"),
        )),
    }
}

/// Names of a comma separated list that may use `*` wildcards.
fn name_matches(expression: &str, name: &str) -> bool {
    expression
        .split(',')
        .any(|pattern| mapping::simple_match(pattern, name))
}

fn is_wildcard(expression: &str) -> bool {
    expression.contains('*') || expression.contains(',')
}

/// The stored templates of a kind whose names match `expression`, all when it is `None`.
async fn matching_templates(
    handler: &PipelineHandlerRef,
    kind: ElasticsearchMetadataKind,
    expression: Option<&str>,
    query_ctx: &QueryContextRef,
) -> Result<Vec<(String, Value)>, Response> {
    let exact = expression.filter(|e| !is_wildcard(e));
    let db = query_ctx.current_schema();
    let documents = list_documents(handler, kind, &db, exact, query_ctx)
        .await
        .map_err(internal_error)?;
    Ok(documents
        .into_iter()
        .filter(|(name, _)| expression.is_none_or(|e| name_matches(e, name)))
        .collect())
}

fn missing_template(kind: ElasticsearchMetadataKind, name: &str) -> Response {
    match kind {
        ElasticsearchMetadataKind::LegacyTemplate => es_error(
            StatusCode::NOT_FOUND,
            "index_template_missing_exception",
            &format!("index_template [{name}] missing"),
        ),
        _ => es_error(
            StatusCode::NOT_FOUND,
            "resource_not_found_exception",
            &format!("index template matching [{name}] not found"),
        ),
    }
}

async fn put_template(
    log_state: LogState,
    kind: ElasticsearchMetadataKind,
    name: String,
    query_ctx: QueryContext,
    payload: String,
) -> Response {
    // This also keeps `POST /_index_template/_simulate` from being stored as a template.
    if name.starts_with('_') {
        return es_error(
            StatusCode::BAD_REQUEST,
            "invalid_index_template_exception",
            &format!(
                "index_template [{name}] invalid, cause [Validation Failed: 1: name must not start with '_';]"
            ),
        );
    }
    let template = match parse_object(&payload) {
        Ok(template) => Value::Object(template),
        Err(response) => return response,
    };
    let patterns = mapping::index_patterns(&template);
    if patterns.is_empty() {
        return es_error(
            StatusCode::BAD_REQUEST,
            "action_request_validation_exception",
            "Validation Failed: 1: index patterns are missing;",
        );
    }
    let query_ctx = Arc::new(query_ctx);
    if kind == ElasticsearchMetadataKind::IndexTemplate {
        let stored = match matching_templates(&log_state.log_handler, kind, None, &query_ctx).await
        {
            Ok(stored) => stored,
            Err(response) => return response,
        };
        let overlaps = mapping::same_priority_overlaps(&name, &template, &stored);
        if !overlaps.is_empty() {
            let names = overlaps
                .iter()
                .map(|(name, _)| name.as_str())
                .collect::<Vec<_>>()
                .join(",");
            let with_patterns = overlaps
                .iter()
                .map(|(name, t)| format!("{name} => [{}]", mapping::index_patterns(t).join(", ")))
                .collect::<Vec<_>>()
                .join(",");
            let priority = template
                .get("priority")
                .and_then(Value::as_i64)
                .unwrap_or(0);
            return es_error(
                StatusCode::BAD_REQUEST,
                "illegal_argument_exception",
                &format!(
                    "index template [{name}] has index patterns [{}] matching patterns from existing templates [{names}] with patterns ({with_patterns}) that have the same priority [{priority}], multiple index templates may not match during index creation, please use a different priority",
                    patterns.join(", ")
                ),
            );
        }
    }
    let db = query_ctx.current_schema();
    match log_state
        .log_handler
        .put_elasticsearch_metadata(kind, &db, &name, &template.to_string(), query_ctx)
        .await
    {
        Ok(()) => acknowledged(),
        Err(e) => internal_error(e),
    }
}

async fn get_templates(
    log_state: LogState,
    kind: ElasticsearchMetadataKind,
    expression: Option<String>,
    query_ctx: QueryContext,
    head: bool,
) -> Response {
    let query_ctx = Arc::new(query_ctx);
    let templates = match matching_templates(
        &log_state.log_handler,
        kind,
        expression.as_deref(),
        &query_ctx,
    )
    .await
    {
        Ok(templates) => templates,
        Err(response) => return response,
    };
    let exact_missing = templates.is_empty()
        && expression
            .as_deref()
            .is_some_and(|expression| !is_wildcard(expression));
    if head {
        return empty(if exact_missing {
            StatusCode::NOT_FOUND
        } else {
            StatusCode::OK
        });
    }
    if exact_missing {
        // SAFETY: `exact_missing` requires an expression.
        let name = expression.unwrap();
        return match kind {
            // The legacy API answers a missing template with an empty object.
            ElasticsearchMetadataKind::LegacyTemplate => (
                StatusCode::NOT_FOUND,
                elasticsearch_headers(),
                axum::Json(json!({})),
            )
                .into_response(),
            _ => missing_template(kind, &name),
        };
    }
    match kind {
        ElasticsearchMetadataKind::LegacyTemplate => {
            ok(Value::Object(templates.into_iter().collect()))
        }
        _ => ok(json!({
            "index_templates": templates
                .into_iter()
                .map(|(name, template)| json!({"name": name, "index_template": template}))
                .collect::<Vec<_>>(),
        })),
    }
}

async fn delete_templates(
    log_state: LogState,
    kind: ElasticsearchMetadataKind,
    expression: String,
    query_ctx: QueryContext,
) -> Response {
    let query_ctx = Arc::new(query_ctx);
    let templates =
        match matching_templates(&log_state.log_handler, kind, Some(&expression), &query_ctx).await
        {
            Ok(templates) => templates,
            Err(response) => return response,
        };
    if templates.is_empty() && !is_wildcard(&expression) {
        return missing_template(kind, &expression);
    }
    let db = query_ctx.current_schema();
    for (name, _) in templates {
        if let Err(e) = log_state
            .log_handler
            .delete_elasticsearch_metadata(kind, &db, &name, query_ctx.clone())
            .await
        {
            return internal_error(e);
        }
    }
    acknowledged()
}

#[axum_macros::debug_handler]
pub async fn handle_put_index_template(
    State(log_state): State<LogState>,
    Path(name): Path<String>,
    Extension(query_ctx): Extension<QueryContext>,
    payload: String,
) -> Response {
    put_template(
        log_state,
        ElasticsearchMetadataKind::IndexTemplate,
        name,
        query_ctx,
        payload,
    )
    .await
}

#[axum_macros::debug_handler]
pub async fn handle_get_index_template(
    State(log_state): State<LogState>,
    Path(name): Path<String>,
    Extension(query_ctx): Extension<QueryContext>,
) -> Response {
    get_templates(
        log_state,
        ElasticsearchMetadataKind::IndexTemplate,
        Some(name),
        query_ctx,
        false,
    )
    .await
}

#[axum_macros::debug_handler]
pub async fn handle_get_index_templates(
    State(log_state): State<LogState>,
    Extension(query_ctx): Extension<QueryContext>,
) -> Response {
    get_templates(
        log_state,
        ElasticsearchMetadataKind::IndexTemplate,
        None,
        query_ctx,
        false,
    )
    .await
}

#[axum_macros::debug_handler]
pub async fn handle_head_index_template(
    State(log_state): State<LogState>,
    Path(name): Path<String>,
    Extension(query_ctx): Extension<QueryContext>,
) -> Response {
    get_templates(
        log_state,
        ElasticsearchMetadataKind::IndexTemplate,
        Some(name),
        query_ctx,
        true,
    )
    .await
}

#[axum_macros::debug_handler]
pub async fn handle_delete_index_template(
    State(log_state): State<LogState>,
    Path(name): Path<String>,
    Extension(query_ctx): Extension<QueryContext>,
) -> Response {
    delete_templates(
        log_state,
        ElasticsearchMetadataKind::IndexTemplate,
        name,
        query_ctx,
    )
    .await
}

#[axum_macros::debug_handler]
pub async fn handle_put_legacy_template(
    State(log_state): State<LogState>,
    Path(name): Path<String>,
    Extension(query_ctx): Extension<QueryContext>,
    payload: String,
) -> Response {
    put_template(
        log_state,
        ElasticsearchMetadataKind::LegacyTemplate,
        name,
        query_ctx,
        payload,
    )
    .await
}

#[axum_macros::debug_handler]
pub async fn handle_get_legacy_template(
    State(log_state): State<LogState>,
    Path(name): Path<String>,
    Extension(query_ctx): Extension<QueryContext>,
) -> Response {
    get_templates(
        log_state,
        ElasticsearchMetadataKind::LegacyTemplate,
        Some(name),
        query_ctx,
        false,
    )
    .await
}

#[axum_macros::debug_handler]
pub async fn handle_get_legacy_templates(
    State(log_state): State<LogState>,
    Extension(query_ctx): Extension<QueryContext>,
) -> Response {
    get_templates(
        log_state,
        ElasticsearchMetadataKind::LegacyTemplate,
        None,
        query_ctx,
        false,
    )
    .await
}

#[axum_macros::debug_handler]
pub async fn handle_head_legacy_template(
    State(log_state): State<LogState>,
    Path(name): Path<String>,
    Extension(query_ctx): Extension<QueryContext>,
) -> Response {
    get_templates(
        log_state,
        ElasticsearchMetadataKind::LegacyTemplate,
        Some(name),
        query_ctx,
        true,
    )
    .await
}

#[axum_macros::debug_handler]
pub async fn handle_delete_legacy_template(
    State(log_state): State<LogState>,
    Path(name): Path<String>,
    Extension(query_ctx): Extension<QueryContext>,
) -> Response {
    delete_templates(
        log_state,
        ElasticsearchMetadataKind::LegacyTemplate,
        name,
        query_ctx,
    )
    .await
}

/// What a name refers to: a table, and the live stored `PUT /<index>` and data stream
/// bodies. Plain indices and data streams share names, so both check all three.
struct IndexState {
    table: Option<TableRef>,
    index: Option<Value>,
    stream: Option<Value>,
}

impl IndexState {
    fn exists(&self) -> bool {
        self.table.is_some() || self.index.is_some() || self.stream.is_some()
    }

    /// The error for creating an index or data stream over this one.
    fn already_exists(&self, name: &str) -> Response {
        let reason = if self.stream.is_some() {
            format!("data_stream [{name}] already exists")
        } else {
            format!("index [{name}] already exists")
        };
        es_error(
            StatusCode::BAD_REQUEST,
            "resource_already_exists_exception",
            &reason,
        )
    }
}

async fn index_state(
    handler: &PipelineHandlerRef,
    name: &str,
    query_ctx: &QueryContextRef,
) -> Result<IndexState, Response> {
    let table = handler
        .get_table(name, query_ctx)
        .await
        .map_err(internal_error)?;
    let live = |body: Option<Value>| body.filter(|body| is_live(body, table.as_ref()));
    let index = stored_document(handler, ElasticsearchMetadataKind::Index, name, query_ctx)
        .await
        .map_err(internal_error)?;
    let stream = stored_document(
        handler,
        ElasticsearchMetadataKind::DataStream,
        name,
        query_ctx,
    )
    .await
    .map_err(internal_error)?;
    Ok(IndexState {
        index: live(index),
        stream: live(stream),
        table,
    })
}

/// `PUT /<index>`: records the index's mappings for the table its first write creates.
#[axum_macros::debug_handler]
pub async fn handle_put_index(
    State(log_state): State<LogState>,
    Path(index): Path<String>,
    Extension(query_ctx): Extension<QueryContext>,
    payload: String,
) -> Response {
    if let Some(reason) = invalid_index_reason(&index) {
        return es_error(
            StatusCode::BAD_REQUEST,
            "invalid_index_name_exception",
            &format!("Invalid index name [{index}], {reason}"),
        );
    }
    let body = match parse_object(&payload) {
        Ok(body) => body,
        Err(response) => return response,
    };
    if body.contains_key(TABLE_ID_KEY) {
        return es_error(
            StatusCode::BAD_REQUEST,
            "illegal_argument_exception",
            &format!("unknown key [{TABLE_ID_KEY}] for create index"),
        );
    }
    let body = Value::Object(body);
    let query_ctx = Arc::new(query_ctx);
    match index_state(&log_state.log_handler, &index, &query_ctx).await {
        Ok(state) if state.exists() => return state.already_exists(&index),
        Ok(_) => {}
        Err(response) => return response,
    }
    let db = query_ctx.current_schema();
    match log_state
        .log_handler
        .put_elasticsearch_metadata(
            ElasticsearchMetadataKind::Index,
            &db,
            &index,
            &body.to_string(),
            query_ctx,
        )
        .await
    {
        Ok(()) => ok(json!({
            "acknowledged": true,
            "shards_acknowledged": true,
            "index": index,
        })),
        Err(e) => internal_error(e),
    }
}

async fn get_index(
    log_state: LogState,
    index: String,
    query_ctx: QueryContext,
    head: bool,
) -> Response {
    let query_ctx = Arc::new(query_ctx);
    let (exists, stored) = match index_state(&log_state.log_handler, &index, &query_ctx).await {
        Ok(state) => (state.exists(), state.index),
        Err(response) => return response,
    };
    if head {
        return empty(if exists {
            StatusCode::OK
        } else {
            StatusCode::NOT_FOUND
        });
    }
    if !exists {
        return es_error(
            StatusCode::NOT_FOUND,
            "index_not_found_exception",
            &format!("no such index [{index}]"),
        );
    }
    let part = |key: &str| {
        stored
            .as_ref()
            .and_then(|body| body.get(key))
            .cloned()
            .unwrap_or_else(|| json!({}))
    };
    ok(json!({
        index: {
            "aliases": part("aliases"),
            "mappings": part("mappings"),
            "settings": part("settings"),
        }
    }))
}

/// `GET /<index>`: the aliases, mappings and settings given when the index was created.
#[axum_macros::debug_handler]
pub async fn handle_get_index(
    State(log_state): State<LogState>,
    Path(index): Path<String>,
    Extension(query_ctx): Extension<QueryContext>,
) -> Response {
    get_index(log_state, index, query_ctx, false).await
}

#[axum_macros::debug_handler]
pub async fn handle_head_index(
    State(log_state): State<LogState>,
    Path(index): Path<String>,
    Extension(query_ctx): Extension<QueryContext>,
) -> Response {
    get_index(log_state, index, query_ctx, true).await
}

/// `GET /_data_stream/<name>`: a data stream created by `PUT /_data_stream/<name>`, or by
/// a write that created its table while a data stream template matched. Backing indices
/// and rollover do not exist here; the stream is one table.
#[axum_macros::debug_handler]
pub async fn handle_get_data_stream(
    State(log_state): State<LogState>,
    Path(name): Path<String>,
    Extension(query_ctx): Extension<QueryContext>,
) -> Response {
    let query_ctx = Arc::new(query_ctx);
    match index_state(&log_state.log_handler, &name, &query_ctx)
        .await
        .map(|state| state.stream)
    {
        Ok(Some(stream)) => ok(json!({"data_streams": [{
            "name": name,
            "timestamp_field": {"name": "@timestamp"},
            "indices": [],
            "generation": 1,
            "status": "GREEN",
            "template": stream.get("template").cloned().unwrap_or(Value::Null),
            "hidden": false,
            "system": false,
            "allow_custom_routing": false,
            "replicated": false,
        }]})),
        Ok(None) => es_error(
            StatusCode::NOT_FOUND,
            "index_not_found_exception",
            &format!("no such index [{name}]"),
        ),
        Err(response) => response,
    }
}

/// `PUT /_data_stream/<name>`: accepted when an index template with `data_stream` matches
/// the name, as Elasticsearch requires; the first write creates the table.
#[axum_macros::debug_handler]
pub async fn handle_put_data_stream(
    State(log_state): State<LogState>,
    Path(name): Path<String>,
    Extension(query_ctx): Extension<QueryContext>,
) -> Response {
    if let Some(reason) = invalid_index_reason(&name) {
        return es_error(
            StatusCode::BAD_REQUEST,
            "invalid_index_name_exception",
            &format!("Invalid index name [{name}], {reason}"),
        );
    }
    let query_ctx = Arc::new(query_ctx);
    let handler = &log_state.log_handler;
    let templates = match matching_templates(
        handler,
        ElasticsearchMetadataKind::IndexTemplate,
        None,
        &query_ctx,
    )
    .await
    {
        Ok(templates) => templates,
        Err(response) => return response,
    };
    let Some(template) = data_stream_template(&name, &templates) else {
        return es_error(
            StatusCode::BAD_REQUEST,
            "illegal_argument_exception",
            &format!("no matching index template found for data stream [{name}]"),
        );
    };
    match index_state(handler, &name, &query_ctx).await {
        Ok(state) if state.exists() => return state.already_exists(&name),
        Ok(_) => {}
        Err(response) => return response,
    }
    match handler
        .put_elasticsearch_metadata(
            ElasticsearchMetadataKind::DataStream,
            &query_ctx.current_schema(),
            &name,
            &json!({"template": template}).to_string(),
            query_ctx.clone(),
        )
        .await
    {
        Ok(()) => acknowledged(),
        Err(e) => internal_error(e),
    }
}
