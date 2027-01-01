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

use crate::elasticsearch::elasticsearch_headers;
use crate::elasticsearch::mapping::{self, StringIntent};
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

/// Gives the new string columns of the inserts the index options their Elasticsearch
/// mapping asks for: a full-text index for `text`, a skipping index for `keyword`.
///
/// Options only take effect where an insert creates the table or adds the column, so
/// the stored mappings are read only when an insert brings a string column the table does
/// not have yet. Columns that already carry options, or that no mapping covers, are left
/// alone.
pub(super) async fn apply_string_mappings(
    handler: &PipelineHandlerRef,
    req: &mut ContextReq,
    query_ctx: &QueryContextRef,
) -> ServersResult<()> {
    let db = query_ctx.current_schema();
    let mut templates = None;
    for insert in req.all_req_mut() {
        let Some(rows) = insert.rows.as_mut() else {
            continue;
        };
        let candidates: Vec<usize> = rows
            .schema
            .iter()
            .enumerate()
            .filter(|(_, c)| {
                c.datatype() == ColumnDataType::String
                    && c.semantic_type() == SemanticType::Field
                    && c.options.is_none()
            })
            .map(|(i, _)| i)
            .collect();
        if candidates.is_empty() {
            continue;
        }
        let table = handler.get_table(&insert.table_name, query_ctx).await?;
        let new_columns: Vec<usize> = candidates
            .into_iter()
            .filter(|i| {
                table.as_ref().is_none_or(|t| {
                    t.schema()
                        .column_schema_by_name(&rows.schema[*i].column_name)
                        .is_none()
                })
            })
            .collect();
        if new_columns.is_empty() {
            continue;
        }

        if templates.is_none() {
            templates = Some((
                list_documents(
                    handler,
                    ElasticsearchMetadataKind::IndexTemplate,
                    &db,
                    None,
                    query_ctx,
                )
                .await?,
                list_documents(
                    handler,
                    ElasticsearchMetadataKind::LegacyTemplate,
                    &db,
                    None,
                    query_ctx,
                )
                .await?,
            ));
        }
        // SAFETY: set above.
        let (index_templates, legacy_templates) = templates.as_ref().unwrap();
        let own = list_documents(
            handler,
            ElasticsearchMetadataKind::Index,
            &db,
            Some(&insert.table_name),
            query_ctx,
        )
        .await?;
        let own_mappings = own.first().and_then(|(_, body)| body.get("mappings"));
        let mapping = mapping::resolve(
            &insert.table_name,
            index_templates,
            legacy_templates,
            own_mappings,
        );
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

fn es_error(status: StatusCode, ty: &str, reason: &str) -> Response {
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
    let template = match parse_object(&payload) {
        Ok(template) => Value::Object(template),
        Err(response) => return response,
    };
    if mapping::index_patterns(&template).is_empty() {
        return es_error(
            StatusCode::BAD_REQUEST,
            "action_request_validation_exception",
            "Validation Failed: 1: index patterns are missing;",
        );
    }
    let db = query_ctx.current_schema();
    match log_state
        .log_handler
        .put_elasticsearch_metadata(kind, &db, &name, &template.to_string(), Arc::new(query_ctx))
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

/// Elasticsearch's index name rules that matter for a table name: lowercase, no
/// leading `_`, `-` or `+`, no wildcard or list characters.
fn validate_index_name(index: &str) -> Result<(), Response> {
    let invalid = |reason: &str| {
        Err(es_error(
            StatusCode::BAD_REQUEST,
            "invalid_index_name_exception",
            &format!("Invalid index name [{index}], {reason}"),
        ))
    };
    if index.starts_with(['_', '-', '+']) {
        return invalid("must not start with '_', '-', or '+'");
    }
    if index.chars().any(|c| c.is_uppercase()) {
        return invalid("must be lowercase");
    }
    if index.contains(['*', ',', ' ', '"', '\\', '/', '?', '<', '>', '|', '#']) {
        return invalid(
            r#"must not contain the following characters [ , ", *, \, <, |, ,, >, /, ?, #]"#,
        );
    }
    Ok(())
}

/// Whether the index exists: as a table, or as mappings stored by `PUT /<index>` before
/// the first write created the table.
async fn index_state(
    handler: &PipelineHandlerRef,
    index: &str,
    query_ctx: &QueryContextRef,
) -> Result<(bool, Option<Value>), Response> {
    let db = query_ctx.current_schema();
    let stored = list_documents(
        handler,
        ElasticsearchMetadataKind::Index,
        &db,
        Some(index),
        query_ctx,
    )
    .await
    .map_err(internal_error)?
    .into_iter()
    .next()
    .map(|(_, body)| body);
    let table = handler
        .get_table(index, query_ctx)
        .await
        .map_err(internal_error)?;
    Ok((table.is_some() || stored.is_some(), stored))
}

/// `PUT /<index>`: records the index's mappings for the table its first write creates.
#[axum_macros::debug_handler]
pub async fn handle_put_index(
    State(log_state): State<LogState>,
    Path(index): Path<String>,
    Extension(query_ctx): Extension<QueryContext>,
    payload: String,
) -> Response {
    if let Err(response) = validate_index_name(&index) {
        return response;
    }
    let body = match parse_object(&payload) {
        Ok(body) => Value::Object(body),
        Err(response) => return response,
    };
    let query_ctx = Arc::new(query_ctx);
    match index_state(&log_state.log_handler, &index, &query_ctx).await {
        Ok((true, _)) => {
            return es_error(
                StatusCode::BAD_REQUEST,
                "resource_already_exists_exception",
                &format!("index [{index}] already exists"),
            );
        }
        Ok((false, _)) => {}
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
        Ok(state) => state,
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

/// `GET /_data_stream/<name>`: a data stream exists once a write created its table.
#[axum_macros::debug_handler]
pub async fn handle_get_data_stream(
    State(log_state): State<LogState>,
    Path(name): Path<String>,
    Extension(query_ctx): Extension<QueryContext>,
) -> Response {
    match log_state.log_handler.get_table(&name, &query_ctx).await {
        Ok(Some(_)) => ok(json!({"data_streams": [{"name": name}]})),
        Ok(None) => es_error(
            StatusCode::NOT_FOUND,
            "index_not_found_exception",
            &format!("no such index [{name}]"),
        ),
        Err(e) => internal_error(e),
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
    let query_ctx = Arc::new(query_ctx);
    let templates = match matching_templates(
        &log_state.log_handler,
        ElasticsearchMetadataKind::IndexTemplate,
        None,
        &query_ctx,
    )
    .await
    {
        Ok(templates) => templates,
        Err(response) => return response,
    };
    let has_data_stream_template = mapping::matching_index_template(&name, &templates)
        .is_some_and(|(_, template)| template.get("data_stream").is_some());
    if has_data_stream_template {
        acknowledged()
    } else {
        es_error(
            StatusCode::BAD_REQUEST,
            "illegal_argument_exception",
            &format!("no matching index template found for data stream [{name}]"),
        )
    }
}
