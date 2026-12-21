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

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use api::v1::column_data_type_extension::TypeExt;
use api::v1::value::ValueData;
use api::v1::{
    ColumnDataType, ColumnDataTypeExtension, ColumnSchema, JsonTypeExtension, Row,
    RowInsertRequest, Rows, SemanticType, Value,
};
use common_batcher::request_limiter::RequestLimiter;
use common_error::ext::ErrorExt;
use common_error::status_code::StatusCode;
use common_query::WriteCompletion;
use datatypes::prelude::ConcreteDataType;
use datatypes::schema::{
    ColumnSchema as DatatypesColumnSchema, SchemaBuilder as DatatypesSchemaBuilder,
};
use opentelemetry_proto::tonic::common::v1::any_value::Value as OtlpValue;
use opentelemetry_proto::tonic::common::v1::{AnyValue, ArrayValue, KeyValue};
use prometheus::IntCounter;
use servers::otlp::trace::attributes::Attributes;
use servers::otlp::trace::span::{SpanEvents, SpanLinks, TraceSpan, TraceSpanGroup};
use servers::otlp::trace::v1::{TraceBinaryType, TraceRetryColumn};
use servers::otlp::trace::{SERVICE_NAME_COLUMN, TraceAuxData};
use table::table_name::TableName;

use super::{
    ChunkFailureReaction, Instance, TraceAuxCache, TraceAuxCacheKey, TraceAuxEntry,
    TraceChunkRetry, TraceChunkSchemaState, TraceFailureMessages, TraceRequestSchema,
    TraceRequestSchemaPlan, TraceSpanMetadata, TraceTablePreAlter, chunk_owned,
    chunk_spans_across_groups, wrap_trace_alter_failure,
};
use crate::metrics::OTLP_TRACES_FAILURE_COUNT;

fn trace_aux_data(service: &str, span: &str, kind: &str) -> TraceAuxData {
    TraceAuxData {
        services: HashSet::from([service.to_string()]),
        operations: HashSet::from([(service.to_string(), span.to_string(), kind.to_string())]),
    }
}

fn trace_aux_cache_metrics() -> (IntCounter, IntCounter) {
    (
        IntCounter::new("test_trace_aux_cache_hit", "Cache hits").unwrap(),
        IntCounter::new("test_trace_aux_cache_miss", "Cache misses").unwrap(),
    )
}

#[tokio::test]
async fn test_trace_aux_waits_for_successful_chunk_completions() {
    let (success_tx, success_rx) = tokio::sync::oneshot::channel();
    let (failure_tx, failure_rx) = tokio::sync::oneshot::channel();
    let completion = |receiver: tokio::sync::oneshot::Receiver<bool>| {
        WriteCompletion::new(async move {
            if receiver.await.unwrap_or(false) {
                Ok(())
            } else {
                Err(common_error::ext::BoxedError::new(
                    servers::error::InternalSnafu {
                        err_msg: "main write failed",
                    }
                    .build(),
                ))
            }
        })
    };
    let mut confirmed = Box::pin(super::confirmed_trace_aux_data(vec![
        (
            trace_aux_data("good", "span", "server"),
            vec![completion(success_rx)],
        ),
        (
            trace_aux_data("bad", "span", "server"),
            vec![completion(failure_rx)],
        ),
    ]));
    assert!(futures::poll!(confirmed.as_mut()).is_pending());
    success_tx.send(true).unwrap();
    assert!(futures::poll!(confirmed.as_mut()).is_pending());
    // A lost completion sender must not count as successful storage.
    drop(failure_tx);
    let aux = confirmed.await;
    assert_eq!(aux.services, HashSet::from(["good".to_string()]));
    assert_eq!(
        aux.operations,
        trace_aux_data("good", "span", "server").operations
    );
}

#[test]
fn test_trace_aux_cache_confirmed_writes() {
    let cache = TraceAuxCache::new(1024);
    let (hits, misses) = trace_aux_cache_metrics();
    let metrics = Some((&hits, &misses));
    let table = TableName::new("greptime", "public", "traces");
    let mut data = trace_aux_data("svc", "span", "server");
    let pending = cache.filter(table.clone(), &mut data, metrics);
    assert_eq!(pending.len(), 2);
    assert_eq!((hits.get(), misses.get()), (0, 2));

    // Preparing a write must not suppress a retry after failure or cancellation.
    let mut retry = trace_aux_data("svc", "span", "server");
    assert_eq!(cache.filter(table.clone(), &mut retry, None).len(), 2);
    assert_eq!((hits.get(), misses.get()), (0, 2));
    cache.record(pending);

    let mut repeated = trace_aux_data("svc", "span", "server");
    assert!(
        cache
            .clone()
            .filter(table.clone(), &mut repeated, metrics)
            .is_empty()
    );
    assert!(repeated.is_empty());
    assert_eq!((hits.get(), misses.get()), (2, 2));
    cache.filter(table.clone(), &mut retry, None);
    assert_eq!((hits.get(), misses.get()), (2, 2));

    for (span, kind) in [("new_span", "server"), ("span", "client")] {
        let mut data = trace_aux_data("svc", span, kind);
        assert_eq!(cache.filter(table.clone(), &mut data, metrics).len(), 1);
        assert!(data.services.is_empty());
        assert_eq!(data.operations.len(), 1);
    }
    assert_eq!((hits.get(), misses.get()), (4, 4));
    cache.filter(table.clone(), &mut TraceAuxData::default(), metrics);
    assert_eq!((hits.get(), misses.get()), (4, 4));

    let mut other_service = trace_aux_data("other", "span", "server");
    assert_eq!(cache.filter(table, &mut other_service, None).len(), 2);

    for other_table in [
        TableName::new("other", "public", "traces"),
        TableName::new("greptime", "other", "traces"),
        TableName::new("greptime", "public", "other"),
    ] {
        let mut data = trace_aux_data("svc", "span", "server");
        assert_eq!(cache.filter(other_table, &mut data, None).len(), 2);
    }

    // An operation hit must not suppress a missing service entry.
    let cache = TraceAuxCache::new(1024);
    let table = TableName::new("greptime", "public", "traces");
    let mut data = trace_aux_data("svc", "span", "server");
    data.services.clear();
    cache.record(cache.filter(table.clone(), &mut data, None));

    let mut data = trace_aux_data("svc", "span", "server");
    assert_eq!(cache.filter(table, &mut data, None).len(), 1);
    assert_eq!(data.services.len(), 1);
    assert!(data.operations.is_empty());
}

#[test]
fn test_trace_aux_cache_zero_size_disables_caching() {
    let cache = TraceAuxCache::new(0);
    let (hits, misses) = trace_aux_cache_metrics();
    let table = TableName::new("greptime", "public", "traces");
    let mut data = trace_aux_data("svc", "span", "server");
    cache.record(cache.filter(table.clone(), &mut data, Some((&hits, &misses))));

    let mut repeated = trace_aux_data("svc", "span", "server");
    assert_eq!(
        cache
            .filter(table, &mut repeated, Some((&hits, &misses)))
            .len(),
        2
    );
    assert_eq!(repeated.services.len(), 1);
    assert_eq!(repeated.operations.len(), 1);
    assert_eq!(hits.get(), 0);
    assert_eq!(misses.get(), 4);
}

#[test]
fn test_trace_aux_cache_accounts_for_key_memory() {
    let cache = TraceAuxCache::new(1024);
    let table = TableName::new("greptime", "public", "traces");
    let mut data = trace_aux_data("svc", "span", "server");
    cache.record(cache.filter(table.clone(), &mut data, None));
    cache.entries.run_pending_tasks();
    assert_eq!(cache.entries.entry_count(), 2);
    assert!(cache.entries.weighted_size() > 2);
    assert!(cache.entries.weighted_size() <= 1024);

    // Spare string capacity counts even when the string content is empty.
    let large = || String::with_capacity(2048);
    let service = || TraceAuxEntry::Service("svc".to_string());
    for (table, entry) in [
        (TableName::new(large(), "public", "traces"), service()),
        (TableName::new("greptime", large(), "traces"), service()),
        (TableName::new("greptime", "public", large()), service()),
        (table.clone(), TraceAuxEntry::Service(large())),
        (
            table.clone(),
            TraceAuxEntry::Operation(large(), String::new(), String::new()),
        ),
        (
            table.clone(),
            TraceAuxEntry::Operation(String::new(), large(), String::new()),
        ),
        (
            table,
            TraceAuxEntry::Operation(String::new(), String::new(), large()),
        ),
    ] {
        let cache = TraceAuxCache::new(1024);
        cache.record(vec![TraceAuxCacheKey {
            table: Arc::new(table),
            entry,
        }]);
        cache.entries.run_pending_tasks();
        assert_eq!(cache.entries.entry_count(), 0);
    }

    // Empty strings still retain the key and table structs.
    let cache = TraceAuxCache::new(1);
    cache.record(vec![TraceAuxCacheKey {
        table: Arc::new(TableName::new("", "", "")),
        entry: TraceAuxEntry::Service(String::new()),
    }]);
    cache.entries.run_pending_tasks();
    assert_eq!(cache.entries.entry_count(), 0);
}

#[tokio::test]
async fn test_trace_aux_admission_rechecks_cache() {
    let cache = TraceAuxCache::new(1024);
    let (hits, misses) = trace_aux_cache_metrics();
    let limiter = RequestLimiter::try_new(1).unwrap();
    let table = TableName::new("greptime", "public", "traces");
    let data = || trace_aux_data("svc", "span", "server");
    let permit = cache
        .acquire_for_misses(&limiter, table.clone(), data(), (&hits, &misses))
        .await
        .unwrap()
        .unwrap();
    let cloned_cache = cache.clone();
    let cloned_limiter = limiter.clone();
    let mut waiting = Box::pin(cloned_cache.acquire_for_misses(
        &cloned_limiter,
        table.clone(),
        data(),
        (&hits, &misses),
    ));
    assert!(futures::poll!(waiting.as_mut()).is_pending());
    assert_eq!((hits.get(), misses.get()), (0, 4));

    // Successful storage populates the shared cache before releasing admission.
    cache.record(cache.filter(table.clone(), &mut data(), None));
    assert!(
        cloned_cache
            .acquire_for_misses(&cloned_limiter, table.clone(), data(), (&hits, &misses))
            .await
            .unwrap()
            .is_none()
    );
    drop(permit);
    assert!(waiting.await.unwrap().is_none());
    assert_eq!((hits.get(), misses.get()), (2, 4));

    // Rechecking a now-warm request must release its briefly acquired slot.
    let other = cache.acquire_for_misses(
        &limiter,
        table,
        trace_aux_data("svc", "other", "server"),
        (&hits, &misses),
    );
    assert!(futures::poll!(Box::pin(other).as_mut()).is_ready());
    assert_eq!((hits.get(), misses.get()), (3, 5));
}

#[test]
fn test_chunk_owned() {
    let chunks = chunk_owned(vec![1, 2, 3], 2);
    assert_eq!(chunks.iter().map(Vec::len).collect::<Vec<_>>(), vec![2, 1]);

    let chunks = chunk_owned(vec![1, 2, 3], 0);
    assert_eq!(chunks.len(), 1);
    assert_eq!(chunks[0].len(), 3);

    assert!(chunk_owned::<i32>(Vec::new(), 0).is_empty());
}

#[test]
fn test_chunks_span_resource_groups() {
    // Chunks fill up across resource groups instead of restarting per group.
    let groups = ["a", "b", "c"]
        .into_iter()
        .map(|service| {
            let mut spans = (0..3)
                .map(|i| trace_span(&format!("{service}{i}"), vec![]))
                .collect::<Vec<_>>();
            for span in &mut spans {
                span.service_name = Some(service.to_string());
            }
            TraceSpanGroup {
                service_name: Some(service.to_string()),
                resource_attributes: Attributes::from(vec![]).into(),
                scope_name: String::new(),
                scope_version: String::new(),
                scope_attributes: Attributes::from(vec![]).into(),
                spans,
            }
        })
        .collect::<Vec<_>>();

    let chunks = chunk_spans_across_groups(groups, 4);
    let services = chunks
        .iter()
        .map(|chunk| {
            chunk
                .iter()
                .map(|span| span.service_name.as_deref().unwrap())
                .collect::<Vec<_>>()
        })
        .collect::<Vec<_>>();
    assert_eq!(
        services,
        vec![
            vec!["a", "a", "a", "b"],
            vec!["b", "b", "c", "c"],
            vec!["c"]
        ]
    );
}

#[test]
fn test_classify_trace_prewrite_failure() {
    for status in [
        StatusCode::InvalidArguments,
        StatusCode::InvalidSyntax,
        StatusCode::Unsupported,
        StatusCode::TableColumnNotFound,
        StatusCode::TableNotFound,
    ] {
        assert_eq!(
            Instance::classify_trace_prewrite_failure(status, false),
            ChunkFailureReaction::RetryPerSpan
        );
    }

    assert_eq!(
        Instance::classify_trace_prewrite_failure(StatusCode::DatabaseNotFound, false),
        ChunkFailureReaction::DiscardChunk
    );

    for status in [
        StatusCode::DeadlineExceeded,
        StatusCode::Cancelled,
        StatusCode::StorageUnavailable,
        StatusCode::Internal,
        StatusCode::RegionNotReady,
        StatusCode::TableUnavailable,
        StatusCode::RegionBusy,
        StatusCode::RuntimeResourcesExhausted,
        StatusCode::Unknown,
    ] {
        assert_eq!(
            Instance::classify_trace_prewrite_failure(status, false),
            ChunkFailureReaction::Propagate
        );
    }

    // Retry hints take precedence over status-based partial success handling.
    assert_eq!(
        Instance::classify_trace_prewrite_failure(StatusCode::InvalidArguments, true),
        ChunkFailureReaction::Propagate
    );
    assert_eq!(
        Instance::classify_trace_prewrite_failure(StatusCode::DatabaseNotFound, true),
        ChunkFailureReaction::Propagate
    );
}

#[test]
fn test_finish_trace_failure_message() {
    let mut messages = TraceFailureMessages::default();
    Instance::push_trace_failure_message(
        &mut messages,
        "span_rejected",
        "coercion",
        "Rejected span trace:span (InvalidArguments)".to_string(),
    );

    let message = Instance::finish_trace_failure_message(3, 2, messages).unwrap();
    assert!(message.contains("Accepted 3 spans, rejected 2 spans"));
    assert!(message.contains("Rejected span trace:span"));

    assert_eq!(
        Instance::finish_trace_failure_message(2, 0, TraceFailureMessages::default()),
        None
    );
}

#[test]
fn test_finish_trace_failure_message_without_detail_messages() {
    assert_eq!(
        Instance::finish_trace_failure_message(0, 2, TraceFailureMessages::default()),
        Some("Accepted 0 spans, rejected 2 spans".to_string())
    );
}

#[test]
fn test_push_trace_failure_message_increments_labeled_counter() {
    let label = "retry_per_span_counter_test";
    let initial = OTLP_TRACES_FAILURE_COUNT.with_label_values(&[label]).get();
    let mut messages = TraceFailureMessages::default();

    Instance::push_trace_failure_message(
        &mut messages,
        label,
        "InvalidArguments",
        "Chunk fallback triggered by InvalidArguments".to_string(),
    );

    assert_eq!(messages.entries.len(), 1);
    assert_eq!(
        OTLP_TRACES_FAILURE_COUNT.with_label_values(&[label]).get(),
        initial + 1
    );
}

/// One bad column rejects every span, so repeats must collapse instead of
/// filling the bounded entry list with the same cause.
#[test]
fn test_push_trace_failure_message_collapses_repeated_cause() {
    let label = "span_rejected_dedup_test";
    let initial = OTLP_TRACES_FAILURE_COUNT.with_label_values(&[label]).get();
    let mut messages = TraceFailureMessages::default();

    for idx in 0..3 {
        Instance::push_trace_failure_message(
            &mut messages,
            label,
            "failed to coerce",
            format!("Rejected span trace:span-{idx} (InvalidArguments): failed to coerce"),
        );
    }

    assert_eq!(messages.entries.len(), 1);
    assert_eq!(messages.entries[0].occurrences, 3);
    assert_eq!(messages.suppressed_occurrences, 0);
    // Every occurrence is still metered even though the details collapse.
    assert_eq!(
        OTLP_TRACES_FAILURE_COUNT.with_label_values(&[label]).get(),
        initial + 3
    );

    let summary = Instance::finish_trace_failure_message(0, 3, messages).unwrap();
    assert!(
        summary.contains("Rejected span trace:span-0 (InvalidArguments): failed to coerce (x3)"),
        "unexpected summary: {summary}"
    );
}

/// Dedup identity comes from the full cause, so two failures that only differ
/// past the display limit must stay separate instead of one silently vanishing.
#[test]
fn test_trace_failure_cause_keeps_identity_beyond_the_display_limit() {
    let shared_prefix = "x".repeat(400);
    let (first_cause, first_shown) = Instance::trace_failure_cause(
        &servers::error::InvalidParameterSnafu {
            reason: format!("{shared_prefix}-int64"),
        }
        .build(),
    );
    let (second_cause, second_shown) = Instance::trace_failure_cause(
        &servers::error::InvalidParameterSnafu {
            reason: format!("{shared_prefix}-float64"),
        }
        .build(),
    );

    assert_eq!(first_shown, second_shown);
    assert_ne!(first_cause, second_cause);

    let mut messages = TraceFailureMessages::default();
    Instance::push_trace_failure_message(&mut messages, "span_rejected", &first_cause, first_shown);
    Instance::push_trace_failure_message(
        &mut messages,
        "span_rejected",
        &second_cause,
        second_shown,
    );

    assert_eq!(messages.entries.len(), 2);
}

/// The same cause reported by two different sites must stay distinguishable.
#[test]
fn test_push_trace_failure_message_separates_labels_sharing_a_key() {
    let mut messages = TraceFailureMessages::default();

    Instance::push_trace_failure_message(
        &mut messages,
        "span_rejected",
        "failed to coerce",
        "Rejected span trace:span (InvalidArguments): failed to coerce".to_string(),
    );
    Instance::push_trace_failure_message(
        &mut messages,
        "discard_chunk",
        "failed to coerce",
        "Discarded 7 spans after pre-write chunk failure (InvalidArguments): failed to coerce"
            .to_string(),
    );

    assert_eq!(messages.entries.len(), 2);
}

#[test]
fn test_push_trace_failure_message_caps_recorded_messages() {
    let label = "retry_per_span_limit_test";
    let mut messages = TraceFailureMessages::default();

    for idx in 0..=5 {
        Instance::push_trace_failure_message(
            &mut messages,
            label,
            &format!("cause-{idx}"),
            format!("failure-{idx}"),
        );
    }

    assert_eq!(
        messages
            .entries
            .iter()
            .map(|entry| entry.message.as_str())
            .collect::<Vec<_>>(),
        vec!["failure-0", "failure-1", "failure-2", "failure-3"]
    );
    assert_eq!(messages.suppressed_occurrences, 2);

    let summary = Instance::finish_trace_failure_message(0, 6, messages).unwrap();
    assert!(
        summary.ends_with("; 2 additional failures suppressed"),
        "unexpected summary: {summary}"
    );
}

#[test]
fn test_wrap_trace_alter_failure_preserves_status_code() {
    let err = wrap_trace_alter_failure(
        servers::error::TableNotFoundSnafu {
            catalog: "greptime".to_string(),
            schema: "public".to_string(),
            table: "trace_type_missing".to_string(),
        }
        .build(),
    );

    assert_eq!(err.status_code(), StatusCode::TableNotFound);
}

fn field_schema(name: &str, datatype: ColumnDataType) -> ColumnSchema {
    ColumnSchema {
        column_name: name.to_string(),
        datatype: datatype as i32,
        semantic_type: SemanticType::Field as i32,
        ..Default::default()
    }
}

fn tag_schema(name: &str, datatype: ColumnDataType) -> ColumnSchema {
    ColumnSchema {
        semantic_type: SemanticType::Tag as i32,
        ..field_schema(name, datatype)
    }
}

fn json_field_schema(name: &str) -> ColumnSchema {
    ColumnSchema {
        datatype_extension: Some(ColumnDataTypeExtension {
            type_ext: Some(TypeExt::JsonType(JsonTypeExtension::JsonBinary.into())),
        }),
        ..field_schema(name, ColumnDataType::Binary)
    }
}

fn row(values: Vec<Option<ValueData>>) -> Row {
    Row {
        values: values
            .into_iter()
            .map(|value_data| Value { value_data })
            .collect(),
    }
}

fn row_insert_request(
    table_name: &str,
    schema: Vec<ColumnSchema>,
    rows: Vec<Row>,
) -> RowInsertRequest {
    RowInsertRequest {
        table_name: table_name.to_string(),
        rows: Some(Rows { schema, rows }),
    }
}

fn trace_attribute(key: &str, value: OtlpValue) -> KeyValue {
    KeyValue {
        key: key.to_string(),
        value: Some(AnyValue { value: Some(value) }),
        ..Default::default()
    }
}

fn trace_span(span_id: &str, span_attributes: Vec<KeyValue>) -> TraceSpan {
    TraceSpan {
        service_name: Some("service".to_string()),
        trace_id: "trace-id".to_string(),
        span_id: span_id.to_string(),
        parent_span_id: None,
        resource_attributes: Attributes::from(vec![]).into(),
        scope_name: "scope".to_string(),
        scope_version: "v1".to_string(),
        scope_attributes: Attributes::from(vec![]).into(),
        trace_state: String::new(),
        span_name: "operation".to_string(),
        span_kind: "SPAN_KIND_SERVER".to_string(),
        span_status_code: "STATUS_CODE_UNSET".to_string(),
        span_status_message: String::new(),
        span_attributes: Attributes::from(span_attributes),
        span_events: SpanEvents::from(vec![]),
        span_links: SpanLinks::from(vec![]),
        start_in_nanosecond: 1,
        end_in_nanosecond: 2,
    }
}

fn ready_plan(plan: TraceRequestSchemaPlan) -> TraceTablePreAlter {
    let TraceRequestSchemaPlan::Ready(plan) = plan else {
        panic!("expected a ready trace schema plan");
    };
    plan
}

fn trace_chunk_retry(request: &RowInsertRequest, span_ids: &[&str]) -> TraceChunkRetry {
    TraceChunkRetry::try_new(
        request.table_name.clone(),
        request.rows.clone().unwrap(),
        span_ids
            .iter()
            .map(|span_id| TraceSpanMetadata {
                trace_id: "trace-id".to_string(),
                span_id: (*span_id).to_string(),
                operation: None,
            })
            .collect(),
        HashMap::new(),
    )
    .unwrap()
}

fn prepare_and_apply(
    request_schema: &TraceRequestSchema,
    batch_index: usize,
    request: &mut RowInsertRequest,
) {
    if let Some(prepared) = request_schema
        .prepare_request_rewrite(batch_index, request)
        .unwrap()
    {
        TraceRequestSchema::apply_request_rewrite(request, prepared);
    }
}

#[test]
fn test_trace_chunk_retry_drops_absent_sparse_columns() {
    let schema = vec![
        field_schema("parent_span_id", ColumnDataType::String),
        field_schema("service_name", ColumnDataType::String),
        field_schema("span_attributes.absent", ColumnDataType::Int64),
        field_schema("scope_attributes.present", ColumnDataType::Boolean),
    ];
    let requests = row_insert_request(
        "traces",
        schema,
        vec![
            row(vec![None, None, None, Some(ValueData::BoolValue(true))]),
            row(vec![
                None,
                Some(ValueData::StringValue("service".to_string())),
                Some(ValueData::I64Value(1)),
                None,
            ]),
        ],
    );
    let retry = TraceChunkRetry::try_new(
        requests.table_name,
        requests.rows.unwrap(),
        ["span-1", "span-2"]
            .into_iter()
            .map(|span_id| TraceSpanMetadata {
                trace_id: "trace-id".to_string(),
                span_id: span_id.to_string(),
                operation: None,
            })
            .collect(),
        HashMap::from([
            (
                "service_name".to_string(),
                TraceRetryColumn {
                    present_rows: vec![1],
                    binary_types: Vec::new(),
                },
            ),
            (
                "span_attributes.absent".to_string(),
                TraceRetryColumn {
                    present_rows: vec![1],
                    binary_types: Vec::new(),
                },
            ),
            (
                "scope_attributes.present".to_string(),
                TraceRetryColumn {
                    present_rows: vec![0],
                    binary_types: Vec::new(),
                },
            ),
        ]),
    )
    .unwrap();
    assert_eq!(retry.rows[0].values.len(), 2);

    let mut rows = retry.rows.into_iter();
    let (_, projected) = rows.next().unwrap().into_rows(&retry.schema).unwrap();

    assert_eq!(
        projected
            .schema
            .iter()
            .map(|column| column.column_name.as_str())
            .collect::<Vec<_>>(),
        ["parent_span_id", "scope_attributes.present"]
    );
    assert_eq!(projected.rows[0].values.len(), 2);
    assert_eq!(projected.rows[0].values[0].value_data, None);
    assert_eq!(
        projected.rows[0].values[1].value_data,
        Some(ValueData::BoolValue(true))
    );
}

#[test]
fn test_trace_chunk_retry_restores_row_logical_types() {
    let column_name = "span_attributes.payload";
    let requests = row_insert_request(
        "traces",
        vec![field_schema(column_name, ColumnDataType::Binary)],
        vec![
            row(vec![Some(ValueData::BinaryValue(vec![1, 2, 3]))]),
            row(vec![Some(ValueData::BinaryValue(vec![4, 5, 6]))]),
            row(vec![Some(ValueData::StringValue("value".to_string()))]),
        ],
    );
    let metadata = ["span-1", "span-2", "span-3"]
        .into_iter()
        .map(|span_id| TraceSpanMetadata {
            trace_id: "trace-id".to_string(),
            span_id: span_id.to_string(),
            operation: None,
        })
        .collect();
    let retry = TraceChunkRetry::try_new(
        requests.table_name,
        requests.rows.unwrap(),
        metadata,
        HashMap::from([(
            column_name.to_string(),
            TraceRetryColumn {
                present_rows: vec![0, 1, 2],
                binary_types: vec![(0, TraceBinaryType::Binary), (1, TraceBinaryType::Json)],
            },
        )]),
    )
    .unwrap();

    let projected = retry
        .rows
        .into_iter()
        .map(|row| row.into_rows(&retry.schema).unwrap().1)
        .collect::<Vec<_>>();

    assert!(projected[0].schema[0].datatype_extension.is_none());
    assert!(matches!(
        projected[1].schema[0]
            .datatype_extension
            .as_ref()
            .and_then(|extension| extension.type_ext.as_ref()),
        Some(TypeExt::JsonType(_))
    ));
    assert_eq!(
        projected[2].schema[0].datatype,
        ColumnDataType::String as i32
    );
    assert!(projected[2].schema[0].datatype_extension.is_none());
}

#[test]
fn test_trace_chunk_retry_reconstructs_converter_request() {
    let spans = vec![
        trace_span(
            "span-1",
            vec![
                trace_attribute("first", OtlpValue::IntValue(1)),
                trace_attribute("payload", OtlpValue::BytesValue(vec![1, 2, 3])),
            ],
        ),
        trace_span(
            "span-2",
            vec![
                trace_attribute("second", OtlpValue::DoubleValue(2.5)),
                trace_attribute(
                    "payload",
                    OtlpValue::ArrayValue(ArrayValue {
                        values: vec![AnyValue {
                            value: Some(OtlpValue::StringValue("value".to_string())),
                        }],
                    }),
                ),
            ],
        ),
    ];
    let metadata = spans.iter().map(TraceSpanMetadata::from).collect();
    let (expected_table_data, _) =
        servers::otlp::trace::v1::v1_to_main_table_data_with_schema(spans.clone()).unwrap();
    let (expected_schema, mut expected_rows) = expected_table_data.into_schema_and_rows();
    for row in &mut expected_rows {
        row.values.resize(expected_schema.len(), Value::default());
    }
    let expected = row_insert_request("traces", expected_schema, expected_rows);
    let (table_data, batch_schema) =
        servers::otlp::trace::v1::v1_to_main_table_data_with_schema(spans).unwrap();
    let (schema, rows) = table_data.into_schema_and_rows();
    let retry = TraceChunkRetry::try_new(
        "traces".to_string(),
        Rows { schema, rows },
        metadata,
        batch_schema.into_retry_columns(),
    )
    .unwrap();

    assert_eq!(retry.to_request().unwrap(), expected);
}

#[test]
fn test_trace_request_schema_detects_datatype_extension_conflicts() {
    let column_name = "span_attributes.payload";
    let binary_schema = field_schema(column_name, ColumnDataType::Binary);
    let json_schema = json_field_schema(column_name);
    let legacy_json_schema = ColumnSchema {
        datatype: ColumnDataType::Json as i32,
        ..json_schema.clone()
    };

    let mut request_schema = TraceRequestSchema::default();
    request_schema
        .observe_trace_column(0, &binary_schema, None)
        .unwrap();
    request_schema
        .observe_trace_column(1, &json_schema, None)
        .unwrap();
    assert_eq!(
        request_schema.incompatible_schema_observations(None),
        HashMap::from([(column_name.to_string(), HashSet::from([0, 1]))])
    );

    let mut equivalent_json_request_schema = TraceRequestSchema::default();
    equivalent_json_request_schema
        .observe_trace_column(0, &json_schema, None)
        .unwrap();
    equivalent_json_request_schema
        .observe_trace_column(1, &legacy_json_schema, None)
        .unwrap();
    assert!(
        equivalent_json_request_schema
            .incompatible_schema_observations(None)
            .is_empty()
    );

    let mut incompatible_json_request_schema = TraceRequestSchema::default();
    incompatible_json_request_schema
        .observe_trace_column(0, &binary_schema, None)
        .unwrap();
    incompatible_json_request_schema
        .observe_trace_column(1, &legacy_json_schema, None)
        .unwrap();
    assert_eq!(
        incompatible_json_request_schema.incompatible_schema_observations(None),
        HashMap::from([(column_name.to_string(), HashSet::from([0, 1]))])
    );

    let existing_json_schema =
        DatatypesSchemaBuilder::try_from_columns(vec![DatatypesColumnSchema::new(
            column_name,
            ConcreteDataType::json_datatype(),
            true,
        )])
        .unwrap()
        .build()
        .unwrap();
    let mut binary_request_schema = TraceRequestSchema::default();
    binary_request_schema
        .observe_trace_column(0, &binary_schema, None)
        .unwrap();
    assert_eq!(
        binary_request_schema.incompatible_schema_observations(Some(&existing_json_schema)),
        HashMap::from([(column_name.to_string(), HashSet::from([0]))])
    );

    let mut json_request_schema = TraceRequestSchema::default();
    json_request_schema
        .observe_trace_column(0, &json_schema, None)
        .unwrap();
    assert!(
        json_request_schema
            .incompatible_schema_observations(Some(&existing_json_schema))
            .is_empty()
    );
}

#[test]
fn test_trace_request_schema_isolates_non_candidate_batch() {
    let column_name = "span_attributes.payload";
    let string_schema = field_schema(column_name, ColumnDataType::String);
    let binary_schema = field_schema(column_name, ColumnDataType::Binary);
    let existing_string_schema =
        DatatypesSchemaBuilder::try_from_columns(vec![DatatypesColumnSchema::new(
            column_name,
            ConcreteDataType::string_datatype(),
            true,
        )])
        .unwrap()
        .build()
        .unwrap();

    let mut request_schema = TraceRequestSchema::default();
    request_schema
        .observe_trace_column(0, &string_schema, Some(ColumnDataType::String))
        .unwrap();
    request_schema
        .observe_trace_column(1, &binary_schema, Some(ColumnDataType::Binary))
        .unwrap();

    assert_eq!(
        request_schema.incompatible_schema_observations(Some(&existing_string_schema)),
        HashMap::from([(column_name.to_string(), HashSet::from([1]))])
    );
}

#[test]
fn test_trace_request_schema_keeps_signed_request_into_existing_unsigned_column() {
    // Regression for the unsigned -> signed transition: an existing
    // `duration_nano` UInt64 column must NOT exclude a new signed (Int64)
    // batch as "logically incompatible". The batch must reach the
    // reconciliation path, which coerces Int64 -> UInt64 in place (no ALTER).
    // Excluding it up front made ingestion error after the flip.
    let column_name = "duration_nano";
    let int64_schema = field_schema(column_name, ColumnDataType::Int64);
    let existing_uint64_schema =
        DatatypesSchemaBuilder::try_from_columns(vec![DatatypesColumnSchema::new(
            column_name,
            ConcreteDataType::uint64_datatype(),
            true,
        )])
        .unwrap()
        .build()
        .unwrap();

    let mut request_schema = TraceRequestSchema::default();
    request_schema
        .observe_trace_column(0, &int64_schema, Some(ColumnDataType::Int64))
        .unwrap();

    assert_eq!(
        request_schema.incompatible_schema_observations(Some(&existing_uint64_schema)),
        HashMap::new()
    );
}

#[test]
fn test_trace_request_schema_isolates_non_candidate_new_column_batch() {
    let column_name = "span_attributes.payload";
    for datatypes in [
        [
            ColumnDataType::String,
            ColumnDataType::Int64,
            ColumnDataType::Binary,
        ],
        [
            ColumnDataType::Binary,
            ColumnDataType::Int64,
            ColumnDataType::String,
        ],
    ] {
        let binary_batch = datatypes
            .iter()
            .position(|datatype| *datatype == ColumnDataType::Binary)
            .unwrap();
        let mut request_schema = TraceRequestSchema::default();
        for (batch_index, datatype) in datatypes.into_iter().enumerate() {
            request_schema
                .observe_trace_column(
                    batch_index,
                    &field_schema(column_name, datatype),
                    Some(datatype),
                )
                .unwrap();
        }

        assert_eq!(
            request_schema.incompatible_schema_observations(None),
            HashMap::from([(column_name.to_string(), HashSet::from([binary_batch]),)])
        );
    }
}

#[test]
fn test_trace_request_schema_isolates_unsupported_type_batches() {
    let mixed_column = "span_attributes.mixed";
    let unrelated_column = "span_attributes.unrelated";
    let int_schema = field_schema(mixed_column, ColumnDataType::Int64);
    let bool_schema = field_schema(mixed_column, ColumnDataType::Boolean);
    let string_schema = field_schema(unrelated_column, ColumnDataType::String);
    let mut request_schema = TraceRequestSchema::default();
    request_schema
        .observe_trace_column(0, &int_schema, Some(ColumnDataType::Int64))
        .unwrap();
    request_schema
        .observe_trace_column(0, &string_schema, Some(ColumnDataType::String))
        .unwrap();
    request_schema
        .observe_trace_column(1, &bool_schema, Some(ColumnDataType::Boolean))
        .unwrap();
    request_schema
        .observe_trace_column(1, &string_schema, Some(ColumnDataType::String))
        .unwrap();

    let TraceRequestSchemaPlan::IncompatibleObservations(exclusions) =
        request_schema.resolve_table_schema(None)
    else {
        panic!("expected incompatible trace schema batches");
    };
    assert_eq!(
        exclusions,
        HashMap::from([(mixed_column.to_string(), HashSet::from([0, 1]))])
    );
}

#[test]
fn test_trace_request_schema_drops_failed_batch_observations() {
    let table_name = "trace_failed_batch";
    let column_name = "span_attributes.value";
    let failed_only_column = "span_attributes.server.port";
    let safe_column = "span_attributes.safe";
    let string_schema = field_schema(column_name, ColumnDataType::String);
    let float_schema = field_schema(column_name, ColumnDataType::Float64);
    let failed_only_schema = field_schema(failed_only_column, ColumnDataType::String);
    let service_schema = tag_schema(SERVICE_NAME_COLUMN, ColumnDataType::String);
    let safe_schema = field_schema(safe_column, ColumnDataType::Boolean);

    let mut good_request = row_insert_request(
        table_name,
        vec![string_schema.clone()],
        vec![row(vec![Some(ValueData::StringValue("1.5".to_string()))])],
    );
    let mut bad_request = row_insert_request(
        table_name,
        vec![
            string_schema.clone(),
            failed_only_schema.clone(),
            service_schema.clone(),
            safe_schema.clone(),
        ],
        vec![row(vec![
            Some(ValueData::StringValue("not-a-number".to_string())),
            Some(ValueData::StringValue("invalid-port".to_string())),
            Some(ValueData::StringValue("frontend".to_string())),
            Some(ValueData::BoolValue(true)),
        ])],
    );
    let original_bad_request = bad_request.clone();

    let mut request_schema = TraceRequestSchema::default();
    request_schema
        .observe_trace_column(0, &string_schema, Some(ColumnDataType::String))
        .unwrap();
    request_schema
        .observe_trace_column(0, &float_schema, Some(ColumnDataType::Float64))
        .unwrap();
    request_schema
        .observe_trace_column(1, &string_schema, Some(ColumnDataType::String))
        .unwrap();
    request_schema
        .observe_trace_column(1, &failed_only_schema, Some(ColumnDataType::String))
        .unwrap();
    request_schema
        .observe_trace_column(1, &service_schema, Some(ColumnDataType::String))
        .unwrap();
    request_schema
        .observe_trace_column(1, &safe_schema, Some(ColumnDataType::Boolean))
        .unwrap();
    ready_plan(request_schema.resolve_table_schema(None));

    let mut chunk_states = vec![
        TraceChunkSchemaState::Prepared,
        TraceChunkSchemaState::Prepared,
    ];
    assert_eq!(
        Instance::prepare_trace_v1_chunk_rewrite(
            &request_schema,
            0,
            &mut good_request,
            &mut chunk_states[0],
        )
        .unwrap(),
        None
    );
    let failed_column = Instance::prepare_trace_v1_chunk_rewrite(
        &request_schema,
        1,
        &mut bad_request,
        &mut chunk_states[1],
    )
    .unwrap();
    let exclusions = HashMap::from([(failed_column.unwrap(), HashSet::from([1]))]);
    assert_eq!(
        exclusions,
        HashMap::from([(column_name.to_string(), HashSet::from([1]))])
    );
    assert_eq!(chunk_states[0], TraceChunkSchemaState::Prepared);
    assert_eq!(chunk_states[1], TraceChunkSchemaState::ReconcilePerChunk);

    let mut chunks = vec![
        trace_chunk_retry(&good_request, &["good-span"]),
        trace_chunk_retry(&bad_request, &["bad-span"]),
    ];
    Instance::exclude_trace_v1_schema_observations(
        &mut request_schema,
        &mut chunks,
        &mut chunk_states,
        &exclusions,
    )
    .unwrap();
    assert!(
        !request_schema
            .column_indexes
            .contains_key(failed_only_column)
    );
    assert!(
        !request_schema
            .column_indexes
            .contains_key(SERVICE_NAME_COLUMN)
    );
    assert!(!request_schema.column_indexes.contains_key(safe_column));
    let plan = ready_plan(request_schema.resolve_table_schema(None));
    assert_eq!(plan.ensure_columns.len(), 1);
    assert_eq!(plan.ensure_columns[0].column_name, column_name);
    assert_eq!(
        Instance::prepare_trace_v1_chunk_rewrite(
            &request_schema,
            1,
            &mut bad_request,
            &mut chunk_states[1],
        )
        .unwrap(),
        None
    );

    let good_rows = good_request.rows.as_ref().unwrap();
    assert_eq!(good_rows.schema[0].datatype, ColumnDataType::Float64 as i32);
    assert_eq!(
        good_rows.rows[0].values[0].value_data,
        Some(ValueData::F64Value(1.5))
    );
    assert_eq!(bad_request, original_bad_request);
}

#[test]
fn test_trace_request_schema_splits_failed_chunk_before_exclusion() {
    let table_name = "trace_failed_chunk";
    let value_column = "span_attributes.value";
    let port_column = "span_attributes.server.port";
    let boolean_schema = field_schema(value_column, ColumnDataType::Boolean);
    let int_schema = field_schema(value_column, ColumnDataType::Int64);
    let string_schema = field_schema(value_column, ColumnDataType::String);
    let port_string_schema = field_schema(port_column, ColumnDataType::String);
    let port_int_schema = field_schema(port_column, ColumnDataType::Int64);
    let requests = [
        row_insert_request(
            table_name,
            vec![boolean_schema, port_string_schema],
            vec![
                row(vec![
                    Some(ValueData::BoolValue(true)),
                    Some(ValueData::StringValue("1".to_string())),
                ]),
                row(vec![
                    Some(ValueData::BoolValue(false)),
                    Some(ValueData::StringValue("bad".to_string())),
                ]),
            ],
        ),
        row_insert_request(
            table_name,
            vec![int_schema, port_int_schema.clone()],
            vec![row(vec![
                Some(ValueData::I64Value(2)),
                Some(ValueData::I64Value(2)),
            ])],
        ),
        row_insert_request(
            table_name,
            vec![string_schema, port_int_schema],
            vec![row(vec![
                Some(ValueData::StringValue("3".to_string())),
                Some(ValueData::I64Value(3)),
            ])],
        ),
    ];
    let mut chunks = vec![
        trace_chunk_retry(&requests[0], &["good-span", "bad-span"]),
        trace_chunk_retry(&requests[1], &["int-span"]),
        trace_chunk_retry(&requests[2], &["string-span"]),
    ];
    let mut chunk_states = vec![TraceChunkSchemaState::Prepared; chunks.len()];
    let mut request_schema = TraceRequestSchema::default();
    for (batch_index, chunk) in chunks.iter().enumerate() {
        request_schema
            .observe_retry_chunk(batch_index, chunk)
            .unwrap();
    }

    ready_plan(request_schema.resolve_table_schema(None));
    let value_index = request_schema.column_indexes[value_column];
    assert_eq!(
        request_schema.columns[value_index].target_type,
        Some(ColumnDataType::String)
    );

    let exclusions =
        Instance::prevalidate_trace_v1_chunk_rewrites(&request_schema, &chunks, &mut chunk_states)
            .unwrap();
    assert_eq!(
        exclusions,
        HashMap::from([(port_column.to_string(), HashSet::from([0]))])
    );
    Instance::exclude_trace_v1_schema_observations(
        &mut request_schema,
        &mut chunks,
        &mut chunk_states,
        &exclusions,
    )
    .unwrap();
    assert_eq!(chunks.len(), 4);
    assert!(chunks.iter().all(|chunk| chunk.rows.len() == 1));

    ready_plan(request_schema.resolve_table_schema(None));
    let exclusions =
        Instance::prevalidate_trace_v1_chunk_rewrites(&request_schema, &chunks, &mut chunk_states)
            .unwrap();
    assert_eq!(
        exclusions,
        HashMap::from([(port_column.to_string(), HashSet::from([1]))])
    );
    Instance::exclude_trace_v1_schema_observations(
        &mut request_schema,
        &mut chunks,
        &mut chunk_states,
        &exclusions,
    )
    .unwrap();

    ready_plan(request_schema.resolve_table_schema(None));
    let value_index = request_schema.column_indexes[value_column];
    assert_eq!(
        request_schema.columns[value_index].target_type,
        Some(ColumnDataType::String)
    );
    assert_eq!(chunk_states[0], TraceChunkSchemaState::Prepared);
    assert_eq!(chunk_states[1], TraceChunkSchemaState::ReconcilePerChunk);
}

#[test]
fn test_trace_request_schema_prevalidates_fixed_columns_before_conflicts() {
    let table_name = "trace_fixed_column_conflict";
    let conflict_column = "span_attributes.conflict";
    let value_column = "span_attributes.value";
    let port_column = "span_attributes.server.port";
    let requests = [
        row_insert_request(
            table_name,
            vec![
                field_schema(conflict_column, ColumnDataType::String),
                field_schema(value_column, ColumnDataType::Boolean),
            ],
            vec![row(vec![
                Some(ValueData::StringValue("text".to_string())),
                Some(ValueData::BoolValue(true)),
            ])],
        ),
        row_insert_request(
            table_name,
            vec![
                field_schema(conflict_column, ColumnDataType::Binary),
                field_schema(port_column, ColumnDataType::String),
            ],
            vec![row(vec![
                Some(ValueData::BinaryValue(vec![1])),
                Some(ValueData::StringValue("bad".to_string())),
            ])],
        ),
        row_insert_request(
            table_name,
            vec![field_schema(value_column, ColumnDataType::Int64)],
            vec![row(vec![Some(ValueData::I64Value(2))])],
        ),
        row_insert_request(
            table_name,
            vec![field_schema(value_column, ColumnDataType::String)],
            vec![row(vec![Some(ValueData::StringValue("3".to_string()))])],
        ),
    ];
    let mut chunks = requests
        .iter()
        .map(|request| trace_chunk_retry(request, &["span"]))
        .collect::<Vec<_>>();
    let mut chunk_states = vec![TraceChunkSchemaState::Prepared; chunks.len()];
    let mut request_schema = TraceRequestSchema::default();
    for (batch_index, chunk) in chunks.iter().enumerate() {
        request_schema
            .observe_retry_chunk(batch_index, chunk)
            .unwrap();
    }

    assert_eq!(
        request_schema.incompatible_schema_observations(None),
        HashMap::from([(conflict_column.to_string(), HashSet::from([1]),)])
    );
    let exclusions = Instance::prevalidate_trace_v1_fixed_columns(&chunks, &chunk_states).unwrap();
    assert_eq!(
        exclusions,
        HashMap::from([(port_column.to_string(), HashSet::from([1]))])
    );
    Instance::exclude_trace_v1_schema_observations(
        &mut request_schema,
        &mut chunks,
        &mut chunk_states,
        &exclusions,
    )
    .unwrap();

    assert!(
        request_schema
            .incompatible_schema_observations(None)
            .is_empty()
    );
    ready_plan(request_schema.resolve_table_schema(None));
    let value_index = request_schema.column_indexes[value_column];
    assert_eq!(
        request_schema.columns[value_index].target_type,
        Some(ColumnDataType::String)
    );
    assert_eq!(chunk_states[0], TraceChunkSchemaState::Prepared);
    assert_eq!(chunk_states[1], TraceChunkSchemaState::ReconcilePerChunk);
}

#[test]
fn test_trace_request_schema_uses_global_columns_and_types() {
    let table_name = "trace_global_schema";
    let attr_num = "span_attributes.attr_num";
    let attr_later = "span_attributes.attr_later";
    let mut first_chunk = row_insert_request(
        table_name,
        vec![field_schema(attr_num, ColumnDataType::Int64)],
        vec![row(vec![Some(ValueData::I64Value(1))])],
    );
    let mut second_chunk = row_insert_request(
        table_name,
        vec![
            field_schema(attr_num, ColumnDataType::Float64),
            field_schema(attr_later, ColumnDataType::Boolean),
        ],
        vec![row(vec![
            Some(ValueData::F64Value(2.5)),
            Some(ValueData::BoolValue(true)),
        ])],
    );

    let mut request_schema = TraceRequestSchema::default();
    let attr_num_i64 = field_schema(attr_num, ColumnDataType::Int64);
    let attr_num_f64 = field_schema(attr_num, ColumnDataType::Float64);
    let attr_later_bool = field_schema(attr_later, ColumnDataType::Boolean);
    request_schema
        .observe_trace_column(0, &attr_num_i64, Some(ColumnDataType::Int64))
        .unwrap();
    request_schema
        .observe_trace_column(1, &attr_num_f64, Some(ColumnDataType::Float64))
        .unwrap();
    request_schema
        .observe_trace_column(1, &attr_later_bool, Some(ColumnDataType::Boolean))
        .unwrap();

    let existing_schema =
        DatatypesSchemaBuilder::try_from_columns(vec![DatatypesColumnSchema::new(
            attr_num,
            ConcreteDataType::int64_datatype(),
            true,
        )])
        .unwrap()
        .build()
        .unwrap();
    let pre_alter = ready_plan(request_schema.resolve_table_schema(Some(&existing_schema)));
    assert_eq!(pre_alter.modify_float64_columns, vec![attr_num.to_string()]);
    assert_eq!(pre_alter.ensure_columns.len(), 1);
    assert_eq!(pre_alter.ensure_columns[0].column_name, attr_later);

    prepare_and_apply(&request_schema, 0, &mut first_chunk);
    prepare_and_apply(&request_schema, 1, &mut second_chunk);

    let rows = first_chunk.rows.as_ref().unwrap();
    assert_eq!(rows.schema.len(), 1);
    assert_eq!(rows.schema[0].column_name, attr_num);
    assert_eq!(rows.schema[0].datatype, ColumnDataType::Float64 as i32);
    assert_eq!(
        rows.rows[0].values[0].value_data,
        Some(ValueData::F64Value(1.0))
    );

    let rows = second_chunk.rows.as_ref().unwrap();
    assert_eq!(rows.schema.len(), 2);
    assert_eq!(rows.schema[0].column_name, attr_num);
    assert_eq!(rows.schema[0].datatype, ColumnDataType::Float64 as i32);
    assert_eq!(rows.schema[1].column_name, attr_later);
    assert_eq!(rows.schema[1].datatype, ColumnDataType::Boolean as i32);
    assert_eq!(
        rows.rows[0].values[0].value_data,
        Some(ValueData::F64Value(2.5))
    );
    assert_eq!(
        rows.rows[0].values[1].value_data,
        Some(ValueData::BoolValue(true))
    );
}

#[test]
fn test_trace_request_schema_resolves_three_compatible_types() {
    let column_name = "span_attributes.value";
    let mut request_schema = TraceRequestSchema::default();
    for (batch_index, datatype) in [
        ColumnDataType::String,
        ColumnDataType::Int64,
        ColumnDataType::Float64,
    ]
    .into_iter()
    .enumerate()
    {
        let schema = field_schema(column_name, datatype);
        request_schema
            .observe_trace_column(batch_index, &schema, Some(datatype))
            .unwrap();
    }

    let plan = ready_plan(request_schema.resolve_table_schema(None));
    assert_eq!(plan.ensure_columns.len(), 1);
    assert_eq!(
        plan.ensure_columns[0].datatype,
        ColumnDataType::Float64 as i32
    );
}

#[test]
fn test_trace_request_schema_creates_table_without_padding_batches() {
    let table_name = "trace_create_schema";
    let attr_num = "span_attributes.attr_num";
    let attr_later = "span_attributes.attr_later";
    let mut first_chunk = row_insert_request(
        table_name,
        vec![field_schema(attr_num, ColumnDataType::Int64)],
        vec![row(vec![Some(ValueData::I64Value(1))])],
    );
    let mut second_chunk = row_insert_request(
        table_name,
        vec![
            field_schema(attr_num, ColumnDataType::Float64),
            field_schema(attr_later, ColumnDataType::Boolean),
        ],
        vec![row(vec![
            Some(ValueData::F64Value(2.5)),
            Some(ValueData::BoolValue(true)),
        ])],
    );

    let mut request_schema = TraceRequestSchema::default();
    let attr_num_i64 = field_schema(attr_num, ColumnDataType::Int64);
    let attr_num_f64 = field_schema(attr_num, ColumnDataType::Float64);
    let attr_later_bool = field_schema(attr_later, ColumnDataType::Boolean);
    request_schema
        .observe_trace_column(0, &attr_num_i64, Some(ColumnDataType::Int64))
        .unwrap();
    request_schema
        .observe_trace_column(1, &attr_num_f64, Some(ColumnDataType::Float64))
        .unwrap();
    request_schema
        .observe_trace_column(1, &attr_later_bool, Some(ColumnDataType::Boolean))
        .unwrap();

    let pre_alter = ready_plan(request_schema.resolve_table_schema(None));
    assert!(pre_alter.modify_float64_columns.is_empty());
    assert_eq!(pre_alter.ensure_columns.len(), 2);
    assert_eq!(pre_alter.ensure_columns[0].column_name, attr_num);
    assert_eq!(
        pre_alter.ensure_columns[0].datatype,
        ColumnDataType::Float64 as i32
    );
    assert_eq!(pre_alter.ensure_columns[1].column_name, attr_later);

    prepare_and_apply(&request_schema, 0, &mut first_chunk);
    prepare_and_apply(&request_schema, 1, &mut second_chunk);

    let rows = first_chunk.rows.as_ref().unwrap();
    assert_eq!(rows.schema.len(), 1);
    assert_eq!(rows.schema[0].column_name, attr_num);
    assert_eq!(rows.schema[0].datatype, ColumnDataType::Float64 as i32);
    assert_eq!(
        rows.rows[0].values[0].value_data,
        Some(ValueData::F64Value(1.0))
    );
    assert_eq!(rows.rows[0].values.len(), 1);

    let rows = second_chunk.rows.as_ref().unwrap();
    assert_eq!(rows.schema.len(), 2);
    assert_eq!(rows.schema[0].column_name, attr_num);
    assert_eq!(rows.schema[1].column_name, attr_later);
}

#[test]
fn test_trace_request_schema_re_resolves_after_concurrent_create() {
    let table_name = "trace_concurrent_create";
    let column_name = "span_attributes.value";
    let string_schema = field_schema(column_name, ColumnDataType::String);
    let mut requests = row_insert_request(
        table_name,
        vec![string_schema.clone()],
        vec![row(vec![Some(ValueData::StringValue("42".to_string()))])],
    );

    let mut request_schema = TraceRequestSchema::default();
    request_schema
        .observe_trace_column(0, &string_schema, Some(ColumnDataType::String))
        .unwrap();
    let initial_plan = ready_plan(request_schema.resolve_table_schema(None));
    assert!(!initial_plan.ensure_columns.is_empty());
    assert!(!initial_plan.alter_existing);
    let initial_targets = request_schema.resolved_target_types();

    let concurrent_schema =
        DatatypesSchemaBuilder::try_from_columns(vec![DatatypesColumnSchema::new(
            column_name,
            ConcreteDataType::int64_datatype(),
            true,
        )])
        .unwrap()
        .build()
        .unwrap();
    let final_plan = ready_plan(request_schema.resolve_table_schema(Some(&concurrent_schema)));
    assert!(!final_plan.requires_ddl());
    assert!(final_plan.alter_existing);
    assert_ne!(initial_targets, request_schema.resolved_target_types());

    prepare_and_apply(&request_schema, 0, &mut requests);
    let rows = requests.rows.as_ref().unwrap();
    assert_eq!(rows.schema[0].datatype, ColumnDataType::Int64 as i32);
    assert_eq!(
        rows.rows[0].values[0].value_data,
        Some(ValueData::I64Value(42))
    );
}

#[test]
fn test_trace_request_schema_keeps_request_intact_on_coercion_failure() {
    let table_name = "trace_atomic_rewrite";
    let column_name = "span_attributes.value";
    let string_schema = field_schema(column_name, ColumnDataType::String);
    let float_schema = field_schema(column_name, ColumnDataType::Float64);
    let requests = row_insert_request(
        table_name,
        vec![string_schema.clone()],
        vec![row(vec![Some(ValueData::StringValue(
            "not-a-number".to_string(),
        ))])],
    );
    let original = requests.clone();

    let mut request_schema = TraceRequestSchema::default();
    request_schema
        .observe_trace_column(0, &string_schema, Some(ColumnDataType::String))
        .unwrap();
    request_schema
        .observe_trace_column(0, &float_schema, Some(ColumnDataType::Float64))
        .unwrap();
    ready_plan(request_schema.resolve_table_schema(None));

    assert!(
        request_schema
            .prepare_request_rewrite(0, &requests)
            .is_err()
    );
    assert_eq!(requests, original);
}

use opentelemetry_proto::tonic::trace::v1::{ResourceSpans, ScopeSpans};

use super::{ExportTraceServiceRequest, trace_conventions};

fn resource_spans(resource_url: &str, scope_urls: &[&str]) -> ResourceSpans {
    ResourceSpans {
        schema_url: resource_url.to_string(),
        scope_spans: scope_urls
            .iter()
            .map(|u| ScopeSpans {
                schema_url: u.to_string(),
                ..Default::default()
            })
            .collect(),
        ..Default::default()
    }
}

#[test]
fn test_trace_conventions() {
    let unknown = ExportTraceServiceRequest::default();
    assert_eq!(trace_conventions(&unknown), "unknown");

    let url = "https://opentelemetry.io/schemas/1.27.0";
    let single = ExportTraceServiceRequest {
        resource_spans: vec![resource_spans("", &[url, url])],
    };
    assert_eq!(trace_conventions(&single), url);

    let resource_level = ExportTraceServiceRequest {
        resource_spans: vec![resource_spans(url, &[""])],
    };
    assert_eq!(trace_conventions(&resource_level), url);

    let conflicting = ExportTraceServiceRequest {
        resource_spans: vec![resource_spans(
            "",
            &[url, "https://opentelemetry.io/schemas/1.30.0"],
        )],
    };
    assert_eq!(trace_conventions(&conflicting), "mixed");
}

#[test]
fn test_merge_trace_v2_rows() -> servers::error::Result<()> {
    let batch = Rows {
        schema: vec![ColumnSchema {
            column_name: "trace_id".to_string(),
            datatype: ColumnDataType::String as i32,
            ..Default::default()
        }],
        rows: vec![Row {
            values: vec![Value {
                value_data: Some(ValueData::StringValue("trace".to_string())),
            }],
        }],
    };
    let mut rows = Rows::default();
    super::merge_trace_v2_rows(&mut rows, batch.clone())?;
    super::merge_trace_v2_rows(&mut rows, batch.clone())?;
    assert_eq!(rows.rows.len(), 2);

    let before = rows.clone();
    let mut incompatible = batch;
    incompatible.schema[0].column_name = "span_id".to_string();
    let result = super::merge_trace_v2_rows(&mut rows, incompatible);
    assert!(matches!(
        result,
        Err(servers::error::Error::Internal { .. })
    ));
    assert_eq!(rows, before);
    Ok(())
}
