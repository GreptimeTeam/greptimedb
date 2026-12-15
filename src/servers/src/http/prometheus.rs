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

use std::borrow::Borrow;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::hash::{Hash, Hasher};
use std::sync::Arc;
use std::time::SystemTime;

use arrow::array::{Array, AsArray};
use arrow::datatypes::{
    Date32Type, Date64Type, Decimal128Type, Float32Type, Float64Type, Int8Type, Int16Type,
    Int32Type, Int64Type, IntervalDayTimeType, IntervalMonthDayNanoType, IntervalYearMonthType,
    UInt8Type, UInt16Type, UInt32Type, UInt64Type,
};
use arrow_schema::{DataType, IntervalUnit};
use auth::{PermissionTableTarget, PermissionTableTargets, UserProviderRef};
use axum::extract::rejection::FormRejection;
use axum::extract::{FromRequest, Path, Query, Request, State};
use axum::{Extension, Form};
use catalog::CatalogManagerRef;
use common_catalog::consts;
use common_decimal::Decimal128;
use common_error::ext::ErrorExt;
use common_error::status_code::StatusCode;
use common_query::native_histogram::is_native_histogram_value_type;
use common_query::promql_annotations::promql_annotation_collector;
use common_query::{Output, OutputData};
use common_recordbatch::{RecordBatch, RecordBatches};
use common_telemetry::{debug, tracing};
use common_time::util::{current_time_rfc3339, yesterday_rfc3339};
use common_time::{Date, IntervalDayTime, IntervalMonthDayNano, IntervalYearMonth};
use common_version::OwnedBuildInfo;
use datafusion_common::ScalarValue;
use datatypes::prelude::ConcreteDataType;
use datatypes::schema::{ColumnSchema, SchemaRef};
use datatypes::types::jsonb_to_string;
use futures::future::join_all;
use futures::{StreamExt, TryStreamExt};
use promql_parser::label::{METRIC_NAME, MatchOp, Matcher, Matchers};
use promql_parser::parser::token::{self, TokenType};
use promql_parser::parser::value::ValueType;
use promql_parser::parser::{
    AggregateExpr, BinModifier, BinaryExpr, Call, Expr as PromqlExpr, LabelModifier,
    MatrixSelector, ParenExpr, SubqueryExpr, UnaryExpr, VectorMatchCardinality, VectorSelector,
};
use query::parser::{
    DEFAULT_LOOKBACK_STRING, PromQuery, QueryLanguageParser, QueryStatement, lookback_or_default,
};
use query::promql::label_values::signed_millis_since_epoch;
use query::promql::planner::NATIVE_PROMQL_EXTENSION_KEY;
use serde::de::{self, DeserializeOwned, MapAccess, Visitor};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use servers_api::error::{
    CollectRecordbatchSnafu, ConvertScalarValueSnafu, DataFusionSnafu, Error, InvalidQuerySnafu,
    NotSupportedSnafu, ParseTimestampSnafu, Result, TableNotFoundSnafu, UnexpectedResultSnafu,
};
use session::context::{Channel, QueryContext, QueryContextRef};
use session::hints::PROMQL_ROLLUP_CACHE_NOCACHE;
use snafu::{Location, OptionExt, ResultExt, ensure};
use store_api::metric_engine_consts::{
    DATA_SCHEMA_TABLE_ID_COLUMN_NAME, DATA_SCHEMA_TSID_COLUMN_NAME, LOGICAL_TABLE_METADATA_KEY,
    METRIC_ENGINE_NAME,
};
use store_api::mito_engine_options::SST_FORMAT_KEY;
use table::TableRef;
use table::metadata::TableInfo;
use table::requests::{
    METRIC_TEMPORALITY_DELTA, SEMANTIC_METRIC_TEMPORALITY, SEMANTIC_METRIC_TYPE,
    SEMANTIC_METRIC_UNIT, SEMANTIC_VALUE_MIXED,
};

pub use super::result::prometheus_resp::{PromSampleValue, PrometheusJsonResponse};
use crate::http::authorize::{first_non_empty, select_database};
use crate::http::header::collect_plan_metrics;
use crate::otlp::metrics::ucum_to_openmetrics_unit;
use crate::prom_store::{FIELD_NAME_LABEL, METRIC_NAME_LABEL, is_database_selection_label};
use crate::prometheus_handler::{
    LabelValueMetric, ParsedPromQuery, PrometheusHandlerRef, resolve_schema_from_matchers,
};

/// For [ValueType::Vector] result type
#[derive(Debug, Default, Serialize, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct PromSeriesVector {
    pub metric: BTreeMap<String, String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub value: Option<(f64, String)>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub histogram: Option<(f64, PromNativeHistogram)>,
}

/// For [ValueType::Matrix] result type
#[derive(Debug, Default, Serialize, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct PromSeriesMatrix {
    pub metric: BTreeMap<String, String>,
    #[serde(skip_serializing_if = "Vec::is_empty", default)]
    pub values: Vec<(f64, PromSampleValue)>,
    #[serde(skip_serializing_if = "Vec::is_empty", default)]
    pub histograms: Vec<(f64, PromNativeHistogram)>,
}

/// A native histogram sample in the Prometheus HTTP API JSON format.
#[derive(Debug, Default, Serialize, Deserialize, PartialEq)]
pub struct PromNativeHistogram {
    /// Total number of observations, encoded as a string.
    pub count: String,
    /// Sum of all observations, encoded as a string.
    pub sum: String,
    /// Populated buckets as `(boundary rule, lower bound, upper bound, count)`.
    ///
    /// Boundary rules are `0` for lower-open/upper-closed, `1` for
    /// lower-closed/upper-open, `2` for both bounds open, and `3` for both
    /// bounds closed. Bounds and counts are encoded as strings.
    pub buckets: Vec<(u8, String, String, String)>,
}

/// Variants corresponding to [ValueType]
#[derive(Debug, Serialize, Deserialize, PartialEq)]
#[serde(untagged)]
pub enum PromQueryResult {
    Matrix(Vec<PromSeriesMatrix>),
    Vector(Vec<PromSeriesVector>),
    Scalar(#[serde(skip_serializing_if = "Option::is_none")] Option<(f64, String)>),
    String(#[serde(skip_serializing_if = "Option::is_none")] Option<(f64, String)>),
}

impl Default for PromQueryResult {
    fn default() -> Self {
        PromQueryResult::Matrix(Default::default())
    }
}

#[derive(Debug, Default, Serialize, Deserialize, PartialEq)]
pub struct PromData {
    #[serde(rename = "resultType")]
    pub result_type: String,
    pub result: PromQueryResult,
}

/// Metadata for a Prometheus metric family.
#[derive(Debug, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct PromMetadata {
    #[serde(rename = "type")]
    pub metric_type: String,
    pub unit: String,
    pub help: String,
}

/// A "holder" for the reference([Arc]) to a column name,
/// to help avoiding cloning [String]s when used as a [HashMap] key.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct Column(Arc<String>);

impl From<&str> for Column {
    fn from(s: &str) -> Self {
        Self(Arc::new(s.to_string()))
    }
}

#[derive(Debug, Default, Serialize, Deserialize, PartialEq)]
#[serde(untagged)]
pub enum PrometheusResponse {
    PromData(PromData),
    Labels(Vec<String>),
    Series(Vec<HashMap<Column, String>>),
    Metadata(BTreeMap<String, Vec<PromMetadata>>),
    LabelValues(Vec<String>),
    FormatQuery(String),
    BuildInfo(OwnedBuildInfo),
    #[serde(skip_deserializing)]
    ParseResult(promql_parser::parser::Expr),
    Exemplars(Vec<crate::exemplar::query::Series>),
    #[default]
    None,
}

impl PrometheusResponse {
    /// Append the other [`PrometheusResponse]`.
    /// # NOTE
    ///   Only append matrix and vector results, otherwise just ignore the other response.
    pub(super) fn append(&mut self, other: PrometheusResponse) {
        match (self, other) {
            (
                PrometheusResponse::PromData(PromData {
                    result: PromQueryResult::Matrix(lhs),
                    ..
                }),
                PrometheusResponse::PromData(PromData {
                    result: PromQueryResult::Matrix(rhs),
                    ..
                }),
            ) => {
                lhs.extend(rhs);
            }

            (
                PrometheusResponse::PromData(PromData {
                    result: PromQueryResult::Vector(lhs),
                    ..
                }),
                PrometheusResponse::PromData(PromData {
                    result: PromQueryResult::Vector(rhs),
                    ..
                }),
            ) => {
                lhs.extend(rhs);
            }
            _ => {
                // TODO(dennis): process other cases?
            }
        }
    }

    pub fn is_none(&self) -> bool {
        matches!(self, PrometheusResponse::None)
    }
}

#[derive(Debug, Default, Deserialize)]
pub struct ExemplarQuery {
    query: Option<String>,
    start: Option<String>,
    end: Option<String>,
    db: Option<String>,
    timeout: Option<String>,
}

/// Like [`axum::Form`], but falls back to `T::default()` when a non-GET/HEAD
/// request does not carry `Content-Type: application/x-www-form-urlencoded`.
///
/// This matches Prometheus's `r.FormValue` behavior so POST requests with
/// parameters in the URL query string and an empty body (e.g. from vmalert)
/// succeed instead of returning `415 Unsupported Media Type`.
#[derive(Debug, Default)]
pub struct OptionalForm<T>(pub T);

impl<T, S> FromRequest<S> for OptionalForm<T>
where
    T: DeserializeOwned + Default,
    S: Send + Sync,
{
    type Rejection = FormRejection;

    async fn from_request(req: Request, state: &S) -> Result<Self, Self::Rejection> {
        match Form::<T>::from_request(req, state).await {
            Ok(Form(value)) => Ok(Self(value)),
            Err(FormRejection::InvalidFormContentType(_)) => Ok(Self(T::default())),
            Err(err) => Err(err),
        }
    }
}

#[axum_macros::debug_handler]
#[tracing::instrument(
    skip_all,
    fields(protocol = "prometheus", request_type = "query_exemplars")
)]
pub async fn query_exemplars(
    user_provider: Option<Extension<UserProviderRef>>,
    State(handler): State<PrometheusHandlerRef>,
    Query(params): Query<ExemplarQuery>,
    Extension(mut ctx): Extension<QueryContext>,
    OptionalForm(form): OptionalForm<ExemplarQuery>,
) -> PrometheusJsonResponse {
    if let Err(error) = select_database(
        &mut ctx,
        first_non_empty(params.db.as_deref(), form.db.as_deref()),
        user_provider.as_ref().map(|Extension(provider)| provider),
    )
    .await
    {
        return PrometheusJsonResponse::error(error.status_code(), error.output_msg());
    }
    ctx.set_channel(Channel::Prometheus);
    let ctx = Arc::new(ctx);
    let _timer = crate::metrics::METRIC_HTTP_PROMETHEUS_PROMQL_ELAPSED
        .with_label_values(&[ctx.get_db_string().as_str(), "query_exemplars"])
        .start_timer();
    let query = match crate::exemplar::query::Query::parse(
        params.query.or(form.query).unwrap_or_default(),
        &params.start.or(form.start).unwrap_or_default(),
        &params.end.or(form.end).unwrap_or_default(),
        &ctx.current_schema(),
    ) {
        Ok(query) => query,
        Err(error) => {
            return PrometheusJsonResponse::error(error.status_code(), error.output_msg());
        }
    };
    let timeout = if let Some(timeout) = params.timeout.or(form.timeout) {
        match humantime::parse_duration(&timeout) {
            Ok(timeout) => Some(timeout),
            Err(error) => {
                return PrometheusJsonResponse::error(
                    StatusCode::InvalidArguments,
                    error.to_string(),
                );
            }
        }
    } else {
        ctx.query_timeout()
    };
    let future = handler.query_exemplars(query, ctx.clone());
    let result = if let Some(timeout) = timeout.filter(|timeout| !timeout.is_zero()) {
        match tokio::time::timeout(timeout, future).await {
            Ok(result) => result,
            Err(_) => {
                return PrometheusJsonResponse::error(
                    StatusCode::Cancelled,
                    "exemplar query timed out".to_string(),
                );
            }
        }
    } else {
        future.await
    };
    match result {
        Ok(series) => {
            let mut response =
                PrometheusJsonResponse::success(PrometheusResponse::Exemplars(series));
            response.warnings = ctx.warning().map(|warning| vec![warning]);
            response
        }
        Err(error) => PrometheusJsonResponse::error(error.status_code(), error.output_msg()),
    }
}

#[derive(Debug, Default, Serialize, Deserialize)]
pub struct FormatQuery {
    query: Option<String>,
}

/// Query parameters for the Prometheus metric metadata endpoint.
#[derive(Debug, Default, Serialize, Deserialize)]
pub struct MetadataQuery {
    db: Option<String>,
    limit: Option<usize>,
    metric: Option<String>,
}

#[axum_macros::debug_handler]
#[tracing::instrument(
    skip_all,
    fields(protocol = "prometheus", request_type = "format_query")
)]
pub async fn format_query(
    State(_handler): State<PrometheusHandlerRef>,
    Query(params): Query<InstantQuery>,
    Extension(_query_ctx): Extension<QueryContext>,
    OptionalForm(form_params): OptionalForm<InstantQuery>,
) -> PrometheusJsonResponse {
    let query = params.query.or(form_params.query).unwrap_or_default();
    match promql_parser::parser::parse(&query) {
        Ok(expr) => {
            let pretty = expr.prettify();
            PrometheusJsonResponse::success(PrometheusResponse::FormatQuery(pretty))
        }
        Err(reason) => {
            let err = InvalidQuerySnafu { reason }.build();
            PrometheusJsonResponse::error(err.status_code(), err.output_msg())
        }
    }
}

#[derive(Debug, Default, Serialize, Deserialize)]
pub struct BuildInfoQuery {}

#[axum_macros::debug_handler]
#[tracing::instrument(
    skip_all,
    fields(protocol = "prometheus", request_type = "build_info_query")
)]
pub async fn build_info_query() -> PrometheusJsonResponse {
    let build_info = common_version::build_info().clone();
    PrometheusJsonResponse::success(PrometheusResponse::BuildInfo(build_info.into()))
}

#[axum_macros::debug_handler]
#[tracing::instrument(
    skip_all,
    fields(protocol = "prometheus", request_type = "metadata_query")
)]
pub async fn metadata_query(
    user_provider: Option<Extension<UserProviderRef>>,
    State(handler): State<PrometheusHandlerRef>,
    Query(params): Query<MetadataQuery>,
    Extension(mut query_ctx): Extension<QueryContext>,
) -> PrometheusJsonResponse {
    if let Err(error) = select_database(
        &mut query_ctx,
        params.db.as_deref(),
        user_provider.as_ref().map(|Extension(provider)| provider),
    )
    .await
    {
        return PrometheusJsonResponse::error(error.status_code(), error.output_msg());
    }
    let query_ctx = Arc::new(query_ctx);

    if let Err(err) = handler.check_query_permission(&[], &query_ctx).await {
        return PrometheusJsonResponse::error(err.status_code(), err.output_msg());
    }
    if let Some(metric) = &params.metric
        && let Err(err) = handler
            .check_query_target_permission(
                current_schema_metric_targets(&query_ctx, std::slice::from_ref(metric)),
                &query_ctx,
            )
            .await
    {
        return PrometheusJsonResponse::error(err.status_code(), err.output_msg());
    }

    let mut metadata =
        match retrieve_metric_metadata(&query_ctx, handler.catalog_manager(), &params).await {
            Ok(metadata) => metadata,
            Err(err) => {
                return PrometheusJsonResponse::error(err.status_code(), err.output_msg());
            }
        };
    let allowed_metric_names = match handler
        .filter_metadata_metric_names(
            metadata.keys().cloned().collect(),
            query_ctx.current_schema().as_str(),
            &query_ctx,
        )
        .await
    {
        Ok(metric_names) => metric_names,
        Err(err) => {
            return PrometheusJsonResponse::error(err.status_code(), err.output_msg());
        }
    }
    .into_iter()
    .collect::<HashSet<_>>();
    metadata.retain(|metric, _| allowed_metric_names.contains(metric));
    if let Some(limit) = params.limit {
        metadata = metadata.into_iter().take(limit).collect();
    }

    PrometheusJsonResponse::success(PrometheusResponse::Metadata(metadata))
}

#[derive(Debug, Default, Serialize, Deserialize)]
pub struct InstantQuery {
    query: Option<String>,
    lookback: Option<String>,
    time: Option<String>,
    timeout: Option<String>,
    db: Option<String>,
    experimental_narthex: Option<bool>,
}

/// Helper macro which try to evaluate the expression and return its results.
/// If the evaluation fails, return a `PrometheusJsonResponse` early.
macro_rules! try_call_return_response {
    (@output_msg $handle: expr, $status_code: expr) => {
        match $handle {
            Ok(res) => res,
            Err(err) => {
                let msg = err.output_msg();
                return PrometheusJsonResponse::error($status_code, msg);
            }
        }
    };
    ($handle: expr, $status_code: expr) => {
        match $handle {
            Ok(res) => res,
            Err(err) => {
                let msg = err.to_string();
                return PrometheusJsonResponse::error($status_code, msg);
            }
        }
    };
    ($handle: expr) => {
        match $handle {
            Ok(res) => res,
            Err(err) => {
                return PrometheusJsonResponse::error(err.status_code(), err.output_msg());
            }
        }
    };
}

#[axum_macros::debug_handler]
#[tracing::instrument(
    skip_all,
    fields(protocol = "prometheus", request_type = "instant_query")
)]
pub async fn instant_query(
    user_provider: Option<Extension<UserProviderRef>>,
    State(handler): State<PrometheusHandlerRef>,
    Query(params): Query<InstantQuery>,
    Extension(mut query_ctx): Extension<QueryContext>,
    OptionalForm(form_params): OptionalForm<InstantQuery>,
) -> PrometheusJsonResponse {
    // Extract time from query string, or use current server time if not specified.
    let time = params
        .time
        .or(form_params.time)
        .unwrap_or_else(current_time_rfc3339);
    let prom_query = PromQuery {
        query: params.query.or(form_params.query).unwrap_or_default(),
        start: time.clone(),
        end: time,
        step: "1s".to_string(),
        lookback: lookback_or_default(params.lookback.or(form_params.lookback)),
        alias: None,
    };
    request_native_promql(
        &mut query_ctx,
        params
            .experimental_narthex
            .or(form_params.experimental_narthex),
    );

    // update catalog and schema in query context if necessary
    if let Err(error) = select_database(
        &mut query_ctx,
        first_non_empty(params.db.as_deref(), form_params.db.as_deref()),
        user_provider.as_ref().map(|Extension(provider)| provider),
    )
    .await
    {
        return PrometheusJsonResponse::error(error.status_code(), error.output_msg());
    }
    let query_ctx = Arc::new(query_ctx);
    let _timer = crate::metrics::METRIC_HTTP_PROMETHEUS_PROMQL_ELAPSED
        .with_label_values(&[query_ctx.get_db_string().as_str(), "instant_query"])
        .start_timer();
    let prom_query = try_call_return_response!(
        @output_msg ParsedPromQuery::parse(prom_query, &query_ctx),
        StatusCode::InvalidArguments
    );
    evaluate_promql_query(&handler, prom_query, query_ctx, QueryEndpoint::Instant).await
}

/// Applies `experimental_narthex` as the query's native PromQL option; native
/// PromQL is the engine that reads Narthex storage. The URL value overrides a
/// hint for the same option.
fn request_native_promql(query_ctx: &mut QueryContext, experimental_narthex: Option<bool>) {
    if let Some(enabled) = experimental_narthex {
        query_ctx.set_extension(NATIVE_PROMQL_EXTENSION_KEY, enabled.to_string());
    }
}

/// Executes a single instant query and returns response
async fn do_instant_query(
    handler: &PrometheusHandlerRef,
    prom_query: ParsedPromQuery,
    query_ctx: QueryContextRef,
) -> PrometheusJsonResponse {
    let (metric_name, result_type) = retrieve_metric_name_and_result_type(prom_query.expr());
    if let Some((timestamp, value)) = string_literal_sample(&prom_query) {
        // A planned query is checked and hooked by the executor, so the literal answer, which
        // reads the parsed expression instead, asks for the same checks itself.
        try_call_return_response!(
            handler
                .check_query_permission_parsed(std::slice::from_ref(&prom_query), &query_ctx)
                .await
        );
        try_call_return_response!(
            handler
                .pre_execute_unplanned(&prom_query, query_ctx.clone())
                .await
        );
        return PrometheusJsonResponse::success(PrometheusResponse::PromData(PromData {
            result_type: ValueType::String.to_string(),
            result: PromQueryResult::String(Some((timestamp, value.to_string()))),
        }));
    }
    // Create the collector here so one strong reference spans planning, execution and the response;
    // the planner and executor find it by query id through the registry.
    let collector = query_ctx.remote_query_id().map(promql_annotation_collector);
    let result = handler.do_query_parsed(prom_query, query_ctx).await;
    PrometheusJsonResponse::from_query_result(result, metric_name, result_type, collector).await
}

#[derive(Debug, Default, Serialize, Deserialize)]
pub struct RangeQuery {
    query: Option<String>,
    start: Option<String>,
    end: Option<String>,
    step: Option<String>,
    lookback: Option<String>,
    timeout: Option<String>,
    db: Option<String>,
    nocache: Option<String>,
    experimental_narthex: Option<bool>,
}

#[axum_macros::debug_handler]
#[tracing::instrument(
    skip_all,
    fields(protocol = "prometheus", request_type = "range_query")
)]
pub async fn range_query(
    user_provider: Option<Extension<UserProviderRef>>,
    State(handler): State<PrometheusHandlerRef>,
    Query(params): Query<RangeQuery>,
    Extension(mut query_ctx): Extension<QueryContext>,
    OptionalForm(form_params): OptionalForm<RangeQuery>,
) -> PrometheusJsonResponse {
    let prom_query = PromQuery {
        query: params.query.or(form_params.query).unwrap_or_default(),
        start: params.start.or(form_params.start).unwrap_or_default(),
        end: params.end.or(form_params.end).unwrap_or_default(),
        step: params.step.or(form_params.step).unwrap_or_default(),
        lookback: lookback_or_default(params.lookback.or(form_params.lookback)),
        alias: None,
    };

    if params
        .nocache
        .or(form_params.nocache)
        .as_deref()
        .is_some_and(|v| v == "1" || v.eq_ignore_ascii_case("true"))
    {
        query_ctx.set_extension(PROMQL_ROLLUP_CACHE_NOCACHE, "true");
    }
    request_native_promql(
        &mut query_ctx,
        params
            .experimental_narthex
            .or(form_params.experimental_narthex),
    );

    // update catalog and schema in query context if necessary
    if let Err(error) = select_database(
        &mut query_ctx,
        first_non_empty(params.db.as_deref(), form_params.db.as_deref()),
        user_provider.as_ref().map(|Extension(provider)| provider),
    )
    .await
    {
        return PrometheusJsonResponse::error(error.status_code(), error.output_msg());
    }
    let query_ctx = Arc::new(query_ctx);
    let _timer = crate::metrics::METRIC_HTTP_PROMETHEUS_PROMQL_ELAPSED
        .with_label_values(&[query_ctx.get_db_string().as_str(), "range_query"])
        .start_timer();
    let prom_query = try_call_return_response!(
        @output_msg ParsedPromQuery::parse(prom_query, &query_ctx),
        StatusCode::InvalidArguments
    );
    if let QueryStatement::Promql(eval_stmt, _) = prom_query.statement()
        && eval_stmt.end < eval_stmt.start
    {
        return PrometheusJsonResponse::error(
            StatusCode::InvalidArguments,
            "end timestamp must not be before start time",
        );
    }
    // Prometheus rejects a range-vector or string expression in a range query even when
    // start == end, which the planner cannot tell apart from an instant query.
    match prom_query.expr().value_type() {
        ValueType::Matrix => {
            let err = query::promql::error::RangeVectorInRangeQuerySnafu.build();
            return PrometheusJsonResponse::error(err.status_code(), err.output_msg());
        }
        ValueType::String => {
            return PrometheusJsonResponse::error(
                StatusCode::InvalidArguments,
                "invalid expression type \"string\" for range query, must be Scalar or instant Vector",
            );
        }
        _ => {}
    }

    evaluate_promql_query(&handler, prom_query, query_ctx, QueryEndpoint::Range).await
}

/// Executes a single range query and returns response
async fn do_range_query(
    handler: &PrometheusHandlerRef,
    prom_query: ParsedPromQuery,
    query_ctx: QueryContextRef,
) -> PrometheusJsonResponse {
    let (metric_name, _) = retrieve_metric_name_and_result_type(prom_query.expr());
    // Create the collector here so one strong reference spans planning, execution and the response;
    // the planner and executor find it by query id through the registry.
    let collector = query_ctx.remote_query_id().map(promql_annotation_collector);
    // Matrix serialization sorts samples and series, so execution order never
    // reaches the response.
    let result = handler
        .do_query_parsed(prom_query.with_unordered_output(), query_ctx)
        .await;
    PrometheusJsonResponse::from_query_result(result, metric_name, ValueType::Matrix, collector)
        .await
}

/// The endpoint a request arrived on; it fixes how one query is evaluated and
/// what the `resultType` of an answer holding no sample is.
#[derive(Clone, Copy)]
enum QueryEndpoint {
    Instant,
    Range,
}

impl QueryEndpoint {
    async fn evaluate(
        self,
        handler: &PrometheusHandlerRef,
        prom_query: ParsedPromQuery,
        query_ctx: QueryContextRef,
    ) -> PrometheusJsonResponse {
        match self {
            Self::Instant => do_instant_query(handler, prom_query, query_ctx).await,
            Self::Range => do_range_query(handler, prom_query, query_ctx).await,
        }
    }

    fn empty_result_type(self, expr: &PromqlExpr) -> String {
        match self {
            Self::Instant => expr.value_type().to_string(),
            Self::Range => ValueType::Matrix.to_string(),
        }
    }
}

/// Evaluates a parsed query on the route its planner serves. The fused-series
/// planner answers a non-bare statement as written; a statement the legacy
/// planner expands is evaluated once per discovered metric and those answers are
/// combined. A bare selector is expanded under either planner, because one
/// selector can discover metrics with different value fields and time units.
async fn evaluate_promql_query(
    handler: &PrometheusHandlerRef,
    prom_query: ParsedPromQuery,
    query_ctx: QueryContextRef,
    endpoint: QueryEndpoint,
) -> PrometheusJsonResponse {
    let discovery =
        try_call_return_response!(find_metric_name_not_equal_matchers(prom_query.expr()));
    let Some(discovery) = discovery else {
        return endpoint.evaluate(handler, prom_query, query_ctx).await;
    };
    debug!("Find metric name matchers: {:?}", discovery.name_matchers);

    try_call_return_response!(handler.check_query_permission(&[], &query_ctx).await);
    let (static_targets, unresolved_selectors) =
        try_call_return_response!(static_promql_targets(prom_query.expr(), &query_ctx));
    try_call_return_response!(
        handler
            .check_query_target_permission(static_targets, &query_ctx)
            .await
    );
    let fused_series_planner =
        try_call_return_response!(handler.uses_fused_series_planner(&query_ctx).await);
    if fused_series_planner && !is_bare_selector(prom_query.expr()) {
        return endpoint.evaluate(handler, prom_query, query_ctx).await;
    }

    if unresolved_selectors != 1 {
        try_call_return_response!(
            handler
                .check_query_target_permission(PermissionTableTargets::Unresolved, &query_ctx)
                .await
        );
        return endpoint.evaluate(handler, prom_query, query_ctx).await;
    }

    let schema = discovery
        .schema
        .unwrap_or_else(|| query_ctx.current_schema());
    let metric_names = try_call_return_response!(
        handler
            .query_metric_names(discovery.name_matchers, &schema, &query_ctx)
            .await
    );

    debug!("Find metric names: {:?}", metric_names);

    let prom_queries = expand_metric_name_queries(&prom_query, metric_names);
    try_call_return_response!(
        handler
            .check_query_permission_parsed(&prom_queries, &query_ctx)
            .await
    );

    if prom_queries.is_empty() {
        return PrometheusJsonResponse::success(PrometheusResponse::PromData(PromData {
            result_type: endpoint.empty_result_type(prom_query.expr()),
            ..Default::default()
        }));
    }

    let responses = join_all(prom_queries.into_iter().map(move |prom_query| {
        let query_ctx = query_ctx.clone();
        let handler = handler.clone();

        async move { endpoint.evaluate(&handler, prom_query, query_ctx).await }
    }))
    .await;

    // Safety: at least one response, checked above
    responses
        .into_iter()
        .reduce(|mut acc, resp| {
            acc.append_query_response(resp);
            acc
        })
        .unwrap()
}

#[derive(Debug, Default, Serialize)]
struct Matches(Vec<String>);

#[derive(Debug, Default, Serialize, Deserialize)]
pub struct LabelsQuery {
    start: Option<String>,
    end: Option<String>,
    lookback: Option<String>,
    #[serde(flatten)]
    matches: Matches,
    db: Option<String>,
    experimental_narthex: Option<bool>,
}

// Custom Deserialize method to support parsing repeated match[]
impl<'de> Deserialize<'de> for Matches {
    fn deserialize<D>(deserializer: D) -> std::result::Result<Matches, D::Error>
    where
        D: de::Deserializer<'de>,
    {
        struct MatchesVisitor;

        impl<'d> Visitor<'d> for MatchesVisitor {
            type Value = Vec<String>;

            fn expecting(&self, formatter: &mut std::fmt::Formatter) -> std::fmt::Result {
                formatter.write_str("a string")
            }

            fn visit_map<M>(self, mut access: M) -> std::result::Result<Self::Value, M::Error>
            where
                M: MapAccess<'d>,
            {
                let mut matches = Vec::new();
                while let Some((key, value)) = access.next_entry::<String, String>()? {
                    if key == "match[]" {
                        matches.push(value);
                    }
                }
                Ok(matches)
            }
        }
        Ok(Matches(deserializer.deserialize_map(MatchesVisitor)?))
    }
}

/// Handles schema errors, transforming a Result into an Option.
/// - If the input is `Ok(v)`, returns `Some(v)`
/// - If the input is `Err(err)` and the error status code is `TableNotFound` or
///   `TableColumnNotFound`, returns `None` (ignoring these specific errors)
/// - If the input is `Err(err)` with any other error code, directly returns a
///   `PrometheusJsonResponse::error`.
macro_rules! handle_schema_err {
    ($result:expr) => {
        match $result {
            Ok(v) => Some(v),
            Err(err) => {
                if err.status_code() == StatusCode::TableNotFound
                    || err.status_code() == StatusCode::TableColumnNotFound
                {
                    // Prometheus won't report error if querying nonexist label and metric
                    None
                } else {
                    return PrometheusJsonResponse::error(err.status_code(), err.output_msg());
                }
            }
        }
    };
}

#[axum_macros::debug_handler]
#[tracing::instrument(
    skip_all,
    fields(protocol = "prometheus", request_type = "labels_query")
)]
pub async fn labels_query(
    user_provider: Option<Extension<UserProviderRef>>,
    State(handler): State<PrometheusHandlerRef>,
    Query(params): Query<LabelsQuery>,
    Extension(mut query_ctx): Extension<QueryContext>,
    OptionalForm(form_params): OptionalForm<LabelsQuery>,
) -> PrometheusJsonResponse {
    if let Err(error) = select_database(
        &mut query_ctx,
        first_non_empty(params.db.as_deref(), form_params.db.as_deref()),
        user_provider.as_ref().map(|Extension(provider)| provider),
    )
    .await
    {
        return PrometheusJsonResponse::error(error.status_code(), error.output_msg());
    }
    let mut queries = params.matches.0;
    if queries.is_empty() {
        queries = form_params.matches.0;
    }
    // Only `match[]` reaches the query engine here; listing every tag column of
    // the schema reads the catalog, so it keeps the route its engine default names.
    if !queries.is_empty() {
        request_native_promql(
            &mut query_ctx,
            params
                .experimental_narthex
                .or(form_params.experimental_narthex),
        );
    }
    let query_ctx = Arc::new(query_ctx);

    let _timer = crate::metrics::METRIC_HTTP_PROMETHEUS_PROMQL_ELAPSED
        .with_label_values(&[query_ctx.get_db_string().as_str(), "labels_query"])
        .start_timer();

    let start_arg = params.start.or(form_params.start);
    let end_arg = params.end.or(form_params.end);
    let catalog = query_ctx.current_catalog();
    let schema = query_ctx.current_schema();

    // Fetch all columns if no query matcher is provided
    if queries.is_empty() {
        try_call_return_response!(handler.check_query_permission(&[], &query_ctx).await);
        let (mut labels, table_names) =
            match get_all_column_names(catalog, &schema, &handler.catalog_manager()).await {
                Ok(result) => result,
                Err(e) => return PrometheusJsonResponse::error(e.status_code(), e.output_msg()),
            };
        try_call_return_response!(
            handler
                .check_query_target_permission(
                    current_schema_metric_targets(&query_ctx, &table_names),
                    &query_ctx,
                )
                .await
        );
        let _ = labels.insert(METRIC_NAME.to_string());
        let mut labels_vec = labels.into_iter().collect::<Vec<_>>();
        labels_vec.sort_unstable();
        return PrometheusJsonResponse::success(PrometheusResponse::Labels(labels_vec));
    }

    let RoutedSelectors {
        old_queries,
        ordinary_selectors,
        exact_scans,
    } = try_call_return_response!(route_selector_queries(&handler, &query_ctx, queries).await);

    let prom_queries = if old_queries.is_empty() {
        Vec::new()
    } else {
        let start = start_arg.clone().unwrap_or_else(yesterday_rfc3339);
        let end = end_arg.clone().unwrap_or_else(current_time_rfc3339);
        let lookback = lookback_or_default(params.lookback.or(form_params.lookback));
        let prom_queries = old_queries
            .into_iter()
            .map(|query| PromQuery {
                query,
                start: start.clone(),
                end: end.clone(),
                step: DEFAULT_LOOKBACK_STRING.to_string(),
                lookback: lookback.clone(),
                alias: None,
            })
            .collect::<Vec<_>>();
        let prom_queries = try_call_return_response!(
            prom_queries
                .into_iter()
                .map(|query| ParsedPromQuery::parse(query, &query_ctx))
                .collect::<Result<Vec<_>>>()
        );
        try_call_return_response!(
            handler
                .check_query_permission_parsed(&prom_queries, &query_ctx)
                .await
        );
        prom_queries
    };

    let mut merge_map = HashMap::new();
    let mut sorted_labels: Vec<String> = Vec::new();
    if !prom_queries.is_empty() {
        // Fetch tag columns only from the tables checked above.
        let mut labels = match resolved_promql_targets(&prom_queries, &query_ctx) {
            Some(targets) => {
                match get_target_column_names(&targets, &handler.catalog_manager(), &query_ctx)
                    .await
                {
                    Ok(labels) => labels,
                    Err(e) => {
                        return PrometheusJsonResponse::error(e.status_code(), e.output_msg());
                    }
                }
            }
            None => {
                match get_all_column_names(catalog, &schema, &handler.catalog_manager()).await {
                    Ok((labels, _)) => labels,
                    Err(e) => {
                        return PrometheusJsonResponse::error(e.status_code(), e.output_msg());
                    }
                }
            }
        };
        let _ = labels.insert(METRIC_NAME.to_string());

        let mut fetched_labels = HashSet::new();
        let _ = fetched_labels.insert(METRIC_NAME.to_string());

        for prom_query in prom_queries {
            let result = handler.do_query_parsed(prom_query, query_ctx.clone()).await;
            handle_schema_err!(
                retrieve_labels_name_from_query_result(result, &mut fetched_labels, &mut merge_map)
                    .await
            );
        }

        // intersect `fetched_labels` with `labels` to filter out non-tag columns
        fetched_labels.retain(|l| labels.contains(l));
        sorted_labels = fetched_labels.into_iter().collect();
    }

    if !ordinary_selectors.is_empty() || !exact_scans.is_empty() {
        let start =
            try_call_return_response!(parse_optional_promql_timestamp(start_arg.as_deref()));
        let end = try_call_return_response!(parse_optional_promql_timestamp(end_arg.as_deref()));
        let results = try_call_return_response!(
            query_ordinary_selector_rows(
                &handler,
                &query_ctx,
                &ordinary_selectors,
                exact_scans,
                start,
                end,
            )
            .await
        );
        let mut new_labels = HashSet::new();
        for (_, rows) in results {
            if rows.is_empty() {
                continue;
            }
            let _ = new_labels.insert(METRIC_NAME_LABEL.to_string());
            for row in rows {
                new_labels.extend(row.into_keys());
            }
        }
        sorted_labels.extend(new_labels);
    }

    sorted_labels.sort_unstable();
    sorted_labels.dedup();
    let merge_map = merge_map
        .into_iter()
        .map(|(k, v)| (k, Value::from(v)))
        .collect();
    let mut resp = PrometheusJsonResponse::success(PrometheusResponse::Labels(sorted_labels));
    resp.resp_metrics = merge_map;
    resp
}

/// Get all tag column name of the given schema
async fn get_all_column_names(
    catalog: &str,
    schema: &str,
    manager: &CatalogManagerRef,
) -> std::result::Result<(HashSet<String>, Vec<String>), catalog::error::Error> {
    let mut labels = HashSet::new();
    let mut table_names = Vec::new();
    let mut tables = manager.tables(catalog, schema, None);
    while let Some(table) = tables.try_next().await? {
        if is_internal_metric_table(&table) {
            continue;
        }
        table_names.push(table.table_info().name.clone());
        extend_tag_column_names(&mut labels, &table);
    }

    Ok((labels, table_names))
}

async fn get_target_column_names(
    targets: &[PermissionTableTarget],
    manager: &CatalogManagerRef,
    query_ctx: &QueryContext,
) -> std::result::Result<HashSet<String>, catalog::error::Error> {
    let mut labels = HashSet::new();
    for target in targets {
        if let Some(table) = manager
            .table(
                &target.catalog,
                &target.schema,
                &target.table,
                Some(query_ctx),
            )
            .await?
            && !is_internal_metric_table(&table)
        {
            extend_tag_column_names(&mut labels, &table);
        }
    }
    Ok(labels)
}

fn extend_tag_column_names(labels: &mut HashSet<String>, table: &TableRef) {
    labels.extend(table.primary_key_columns().filter_map(|column| {
        (column.name != DATA_SCHEMA_TABLE_ID_COLUMN_NAME
            && column.name != DATA_SCHEMA_TSID_COLUMN_NAME)
            .then_some(column.name)
    }));
}

async fn retrieve_series_from_query_result(
    result: Result<Output>,
    series: &mut Vec<HashMap<Column, String>>,
    query_ctx: &QueryContext,
    target: &PermissionTableTarget,
    manager: &CatalogManagerRef,
    metrics: &mut HashMap<String, u64>,
) -> Result<()> {
    let result = result?;

    // fetch tag list
    let table = manager
        .table(
            &target.catalog,
            &target.schema,
            &target.table,
            Some(query_ctx),
        )
        .await?
        .with_context(|| TableNotFoundSnafu {
            catalog: &target.catalog,
            schema: &target.schema,
            table: &target.table,
        })?;
    let tag_columns = table
        .primary_key_columns()
        .map(|c| c.name)
        .collect::<HashSet<_>>();

    match result.data {
        OutputData::RecordBatches(batches) => {
            record_batches_to_series(batches, series, &target.table, &tag_columns)
        }
        OutputData::Stream(stream) => {
            let batches = RecordBatches::try_collect(stream)
                .await
                .context(CollectRecordbatchSnafu)?;
            record_batches_to_series(batches, series, &target.table, &tag_columns)
        }
        OutputData::AffectedRows(_) => Err(Error::UnexpectedResult {
            reason: "expected data result, but got affected rows".to_string(),
            location: Location::default(),
        }),
    }?;

    if let Some(ref plan) = result.meta.plan {
        collect_plan_metrics(plan, &mut [metrics]);
    }
    Ok(())
}

/// Retrieve labels name from query result
async fn retrieve_labels_name_from_query_result(
    result: Result<Output>,
    labels: &mut HashSet<String>,
    metrics: &mut HashMap<String, u64>,
) -> Result<()> {
    let result = result?;
    match result.data {
        OutputData::RecordBatches(batches) => record_batches_to_labels_name(batches, labels),
        OutputData::Stream(stream) => {
            let batches = RecordBatches::try_collect(stream)
                .await
                .context(CollectRecordbatchSnafu)?;
            record_batches_to_labels_name(batches, labels)
        }
        OutputData::AffectedRows(_) => UnexpectedResultSnafu {
            reason: "expected data result, but got affected rows".to_string(),
        }
        .fail(),
    }?;
    if let Some(ref plan) = result.meta.plan {
        collect_plan_metrics(plan, &mut [metrics]);
    }
    Ok(())
}

fn record_batches_to_series(
    batches: RecordBatches,
    series: &mut Vec<HashMap<Column, String>>,
    table_name: &str,
    tag_columns: &HashSet<String>,
) -> Result<()> {
    for batch in batches.iter() {
        // project record batch to only contains tag columns
        let projection = batch
            .schema
            .column_schemas()
            .iter()
            .enumerate()
            .filter_map(|(idx, col)| {
                if tag_columns.contains(&col.name) {
                    Some(idx)
                } else {
                    None
                }
            })
            .collect::<Vec<_>>();
        let batch = batch
            .try_project(&projection)
            .context(CollectRecordbatchSnafu)?;

        let mut writer = RowWriter::new(&batch.schema, table_name);
        writer.write(batch, series)?;
    }
    Ok(())
}

fn series_labels_with_metric(
    metric: &str,
    labels: BTreeMap<String, String>,
) -> HashMap<Column, String> {
    let mut series = labels
        .into_iter()
        .map(|(name, value)| (Column::from(name.as_str()), value))
        .collect::<HashMap<_, _>>();
    series.insert(Column::from(METRIC_NAME_LABEL), metric.to_string());
    series
}

fn deduplicate_series(series: &mut Vec<HashMap<Column, String>>) {
    let mut seen = HashSet::new();
    series.retain(|labels| {
        let mut key = labels
            .iter()
            .map(|(column, value)| (column.0.as_ref().clone(), value.clone()))
            .collect::<Vec<_>>();
        key.sort_unstable();
        seen.insert(key)
    });
}

/// Writer from a row in the record batch to a Prometheus time series:
///
/// `{__name__="<metric name>", <label name>="<label value>", ...}`
///
/// The metrics name is the table name; label names are the column names and
/// the label values are the corresponding row values (all are converted to strings).
struct RowWriter {
    /// The template that is to produce a Prometheus time series. It is pre-filled with metrics name
    /// and label names, waiting to be filled by row values afterward.
    template: HashMap<Column, Option<String>>,
    /// The current filling row.
    current: Option<HashMap<Column, Option<String>>>,
}

impl RowWriter {
    fn new(schema: &SchemaRef, table: &str) -> Self {
        let mut template = schema
            .column_schemas()
            .iter()
            .map(|x| (x.name.as_str().into(), None))
            .collect::<HashMap<Column, Option<String>>>();
        template.insert("__name__".into(), Some(table.to_string()));
        Self {
            template,
            current: None,
        }
    }

    fn insert(&mut self, column: ColumnRef, value: impl ToString) {
        let current = self.current.get_or_insert_with(|| self.template.clone());
        match current.get_mut(&column as &dyn AsColumnRef) {
            Some(x) => {
                let _ = x.insert(value.to_string());
            }
            None => {
                let _ = current.insert(column.0.into(), Some(value.to_string()));
            }
        }
    }

    fn insert_bytes(&mut self, column_schema: &ColumnSchema, bytes: &[u8]) -> Result<()> {
        let column_name = column_schema.name.as_str().into();

        if column_schema.data_type.is_json() {
            let s = jsonb_to_string(bytes).context(ConvertScalarValueSnafu)?;
            self.insert(column_name, s);
        } else {
            let hex = bytes
                .iter()
                .map(|b| format!("{b:02x}"))
                .collect::<Vec<String>>()
                .join("");
            self.insert(column_name, hex);
        }
        Ok(())
    }

    fn finish(&mut self) -> HashMap<Column, String> {
        // A row whose tags are all NULL never fills `current`, but it is still a series.
        let current = self.current.take().unwrap_or_else(|| self.template.clone());
        current
            .into_iter()
            .filter_map(|(k, v)| v.map(|v| (k, v)))
            .collect()
    }

    fn write(
        &mut self,
        record_batch: RecordBatch,
        series: &mut Vec<HashMap<Column, String>>,
    ) -> Result<()> {
        let schema = record_batch.schema.clone();
        let record_batch = record_batch.into_df_record_batch();
        for i in 0..record_batch.num_rows() {
            for (j, array) in record_batch.columns().iter().enumerate() {
                let column = schema.column_name_by_index(j).into();

                // Prometheus has no NULL label value: an absent tag is an absent label.
                if array.is_null(i) {
                    continue;
                }

                match array.data_type() {
                    DataType::Null => {}
                    DataType::Boolean => {
                        let array = array.as_boolean();
                        let v = array.value(i);
                        self.insert(column, v);
                    }
                    DataType::UInt8 => {
                        let array = array.as_primitive::<UInt8Type>();
                        let v = array.value(i);
                        self.insert(column, v);
                    }
                    DataType::UInt16 => {
                        let array = array.as_primitive::<UInt16Type>();
                        let v = array.value(i);
                        self.insert(column, v);
                    }
                    DataType::UInt32 => {
                        let array = array.as_primitive::<UInt32Type>();
                        let v = array.value(i);
                        self.insert(column, v);
                    }
                    DataType::UInt64 => {
                        let array = array.as_primitive::<UInt64Type>();
                        let v = array.value(i);
                        self.insert(column, v);
                    }
                    DataType::Int8 => {
                        let array = array.as_primitive::<Int8Type>();
                        let v = array.value(i);
                        self.insert(column, v);
                    }
                    DataType::Int16 => {
                        let array = array.as_primitive::<Int16Type>();
                        let v = array.value(i);
                        self.insert(column, v);
                    }
                    DataType::Int32 => {
                        let array = array.as_primitive::<Int32Type>();
                        let v = array.value(i);
                        self.insert(column, v);
                    }
                    DataType::Int64 => {
                        let array = array.as_primitive::<Int64Type>();
                        let v = array.value(i);
                        self.insert(column, v);
                    }
                    DataType::Float32 => {
                        let array = array.as_primitive::<Float32Type>();
                        let v = array.value(i);
                        self.insert(column, v);
                    }
                    DataType::Float64 => {
                        let array = array.as_primitive::<Float64Type>();
                        let v = array.value(i);
                        self.insert(column, v);
                    }
                    DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => {
                        let v = datatypes::arrow_array::string_array_value(array, i);
                        self.insert(column, v);
                    }
                    DataType::Binary | DataType::LargeBinary | DataType::BinaryView => {
                        let v = datatypes::arrow_array::binary_array_value(array, i);
                        let column_schema = &schema.column_schemas()[j];
                        self.insert_bytes(column_schema, v)?;
                    }
                    DataType::Date32 => {
                        let array = array.as_primitive::<Date32Type>();
                        let v = Date::new(array.value(i));
                        self.insert(column, v);
                    }
                    DataType::Date64 => {
                        let array = array.as_primitive::<Date64Type>();
                        // `Date64` values are milliseconds representation of `Date32` values,
                        // according to its specification. So we convert the `Date64` value here to
                        // the `Date32` value to process them unified.
                        let v = Date::new((array.value(i) / 86_400_000) as i32);
                        self.insert(column, v);
                    }
                    DataType::Timestamp(_, _) => {
                        let v = datatypes::arrow_array::timestamp_array_value(array, i);
                        self.insert(column, v.to_iso8601_string());
                    }
                    DataType::Time32(_) | DataType::Time64(_) => {
                        let v = datatypes::arrow_array::time_array_value(array, i);
                        self.insert(column, v.to_iso8601_string());
                    }
                    DataType::Interval(interval_unit) => match interval_unit {
                        IntervalUnit::YearMonth => {
                            let array = array.as_primitive::<IntervalYearMonthType>();
                            let v: IntervalYearMonth = array.value(i).into();
                            self.insert(column, v.to_iso8601_string());
                        }
                        IntervalUnit::DayTime => {
                            let array = array.as_primitive::<IntervalDayTimeType>();
                            let v: IntervalDayTime = array.value(i).into();
                            self.insert(column, v.to_iso8601_string());
                        }
                        IntervalUnit::MonthDayNano => {
                            let array = array.as_primitive::<IntervalMonthDayNanoType>();
                            let v: IntervalMonthDayNano = array.value(i).into();
                            self.insert(column, v.to_iso8601_string());
                        }
                    },
                    DataType::Duration(_) => {
                        let d = datatypes::arrow_array::duration_array_value(array, i);
                        self.insert(column, d);
                    }
                    DataType::List(_) => {
                        let v = ScalarValue::try_from_array(array, i).context(DataFusionSnafu)?;
                        self.insert(column, v);
                    }
                    DataType::Struct(_) => {
                        let v = ScalarValue::try_from_array(array, i).context(DataFusionSnafu)?;
                        self.insert(column, v);
                    }
                    DataType::Decimal128(precision, scale) => {
                        let array = array.as_primitive::<Decimal128Type>();
                        let v = Decimal128::new(array.value(i), *precision, *scale);
                        self.insert(column, v);
                    }
                    _ => {
                        return NotSupportedSnafu {
                            feat: format!("convert {} to http value", array.data_type()),
                        }
                        .fail();
                    }
                }
            }

            series.push(self.finish())
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Copy, PartialEq)]
struct ColumnRef<'a>(&'a str);

impl<'a> From<&'a str> for ColumnRef<'a> {
    fn from(s: &'a str) -> Self {
        Self(s)
    }
}

trait AsColumnRef {
    fn as_ref(&self) -> ColumnRef<'_>;
}

impl AsColumnRef for Column {
    fn as_ref(&self) -> ColumnRef<'_> {
        self.0.as_str().into()
    }
}

impl AsColumnRef for ColumnRef<'_> {
    fn as_ref(&self) -> ColumnRef<'_> {
        *self
    }
}

impl<'a> PartialEq for dyn AsColumnRef + 'a {
    fn eq(&self, other: &Self) -> bool {
        self.as_ref() == other.as_ref()
    }
}

impl<'a> Eq for dyn AsColumnRef + 'a {}

impl<'a> Hash for dyn AsColumnRef + 'a {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.as_ref().0.hash(state);
    }
}

impl<'a> Borrow<dyn AsColumnRef + 'a> for Column {
    fn borrow(&self) -> &(dyn AsColumnRef + 'a) {
        self
    }
}

/// Retrieve labels name from record batches
fn record_batches_to_labels_name(
    batches: RecordBatches,
    labels: &mut HashSet<String>,
) -> Result<()> {
    let mut column_indices = Vec::new();
    let mut value_column_indices = Vec::new();
    for (i, column) in batches.schema().column_schemas().iter().enumerate() {
        if is_prometheus_value_column(&column.data_type) {
            value_column_indices.push(i);
        }
        column_indices.push(i);
    }

    if value_column_indices.is_empty() {
        return Err(Error::Internal {
            err_msg: "no value column found".to_string(),
        });
    }

    for batch in batches.iter() {
        let names = column_indices
            .iter()
            .map(|c| batches.schema().column_name_by_index(*c).to_string())
            .collect::<Vec<_>>();

        let value_columns = value_column_indices
            .iter()
            .map(|i| batch.column(*i))
            .collect::<Vec<_>>();

        for row_index in 0..batch.num_rows() {
            // if all value columns are null, skip this row
            if value_columns.iter().all(|c| c.is_null(row_index)) {
                continue;
            }

            // if a value is not null, record the tag name and return
            names.iter().for_each(|name| {
                let _ = labels.insert(name.clone());
            });
            return Ok(());
        }
    }
    Ok(())
}

fn is_prometheus_value_column(data_type: &ConcreteDataType) -> bool {
    matches!(data_type, ConcreteDataType::Float64(_)) || is_native_histogram_value_type(data_type)
}

pub(crate) fn retrieve_metric_name_and_result_type(
    promql_expr: &PromqlExpr,
) -> (Option<String>, ValueType) {
    let result_type = promql_expr.value_type();
    let metric_name = if result_type == ValueType::Scalar {
        None
    } else {
        promql_expr_to_metric_name(promql_expr)
    };
    (metric_name, result_type)
}

/// The `(timestamp, value)` a bare string literal evaluates to.
fn string_literal_sample(prom_query: &ParsedPromQuery) -> Option<(f64, &str)> {
    let QueryStatement::Promql(eval_stmt, _) = prom_query.statement() else {
        return None;
    };
    let PromqlExpr::StringLiteral(literal) = unparenthesized(&eval_stmt.expr) else {
        return None;
    };
    let millis = signed_millis_since_epoch(eval_stmt.start).ok()?;
    Some((millis as f64 / 1000.0, literal.val.as_str()))
}

fn unparenthesized(mut expr: &PromqlExpr) -> &PromqlExpr {
    while let PromqlExpr::Paren(paren) = expr {
        expr = paren.expr.as_ref();
    }
    expr
}

/// Whether `expr` is a bare vector or matrix selector once parentheses are stripped.
fn is_bare_selector(expr: &PromqlExpr) -> bool {
    matches!(
        unparenthesized(expr),
        PromqlExpr::VectorSelector(_) | PromqlExpr::MatrixSelector(_)
    )
}

fn current_schema_metric_targets(
    query_ctx: &QueryContext,
    metric_names: &[String],
) -> PermissionTableTargets {
    PermissionTableTargets::resolved(
        metric_names
            .iter()
            .map(|metric| {
                PermissionTableTarget::new(
                    query_ctx.current_catalog(),
                    query_ctx.current_schema(),
                    metric,
                )
            })
            .collect(),
    )
}

fn is_internal_metric_table(table: &TableRef) -> bool {
    let info = table.table_info();
    info.is_physical_table() || info.name == consts::METRICS_EXEMPLARS_TABLE
}

fn promql_expr_to_metric_name(expr: &PromqlExpr) -> Option<String> {
    let mut metric_names = HashSet::new();
    collect_metric_names(expr, &mut metric_names);

    // Return the metric name only if there's exactly one unique metric name
    if metric_names.len() == 1 {
        metric_names.into_iter().next()
    } else {
        None
    }
}

/// Whether the metric name survives a binary operation; see
/// [`binary_metric_name_side`] for the operand that supplies it.
///
/// Follows Prometheus' `shouldDropMetricName` and `resultMetric`: set operators
/// and comparisons keep the name, while arithmetic operators drop it. A
/// comparison also drops it when it returns a bool or is a one-to-one
/// `on(...)` match that does not keep `__name__` or an `ignoring(...)` match
/// that excludes it. Prometheus keeps only the `on(...)` labels or deletes the
/// `ignoring(...)` labels for one-to-one matches.
fn binary_keeps_metric_name(op: &TokenType, modifier: Option<&BinModifier>) -> bool {
    if op.is_set_operator() {
        return true;
    }

    if !op.is_comparison_operator() {
        return false;
    }

    let Some(m) = modifier else {
        return true;
    };

    if m.return_bool {
        return false;
    }

    if m.card == VectorMatchCardinality::OneToOne {
        match &m.matching {
            Some(LabelModifier::Include(labels))
                if !labels.labels.contains(&METRIC_NAME.to_string()) =>
            {
                return false;
            }
            Some(LabelModifier::Exclude(labels))
                if labels.labels.contains(&METRIC_NAME.to_string()) =>
            {
                return false;
            }
            _ => {}
        }
    }

    true
}

/// The operand whose labels supply the result metric name of a binary
/// operation.
///
/// Prometheus builds the result from the side whose labels it carries, i.e. the
/// "many" side of the match: `group_right` makes the right-hand operand that
/// side, and a scalar left-hand operand (for example `0.5 < a`) leaves the
/// vector on the right. Every other case takes the left-hand operand.
fn binary_metric_name_side<'a>(
    lhs: &'a PromqlExpr,
    rhs: &'a PromqlExpr,
    modifier: Option<&BinModifier>,
) -> &'a PromqlExpr {
    let group_right =
        modifier.is_some_and(|m| matches!(m.card, VectorMatchCardinality::OneToMany(_)));
    if group_right || matches!(lhs.value_type(), ValueType::Scalar) {
        rhs
    } else {
        lhs
    }
}

/// Recursively collect all metric names from a PromQL expression
fn collect_metric_names(expr: &PromqlExpr, metric_names: &mut HashSet<String>) {
    match expr {
        PromqlExpr::Aggregate(AggregateExpr {
            op, modifier, expr, ..
        }) => {
            if !matches!(
                op.id(),
                token::T_TOPK | token::T_BOTTOMK | token::T_LIMITK | token::T_LIMIT_RATIO
            ) && !matches!(
                modifier,
                Some(LabelModifier::Include(labels))
                    if labels.labels.contains(&METRIC_NAME.to_string())
            ) {
                metric_names.clear();
                return;
            }
            collect_metric_names(expr, metric_names)
        }
        PromqlExpr::Unary(UnaryExpr { .. }) => metric_names.clear(),
        PromqlExpr::Binary(BinaryExpr {
            lhs,
            op,
            rhs,
            modifier,
            ..
        }) => {
            if binary_keeps_metric_name(op, modifier.as_ref()) {
                let side = binary_metric_name_side(lhs, rhs, modifier.as_ref());
                collect_metric_names(side, metric_names)
            } else {
                metric_names.clear()
            }
        }
        PromqlExpr::Paren(ParenExpr { expr }) => collect_metric_names(expr, metric_names),
        PromqlExpr::Subquery(SubqueryExpr { expr, .. }) => collect_metric_names(expr, metric_names),
        PromqlExpr::VectorSelector(VectorSelector { name, matchers, .. }) => {
            if let Some(name) = name {
                metric_names.insert(name.clone());
            } else if let Some(matcher) = matchers
                .find_matchers(METRIC_NAME)
                .into_iter()
                .find(|matcher| matcher.op == MatchOp::Equal)
            {
                // A matcher that is not an equality selects several metrics, so the statement names
                // none of them: each series is named by the plan instead.
                metric_names.insert(matcher.value);
            }
        }
        PromqlExpr::MatrixSelector(MatrixSelector { vs, .. }) => {
            let VectorSelector { name, matchers, .. } = vs;
            if let Some(name) = name {
                metric_names.insert(name.clone());
            } else if let Some(matcher) = matchers
                .find_matchers(METRIC_NAME)
                .into_iter()
                .find(|matcher| matcher.op == MatchOp::Equal)
            {
                metric_names.insert(matcher.value);
            }
        }
        PromqlExpr::Call(Call { args, .. }) => {
            args.args
                .iter()
                .for_each(|e| collect_metric_names(e, metric_names));
        }
        PromqlExpr::NumberLiteral(_) | PromqlExpr::StringLiteral(_) | PromqlExpr::Extension(_) => {}
    }
}

fn find_metric_name_and_matchers<E, F>(expr: &PromqlExpr, f: F) -> Option<E>
where
    F: Fn(&Option<String>, &Matchers) -> Option<E> + Clone,
{
    match expr {
        PromqlExpr::Aggregate(AggregateExpr { expr, .. }) => find_metric_name_and_matchers(expr, f),
        PromqlExpr::Unary(UnaryExpr { expr }) => find_metric_name_and_matchers(expr, f),
        PromqlExpr::Binary(BinaryExpr { lhs, rhs, .. }) => {
            find_metric_name_and_matchers(lhs, f.clone()).or(find_metric_name_and_matchers(rhs, f))
        }
        PromqlExpr::Paren(ParenExpr { expr }) => find_metric_name_and_matchers(expr, f),
        PromqlExpr::Subquery(SubqueryExpr { expr, .. }) => find_metric_name_and_matchers(expr, f),
        PromqlExpr::NumberLiteral(_) => None,
        PromqlExpr::StringLiteral(_) => None,
        PromqlExpr::Extension(_) => None,
        PromqlExpr::VectorSelector(VectorSelector { name, matchers, .. }) => f(name, matchers),
        PromqlExpr::MatrixSelector(MatrixSelector { vs, .. }) => {
            let VectorSelector { name, matchers, .. } = vs;

            f(name, matchers)
        }
        PromqlExpr::Call(Call { args, .. }) => args
            .args
            .iter()
            .find_map(|e| find_metric_name_and_matchers(e, f.clone())),
    }
}

struct MetricNameDiscovery {
    name_matchers: Vec<Matcher>,
    schema: Option<String>,
}

/// Finds non-equality `__name__` matchers and their unambiguous schema.
fn find_metric_name_not_equal_matchers(expr: &PromqlExpr) -> Result<Option<MetricNameDiscovery>> {
    if find_metric_name_and_matchers(expr, |name, matchers| {
        (name.is_none() && !matchers.or_matchers.is_empty()).then_some(())
    })
    .is_some()
    {
        return Ok(None);
    }

    find_metric_name_and_matchers(expr, |name, matchers| {
        // Has name, ignore the matchers
        if name.is_some() {
            return None;
        }

        let name_matchers = matchers.find_matchers(METRIC_NAME);
        if name_matchers.len() != 1 || name_matchers[0].op == MatchOp::Equal {
            return None;
        }

        Some(
            resolve_schema_from_matchers(&matchers.matchers).map(|schema| MetricNameDiscovery {
                name_matchers,
                schema,
            }),
        )
    })
    .transpose()
}

fn expand_metric_name_queries(
    query: &ParsedPromQuery,
    metric_names: Vec<String>,
) -> Vec<ParsedPromQuery> {
    metric_names
        .into_iter()
        .map(|metric| {
            let mut query = query.clone();
            query.update_expr(|expr| update_metric_name_matcher(expr, &metric));
            query
        })
        .collect()
}

fn static_promql_targets(
    expr: &PromqlExpr,
    query_ctx: &QueryContextRef,
) -> Result<(PermissionTableTargets, usize)> {
    let mut targets = Vec::new();
    let mut unresolved_selectors = 0;
    collect_static_promql_targets(expr, query_ctx, &mut targets, &mut unresolved_selectors)?;
    Ok((
        PermissionTableTargets::resolved(targets),
        unresolved_selectors,
    ))
}

fn resolved_promql_targets(
    queries: &[ParsedPromQuery],
    query_ctx: &QueryContextRef,
) -> Option<Vec<PermissionTableTarget>> {
    let mut targets = Vec::new();
    for query in queries {
        let (PermissionTableTargets::Resolved(query_targets), unresolved_selectors) =
            static_promql_targets(query.expr(), query_ctx).ok()?
        else {
            return None;
        };
        if unresolved_selectors != 0 {
            return None;
        }
        for target in query_targets {
            if !targets.contains(&target) {
                targets.push(target);
            }
        }
    }
    Some(targets)
}

fn collect_static_promql_targets(
    expr: &PromqlExpr,
    query_ctx: &QueryContextRef,
    targets: &mut Vec<PermissionTableTarget>,
    unresolved_selectors: &mut usize,
) -> Result<()> {
    match expr {
        PromqlExpr::Aggregate(AggregateExpr { expr, .. })
        | PromqlExpr::Unary(UnaryExpr { expr })
        | PromqlExpr::Paren(ParenExpr { expr })
        | PromqlExpr::Subquery(SubqueryExpr { expr, .. }) => {
            collect_static_promql_targets(expr, query_ctx, targets, unresolved_selectors)?
        }
        PromqlExpr::Binary(BinaryExpr { lhs, rhs, .. }) => {
            collect_static_promql_targets(lhs, query_ctx, targets, unresolved_selectors)?;
            collect_static_promql_targets(rhs, query_ctx, targets, unresolved_selectors)?;
        }
        PromqlExpr::VectorSelector(selector) => {
            collect_static_vector_target(selector, query_ctx, targets, unresolved_selectors)?
        }
        PromqlExpr::MatrixSelector(MatrixSelector { vs, .. }) => {
            collect_static_vector_target(vs, query_ctx, targets, unresolved_selectors)?
        }
        PromqlExpr::Call(Call { args, .. }) => {
            for expr in &args.args {
                collect_static_promql_targets(expr, query_ctx, targets, unresolved_selectors)?;
            }
        }
        PromqlExpr::NumberLiteral(_) | PromqlExpr::StringLiteral(_) | PromqlExpr::Extension(_) => {}
    }
    Ok(())
}

fn collect_static_vector_target(
    selector: &VectorSelector,
    query_ctx: &QueryContextRef,
    targets: &mut Vec<PermissionTableTarget>,
    unresolved_selectors: &mut usize,
) -> Result<()> {
    if selector.name.is_none() && !selector.matchers.or_matchers.is_empty() {
        *unresolved_selectors += 1;
        return Ok(());
    }

    let metric = selector.name.clone().or_else(|| {
        let mut matchers = selector.matchers.find_matchers(METRIC_NAME);
        if matchers.len() == 1 && matchers[0].op == MatchOp::Equal {
            matchers.pop().map(|matcher| matcher.value)
        } else {
            None
        }
    });
    let Some(metric) = metric else {
        *unresolved_selectors += 1;
        return Ok(());
    };

    let schema = resolve_schema_from_matchers(&selector.matchers.matchers)?
        .unwrap_or_else(|| query_ctx.current_schema());
    targets.push(PermissionTableTarget::new(
        query_ctx.current_catalog(),
        schema,
        metric,
    ));
    Ok(())
}

/// Update the `__name__` matchers in expression into special value
/// Returns the updated expression.
fn update_metric_name_matcher(expr: &mut PromqlExpr, metric_name: &str) {
    match expr {
        PromqlExpr::Aggregate(AggregateExpr { expr, .. }) => {
            update_metric_name_matcher(expr, metric_name)
        }
        PromqlExpr::Unary(UnaryExpr { expr }) => update_metric_name_matcher(expr, metric_name),
        PromqlExpr::Binary(BinaryExpr { lhs, rhs, .. }) => {
            update_metric_name_matcher(lhs, metric_name);
            update_metric_name_matcher(rhs, metric_name);
        }
        PromqlExpr::Paren(ParenExpr { expr }) => update_metric_name_matcher(expr, metric_name),
        PromqlExpr::Subquery(SubqueryExpr { expr, .. }) => {
            update_metric_name_matcher(expr, metric_name)
        }
        PromqlExpr::VectorSelector(VectorSelector { name, matchers, .. }) => {
            if name.is_some() {
                return;
            }

            for m in &mut matchers.matchers {
                if m.name == METRIC_NAME && m.op != MatchOp::Equal {
                    m.op = MatchOp::Equal;
                    m.value = metric_name.to_string();
                }
            }
        }
        PromqlExpr::MatrixSelector(MatrixSelector { vs, .. }) => {
            let VectorSelector { name, matchers, .. } = vs;
            if name.is_some() {
                return;
            }

            for m in &mut matchers.matchers {
                if m.name == METRIC_NAME && m.op != MatchOp::Equal {
                    m.op = MatchOp::Equal;
                    m.value = metric_name.to_string();
                }
            }
        }
        PromqlExpr::Call(Call { args, .. }) => {
            args.args.iter_mut().for_each(|e| {
                update_metric_name_matcher(e, metric_name);
            });
        }
        PromqlExpr::NumberLiteral(_) | PromqlExpr::StringLiteral(_) | PromqlExpr::Extension(_) => {}
    }
}

#[derive(Debug, Default, Serialize, Deserialize)]
pub struct LabelValueQuery {
    start: Option<String>,
    end: Option<String>,
    lookback: Option<String>,
    #[serde(flatten)]
    matches: Matches,
    db: Option<String>,
    limit: Option<usize>,
}

#[axum_macros::debug_handler]
#[tracing::instrument(
    skip_all,
    fields(protocol = "prometheus", request_type = "label_values_query")
)]
pub async fn label_values_query(
    user_provider: Option<Extension<UserProviderRef>>,
    State(handler): State<PrometheusHandlerRef>,
    Path(label_name): Path<String>,
    Extension(mut query_ctx): Extension<QueryContext>,
    Query(params): Query<LabelValueQuery>,
) -> PrometheusJsonResponse {
    if let Err(error) = select_database(
        &mut query_ctx,
        params.db.as_deref(),
        user_provider.as_ref().map(|Extension(provider)| provider),
    )
    .await
    {
        return PrometheusJsonResponse::error(error.status_code(), error.output_msg());
    }
    let query_ctx = Arc::new(query_ctx);

    let _timer = crate::metrics::METRIC_HTTP_PROMETHEUS_PROMQL_ELAPSED
        .with_label_values(&[query_ctx.get_db_string().as_str(), "label_values_query"])
        .start_timer();

    let matches = params.matches.0;
    if label_name == METRIC_NAME_LABEL {
        try_call_return_response!(handler.check_query_permission(&[], &query_ctx).await);
        let exact_metric_names = matches
            .iter()
            .filter_map(|selector| retrieve_exact_metric_name_from_promql(selector))
            .collect::<Vec<_>>();
        try_call_return_response!(
            handler
                .check_query_target_permission(
                    current_schema_metric_targets(&query_ctx, &exact_metric_names),
                    &query_ctx,
                )
                .await
        );
        let catalog_manager = handler.catalog_manager();

        // An empty `match[]` enumerates every metric; otherwise only the
        // selectors answerable from metadata go down that path.
        let enumerate_all = matches.is_empty();
        let (metadata_selectors, label_selectors) =
            try_call_return_response!(split_selectors_by_label_use(&matches));

        let mut table_names = if enumerate_all || !metadata_selectors.is_empty() {
            try_call_return_response!(
                retrieve_table_names(&query_ctx, catalog_manager, metadata_selectors).await
            )
        } else {
            Vec::new()
        };

        if !label_selectors.is_empty() {
            table_names.extend(try_call_return_response!(
                retrieve_table_names_by_labels(
                    &handler,
                    label_selectors,
                    params.start.as_deref(),
                    params.end.as_deref(),
                    &query_ctx,
                )
                .await
            ));
            table_names.sort_unstable();
            table_names.dedup();
        }

        table_names = try_call_return_response!(
            handler
                .filter_metadata_metric_names(
                    table_names,
                    query_ctx.current_schema().as_str(),
                    &query_ctx,
                )
                .await
        );

        truncate_results(&mut table_names, params.limit);
        return PrometheusJsonResponse::success(PrometheusResponse::LabelValues(table_names));
    } else if label_name == FIELD_NAME_LABEL {
        try_call_return_response!(handler.check_query_permission(&[], &query_ctx).await);
        let field_columns =
            handle_schema_err!(retrieve_field_names(&query_ctx, &handler, matches).await)
                .unwrap_or_default();
        let mut field_columns = field_columns.into_iter().collect::<Vec<_>>();
        field_columns.sort_unstable();
        truncate_results(&mut field_columns, params.limit);
        return PrometheusJsonResponse::success(PrometheusResponse::LabelValues(field_columns));
    } else if is_database_selection_label(&label_name) {
        try_call_return_response!(handler.check_query_permission(&[], &query_ctx).await);
        let mut schema_names =
            try_call_return_response!(retrieve_schema_names(&query_ctx, &handler, matches).await);
        truncate_results(&mut schema_names, params.limit);
        return PrometheusJsonResponse::success(PrometheusResponse::LabelValues(schema_names));
    }

    let groups = if matches.is_empty() {
        vec![LabelValueSelectorGroup::default()]
    } else {
        let mut groups = Vec::new();
        for selector in &matches {
            groups.extend(try_call_return_response!(
                parse_label_value_selector_groups(selector)
            ));
        }
        groups
    };

    let start = try_call_return_response!(parse_optional_promql_timestamp(params.start.as_deref()));
    let end = try_call_return_response!(parse_optional_promql_timestamp(params.end.as_deref()));

    try_call_return_response!(handler.check_query_permission(&[], &query_ctx).await);

    let mut planned_groups = Vec::with_capacity(groups.len());
    let mut exact_targets = Vec::new();
    for group in groups {
        let schema = try_call_return_response!(resolve_schema_from_matchers(&group.matchers));
        let exact_metric = try_call_return_response!(exact_metric_name(&group.name_matchers));
        if let Some(metric) = &exact_metric {
            let target_schema = schema.clone().unwrap_or_else(|| query_ctx.current_schema());
            let target = PermissionTableTarget::new(
                query_ctx.current_catalog(),
                target_schema.as_str(),
                metric.as_str(),
            );
            if !exact_targets.contains(&target) {
                exact_targets.push(target);
            }
        }
        planned_groups.push((group, schema, exact_metric));
    }
    if !exact_targets.is_empty() {
        try_call_return_response!(
            handler
                .check_query_target_permission(
                    PermissionTableTargets::resolved(exact_targets),
                    &query_ctx,
                )
                .await
        );
    }

    let mut label_values = HashSet::new();
    for (group, schema, exact_metric) in planned_groups {
        if let Some(metric) = exact_metric {
            if !metric_name_matches(&metric, &group.name_matchers) {
                continue;
            }
            let target_schema = schema.unwrap_or_else(|| query_ctx.current_schema());
            let target = PermissionTableTarget::new(
                query_ctx.current_catalog(),
                target_schema,
                metric.as_str(),
            );
            let metric = if try_call_return_response!(
                target_is_narthex(&handler, &query_ctx, &target).await
            ) {
                LabelValueMetric::Discovered(metric)
            } else {
                LabelValueMetric::Exact(metric)
            };
            if let Some(result) = handle_schema_err!(
                handler
                    .query_label_values(
                        metric,
                        label_name.clone(),
                        group.matchers,
                        start,
                        end,
                        &query_ctx,
                    )
                    .await
            ) {
                label_values.extend(result);
            }
            continue;
        }

        let schema = schema.unwrap_or_else(|| query_ctx.current_schema());
        let candidates = try_call_return_response!(
            readable_logical_metric_names(
                &query_ctx,
                &handler,
                &schema,
                std::slice::from_ref(&group.name_matchers),
            )
            .await
        );
        for metric in candidates {
            if let Some(result) = handle_schema_err!(
                handler
                    .query_label_values(
                        LabelValueMetric::Discovered(metric),
                        label_name.clone(),
                        group.matchers.clone(),
                        start,
                        end,
                        &query_ctx,
                    )
                    .await
            ) {
                label_values.extend(result);
            }
        }
    }

    let mut label_values: Vec<_> = label_values.into_iter().collect();
    label_values.sort_unstable();
    truncate_results(&mut label_values, params.limit);

    PrometheusJsonResponse::success(PrometheusResponse::LabelValues(label_values))
}

fn truncate_results(label_values: &mut Vec<String>, limit: Option<usize>) {
    if let Some(limit) = limit
        && limit > 0
        && label_values.len() >= limit
    {
        label_values.truncate(limit);
    }
}

#[derive(Debug, Clone, Default)]
struct LabelValueSelectorGroup {
    name_matchers: Vec<Matcher>,
    matchers: Vec<Matcher>,
}

/// Parses one `match[]` selector into its OR groups.
///
/// The endpoint only evaluates plain vector selectors: `__field__`, `offset`
/// and `@` change what a selector means and are rejected instead of dropped.
fn parse_label_value_selector_groups(query: &str) -> Result<Vec<LabelValueSelectorGroup>> {
    let expr = promql_parser::parser::parse(query)
        .map_err(|reason| InvalidQuerySnafu { reason }.build())?;
    let PromqlExpr::VectorSelector(selector) = expr else {
        return InvalidQuerySnafu {
            reason: "expected vector selector".to_string(),
        }
        .fail();
    };
    selector_groups(selector)
}

/// Splits a plain vector selector into its OR groups, rejecting selector
/// conditions the metadata path cannot evaluate.
fn selector_groups(selector: VectorSelector) -> Result<Vec<LabelValueSelectorGroup>> {
    ensure!(
        selector.offset.is_none(),
        InvalidQuerySnafu {
            reason: "offset modifier is not supported".to_string(),
        }
    );
    ensure!(
        selector.at.is_none(),
        InvalidQuerySnafu {
            reason: "@ modifier is not supported".to_string(),
        }
    );

    let name_matcher = selector
        .name
        .map(|name| Matcher::new(MatchOp::Equal, METRIC_NAME, &name));
    let Matchers {
        matchers,
        or_matchers,
    } = selector.matchers;
    ensure!(
        or_matchers.is_empty() || matchers.is_empty(),
        InvalidQuerySnafu {
            reason: "unsupported selector matcher shape".to_string(),
        }
    );
    let groups = if or_matchers.is_empty() {
        vec![matchers]
    } else {
        or_matchers
    };

    groups
        .into_iter()
        .map(|mut matchers| {
            if let Some(name_matcher) = &name_matcher {
                matchers.push(name_matcher.clone());
            }
            ensure!(
                !matchers
                    .iter()
                    .any(|matcher| matcher.name == FIELD_NAME_LABEL),
                InvalidQuerySnafu {
                    reason: "__field__ matcher is not supported".to_string(),
                }
            );
            ensure!(
                matchers.iter().any(|matcher| !matcher.is_match("")),
                InvalidQuerySnafu {
                    reason: "each selector group must contain at least one matcher that does not match the empty string".to_string(),
                }
            );
            let (name_matchers, matchers) = matchers
                .into_iter()
                .partition(|matcher| matcher.name == METRIC_NAME);
            Ok(LabelValueSelectorGroup {
                name_matchers,
                matchers,
            })
        })
        .collect()
}

/// Returns the exact metric named by any non-empty equality `__name__` matcher.
/// Conflicting equality values are rejected rather than silently choosing one.
fn exact_metric_name(name_matchers: &[Matcher]) -> Result<Option<String>> {
    let mut exact = None;
    for matcher in name_matchers {
        if matcher.op != MatchOp::Equal || matcher.value.is_empty() {
            continue;
        }
        if let Some(existing) = &exact
            && existing != &matcher.value
        {
            return InvalidQuerySnafu {
                reason: "conflicting metric name matchers".to_string(),
            }
            .fail();
        }
        exact = Some(matcher.value.clone());
    }
    Ok(exact)
}

fn parse_optional_promql_timestamp(timestamp: Option<&str>) -> Result<Option<SystemTime>> {
    timestamp
        .map(|timestamp| {
            QueryLanguageParser::parse_promql_timestamp(timestamp).with_context(|_| {
                ParseTimestampSnafu {
                    timestamp: timestamp.to_string(),
                }
            })
        })
        .transpose()
}

/// Resolves the authorized logical metric table names matching `name_matchers`
/// in `schema`.
///
/// `name_matchers` holds one `__name__` matcher list per selector alternative.
/// A selector matches when all matchers in any one of its lists are satisfied.
/// An empty list (or an empty inner list) matches every metric name. Candidates
/// are authorized by [`readable_metadata_tables`], then reduced to logical
/// metric tables so non-metric and internal tables are never scanned.
async fn readable_logical_metric_names(
    query_ctx: &QueryContextRef,
    handler: &PrometheusHandlerRef,
    schema: &str,
    name_matchers: &[Vec<Matcher>],
) -> Result<Vec<String>> {
    let tables = readable_metadata_tables(query_ctx, handler, schema, name_matchers).await?;
    let mut names = tables
        .into_iter()
        .filter(|table| {
            !is_internal_metric_table(table)
                && is_prometheus_metric_table(table.table_info().as_ref())
        })
        .map(|table| table.table_info().name.clone())
        .collect::<Vec<_>>();
    names.sort_unstable();
    names.dedup();
    Ok(names)
}

/// A simple exact-metric selector that can share a request's metadata scan.
struct ExactMetricSelector {
    query: String,
    schema: String,
    metric: String,
    matchers: Vec<Matcher>,
}

/// A simple selector naming its metric with one `__name__` regex.
struct RegexMetricSelector {
    selector: VectorSelector,
    schema: String,
    name_matcher: Matcher,
    matchers: Vec<Matcher>,
}

/// One `match[]` selector assigned to the path that answers it.
enum SelectorQuery {
    Ordinary(Vec<LabelValueSelectorGroup>),
    Exact(ExactMetricSelector),
    Regex(RegexMetricSelector),
    Promql(String),
}

fn classify_selector_query(query: String, query_ctx: &QueryContext) -> Result<SelectorQuery> {
    let Ok(expr) = promql_parser::parser::parse(&query) else {
        return Ok(SelectorQuery::Promql(query));
    };
    let PromqlExpr::VectorSelector(selector) = expr else {
        return Ok(SelectorQuery::Promql(query));
    };
    if selector.name.is_none() && selector.matchers.find_matchers(METRIC_NAME).is_empty() {
        return selector_groups(selector).map(SelectorQuery::Ordinary);
    }
    if let Some((schema, metric)) = exact_metric_selector(&selector, query_ctx) {
        let matchers = selector
            .matchers
            .matchers
            .into_iter()
            .filter(is_ordinary_label_matcher)
            .collect();
        return Ok(SelectorQuery::Exact(ExactMetricSelector {
            query,
            schema,
            metric,
            matchers,
        }));
    }
    if let Some(regex) = regex_metric_selector(selector, query_ctx) {
        return Ok(SelectorQuery::Regex(regex));
    }
    Ok(SelectorQuery::Promql(query))
}

/// Returns the target schema and `__name__` regex of a simple, unmodified
/// selector. Anything else stays on the PromQL path.
fn regex_metric_selector(
    selector: VectorSelector,
    query_ctx: &QueryContext,
) -> Option<RegexMetricSelector> {
    if selector.name.is_some()
        || selector.offset.is_some()
        || selector.at.is_some()
        || !selector.matchers.or_matchers.is_empty()
        || selector
            .matchers
            .matchers
            .iter()
            .any(|matcher| matcher.name == FIELD_NAME_LABEL)
    {
        return None;
    }
    let mut name_matchers = selector.matchers.find_matchers(METRIC_NAME);
    if name_matchers.len() != 1 {
        return None;
    }
    let name_matcher = name_matchers.pop()?;
    if !matches!(&name_matcher.op, MatchOp::Re(_)) || name_matcher.value.is_empty() {
        return None;
    }
    if !selector
        .matchers
        .matchers
        .iter()
        .any(|matcher| !matcher.is_match(""))
    {
        return None;
    }
    let schema = resolve_schema_from_matchers(&selector.matchers.matchers)
        .ok()?
        .unwrap_or_else(|| query_ctx.current_schema());
    let matchers = selector
        .matchers
        .matchers
        .iter()
        .filter(|matcher| is_ordinary_label_matcher(matcher))
        .cloned()
        .collect();
    Some(RegexMetricSelector {
        selector,
        schema,
        name_matcher,
        matchers,
    })
}

/// Returns the target schema and unique exact metric name of a simple,
/// unmodified selector. Anything a metadata scan would answer differently stays
/// on the PromQL path.
fn exact_metric_selector(
    selector: &VectorSelector,
    query_ctx: &QueryContext,
) -> Option<(String, String)> {
    if selector.offset.is_some()
        || selector.at.is_some()
        || !selector.matchers.or_matchers.is_empty()
        || selector
            .matchers
            .matchers
            .iter()
            .any(|matcher| matcher.name == FIELD_NAME_LABEL)
    {
        return None;
    }
    let metric = match &selector.name {
        Some(name) => {
            if name.is_empty() || !selector.matchers.find_matchers(METRIC_NAME).is_empty() {
                return None;
            }
            name.clone()
        }
        None => {
            let mut name_matchers = selector.matchers.find_matchers(METRIC_NAME);
            if name_matchers.len() != 1 {
                return None;
            }
            let matcher = name_matchers.pop()?;
            if matcher.op != MatchOp::Equal || matcher.value.is_empty() {
                return None;
            }
            matcher.value.clone()
        }
    };
    let schema = resolve_schema_from_matchers(&selector.matchers.matchers)
        .ok()?
        .unwrap_or_else(|| query_ctx.current_schema());
    Some((schema, metric))
}

struct RoutedSelectors {
    old_queries: Vec<String>,
    ordinary_selectors: Vec<LabelValueSelectorGroup>,
    exact_scans: Vec<OrdinarySelectorScan>,
}

/// Whether `table` is a non-internal logical metric table.
fn is_logical_metric_table(table: &TableRef) -> bool {
    let info = table.table_info();
    info.meta.engine == METRIC_ENGINE_NAME
        && !is_internal_metric_table(table)
        && is_prometheus_metric_table(info.as_ref())
}

/// Whether the logical metric table `table` is stored by a Narthex physical
/// table in the same catalog and schema.
async fn is_narthex_logical_metric(
    handler: &PrometheusHandlerRef,
    query_ctx: &QueryContextRef,
    catalog: &str,
    schema: &str,
    table: &TableRef,
) -> Result<bool> {
    if !is_logical_metric_table(table) {
        return Ok(false);
    }
    let info = table.table_info();
    let Some(physical_name) = info
        .meta
        .options
        .extra_options
        .get(LOGICAL_TABLE_METADATA_KEY)
        .filter(|name| !name.is_empty())
    else {
        return Ok(false);
    };
    let Some(physical) = handler
        .catalog_manager()
        .table(catalog, schema, physical_name, Some(query_ctx))
        .await?
    else {
        return Ok(false);
    };
    let physical_info = physical.table_info();
    Ok(physical_info.meta.engine == METRIC_ENGINE_NAME
        && physical_info.is_physical_table()
        && physical_info
            .meta
            .options
            .extra_options
            .get(SST_FORMAT_KEY)
            .is_some_and(|format| format == "narthex"))
}

async fn target_is_narthex(
    handler: &PrometheusHandlerRef,
    query_ctx: &QueryContextRef,
    target: &PermissionTableTarget,
) -> Result<bool> {
    let Some(table) = handler
        .catalog_manager()
        .table(
            &target.catalog,
            &target.schema,
            &target.table,
            Some(query_ctx),
        )
        .await?
    else {
        return Ok(false);
    };
    is_narthex_logical_metric(handler, query_ctx, &target.catalog, &target.schema, &table).await
}

async fn route_regex_selector(
    handler: &PrometheusHandlerRef,
    query_ctx: &QueryContextRef,
    regex: RegexMetricSelector,
    routed: &mut RoutedSelectors,
) -> Result<()> {
    let name_matchers = vec![regex.name_matcher];
    let tables = readable_metadata_tables(
        query_ctx,
        handler,
        &regex.schema,
        std::slice::from_ref(&name_matchers),
    )
    .await?;
    for table in tables.iter().filter(|table| is_logical_metric_table(table)) {
        let name = table.table_info().name.clone();
        if is_narthex_logical_metric(
            handler,
            query_ctx,
            query_ctx.current_catalog(),
            &regex.schema,
            table,
        )
        .await?
        {
            routed.exact_scans.push(OrdinarySelectorScan {
                target: PermissionTableTarget::new(
                    query_ctx.current_catalog(),
                    regex.schema.as_str(),
                    name.as_str(),
                ),
                matchers: regex.matchers.clone(),
            });
        } else {
            // Replaying the regex would rediscover targets filtered out by authorization.
            let mut expr = PromqlExpr::VectorSelector(regex.selector.clone());
            update_metric_name_matcher(&mut expr, &name);
            routed.old_queries.push(expr.to_string());
        }
    }
    Ok(())
}

/// Splits `match[]` queries between the metadata scan path and the PromQL path.
///
/// Exact metric selectors join the scan path when the same request also carries
/// a nameless ordinary selector, or when their table is a Narthex logical
/// metric table. A simple `__name__` regex expands to its authorized targets:
/// Narthex tables are scanned, while any non-Narthex target keeps an exact
/// PromQL query. Explicit targets are authorized before any table is looked up.
async fn route_selector_queries(
    handler: &PrometheusHandlerRef,
    query_ctx: &QueryContextRef,
    queries: Vec<String>,
) -> Result<RoutedSelectors> {
    let mut classified = Vec::with_capacity(queries.len());
    let mut has_exact = false;
    let mut has_ordinary = false;
    let mut has_regex = false;
    for query in queries {
        let selector = classify_selector_query(query, query_ctx)?;
        has_exact |= matches!(selector, SelectorQuery::Exact(_));
        has_ordinary |= matches!(selector, SelectorQuery::Ordinary(_));
        has_regex |= matches!(selector, SelectorQuery::Regex(_));
        classified.push(selector);
    }

    let mixed = has_exact && has_ordinary;
    if has_exact || has_regex {
        handler.check_query_permission(&[], query_ctx).await?;
    }
    if has_exact {
        let mut targets = Vec::new();
        for selector in &classified {
            if let SelectorQuery::Exact(exact) = selector {
                let target = PermissionTableTarget::new(
                    query_ctx.current_catalog(),
                    exact.schema.as_str(),
                    exact.metric.as_str(),
                );
                if !targets.contains(&target) {
                    targets.push(target);
                }
            }
        }
        handler
            .check_query_target_permission(PermissionTableTargets::resolved(targets), query_ctx)
            .await?;
    }

    let mut routed = RoutedSelectors {
        old_queries: Vec::new(),
        ordinary_selectors: Vec::new(),
        exact_scans: Vec::new(),
    };
    for selector in classified {
        match selector {
            SelectorQuery::Ordinary(groups) => routed.ordinary_selectors.extend(groups),
            SelectorQuery::Exact(exact) => {
                let target = PermissionTableTarget::new(
                    query_ctx.current_catalog(),
                    exact.schema.as_str(),
                    exact.metric.as_str(),
                );
                let scan = if mixed {
                    handler
                        .catalog_manager()
                        .table(
                            query_ctx.current_catalog(),
                            &exact.schema,
                            &exact.metric,
                            Some(query_ctx),
                        )
                        .await?
                        .is_some_and(|table| {
                            !is_internal_metric_table(&table)
                                && is_prometheus_metric_table(table.table_info().as_ref())
                        })
                } else {
                    target_is_narthex(handler, query_ctx, &target).await?
                };
                if scan {
                    routed.exact_scans.push(OrdinarySelectorScan {
                        target,
                        matchers: exact.matchers,
                    });
                } else {
                    routed.old_queries.push(exact.query);
                }
            }
            SelectorQuery::Regex(regex) => {
                route_regex_selector(handler, query_ctx, regex, &mut routed).await?
            }
            SelectorQuery::Promql(query) => routed.old_queries.push(query),
        }
    }
    Ok(routed)
}

struct OrdinarySelectorScan {
    target: PermissionTableTarget,
    matchers: Vec<Matcher>,
}

/// Resolves the authorized logical metric tables and ordinary matchers an
/// ordinary selector scans, one schema at a time.
async fn ordinary_selector_scans(
    handler: &PrometheusHandlerRef,
    query_ctx: &QueryContextRef,
    selectors: &[LabelValueSelectorGroup],
) -> Result<Vec<OrdinarySelectorScan>> {
    let mut scans = Vec::new();
    for group in selectors {
        let schema = resolve_schema_from_matchers(&group.matchers)?
            .unwrap_or_else(|| query_ctx.current_schema());
        let matchers = group
            .matchers
            .iter()
            .filter(|matcher| is_ordinary_label_matcher(matcher))
            .cloned()
            .collect::<Vec<_>>();
        for name in readable_logical_metric_names(
            query_ctx,
            handler,
            &schema,
            std::slice::from_ref(&group.name_matchers),
        )
        .await?
        {
            scans.push(OrdinarySelectorScan {
                target: PermissionTableTarget::new(
                    query_ctx.current_catalog(),
                    schema.as_str(),
                    name.as_str(),
                ),
                matchers: matchers.clone(),
            });
        }
    }
    Ok(scans)
}

/// Authorizes and queries ordinary selectors, and queries the exact scans
/// `route_selector_queries` already authorized, through the per-table scan
/// handler. The operation privilege is checked before any candidate is
/// enumerated.
async fn query_ordinary_selector_rows(
    handler: &PrometheusHandlerRef,
    query_ctx: &QueryContextRef,
    selectors: &[LabelValueSelectorGroup],
    exact_scans: Vec<OrdinarySelectorScan>,
    start: Option<SystemTime>,
    end: Option<SystemTime>,
) -> Result<Vec<(PermissionTableTarget, Vec<BTreeMap<String, String>>)>> {
    handler.check_query_permission(&[], query_ctx).await?;
    let mut scans = ordinary_selector_scans(handler, query_ctx, selectors).await?;
    scans.extend(exact_scans);
    let mut results = Vec::with_capacity(scans.len());
    for scan in scans {
        let rows = handler
            .query_series_labels(scan.target.clone(), scan.matchers, start, end, query_ctx)
            .await?;
        results.push((scan.target, rows));
    }
    Ok(results)
}

/// Removes every `__name__` matcher from the selector and returns them, so the
/// rest can be planned as column predicates. A name given as `VectorSelector::name`
/// comes back as an equality matcher, making both spellings filter alike.
fn take_metric_name_matchers(selector: &mut VectorSelector) -> Vec<Matcher> {
    let mut taken = Vec::new();
    if let Some(name) = selector.name.take() {
        taken.push(Matcher::new(MatchOp::Equal, METRIC_NAME_LABEL, &name));
    }

    let (name_matchers, rest) = std::mem::take(&mut selector.matchers.matchers)
        .into_iter()
        .partition(|matcher| matcher.name == METRIC_NAME_LABEL);
    selector.matchers.matchers = rest;
    taken.extend(name_matchers);

    taken
}

/// Whether a metric name satisfies every `__name__` matcher of one selector.
///
/// Negated matchers are honoured here, unlike in [`retrieve_table_names`] where
/// they keep every table so the caller authorizes the full candidate set: the
/// names reaching this point are already narrowed by the data, so filtering them
/// can only remove names, never widen what a caller gets to see.
fn metric_name_matches(table_name: &str, matchers: &[Matcher]) -> bool {
    matchers.iter().all(|matcher| match &matcher.op {
        MatchOp::Equal => table_name == matcher.value,
        MatchOp::NotEqual => table_name != matcher.value,
        MatchOp::Re(re) => re.is_match(table_name),
        MatchOp::NotRe(re) => !re.is_match(table_name),
    })
}

/// Whether a matcher constrains an ordinary label. The others name the metric,
/// the database or the field, none of which is a column to scan.
fn is_ordinary_label_matcher(matcher: &Matcher) -> bool {
    matcher.name != METRIC_NAME_LABEL
        && matcher.name != FIELD_NAME_LABEL
        && !is_database_selection_label(&matcher.name)
}

/// Splits `match[]` selectors by whether they constrain an ordinary label. The
/// first group is answerable from table metadata; the second needs the data read
/// and is returned as parsed selectors.
///
/// `or` matchers stay in the metadata group, which ignores them, rather than
/// being silently dropped from a data scan that cannot express them.
fn split_selectors_by_label_use(matches: &[String]) -> Result<(Vec<String>, Vec<VectorSelector>)> {
    let mut metadata_only = Vec::new();
    let mut with_labels = Vec::new();

    for selector in matches {
        let expr = promql_parser::parser::parse(selector)
            .map_err(|reason| InvalidQuerySnafu { reason }.build())?;
        let PromqlExpr::VectorSelector(vector_selector) = expr else {
            return InvalidQuerySnafu {
                reason: "expected vector selector".to_string(),
            }
            .fail();
        };

        let constrains_labels = vector_selector.matchers.or_matchers.is_empty()
            && vector_selector
                .matchers
                .matchers
                .iter()
                .any(is_ordinary_label_matcher);
        if constrains_labels {
            with_labels.push(vector_selector);
        } else {
            metadata_only.push(selector.clone());
        }
    }

    Ok((metadata_only, with_labels))
}

/// Resolves selectors constraining ordinary labels into metric names: the data
/// answers the label matchers, then each selector's `__name__` matchers narrow
/// the names it found.
async fn retrieve_table_names_by_labels(
    handler: &PrometheusHandlerRef,
    selectors: Vec<VectorSelector>,
    start: Option<&str>,
    end: Option<&str>,
    query_ctx: &QueryContextRef,
) -> Result<Vec<String>> {
    let start_arg = start.map(str::to_string).unwrap_or_else(yesterday_rfc3339);
    let end_arg = end.map(str::to_string).unwrap_or_else(current_time_rfc3339);
    let start = QueryLanguageParser::parse_promql_timestamp(&start_arg).with_context(|_| {
        ParseTimestampSnafu {
            timestamp: start_arg.clone(),
        }
    })?;
    let end = QueryLanguageParser::parse_promql_timestamp(&end_arg).with_context(|_| {
        ParseTimestampSnafu {
            timestamp: end_arg.clone(),
        }
    })?;

    let schema = query_ctx.current_schema();
    let mut table_names = Vec::new();
    for mut selector in selectors {
        let name_matchers = take_metric_name_matchers(&mut selector);
        // The database and field matchers name no column, and the metadata path
        // ignores them too.
        let label_matchers = selector
            .matchers
            .matchers
            .into_iter()
            .filter(is_ordinary_label_matcher)
            .collect();
        let matched = handler
            .query_metric_names_by_labels(label_matchers, &schema, start, end, query_ctx)
            .await?;
        table_names.extend(
            matched
                .into_iter()
                .filter(|name| metric_name_matches(name, &name_matchers)),
        );
    }

    Ok(table_names)
}

async fn retrieve_table_names(
    query_ctx: &QueryContext,
    catalog_manager: CatalogManagerRef,
    matches: Vec<String>,
) -> Result<Vec<String>> {
    let catalog = query_ctx.current_catalog();
    let schema = query_ctx.current_schema();

    let mut tables_stream = catalog_manager.tables(catalog, &schema, Some(query_ctx));
    let mut table_names = Vec::new();

    let name_matchers = matches
        .iter()
        .map(|selector| {
            let expr = promql_parser::parser::parse(selector)
                .map_err(|reason| InvalidQuerySnafu { reason }.build())?;
            let PromqlExpr::VectorSelector(selector) = expr else {
                return InvalidQuerySnafu {
                    reason: "expected vector selector".to_string(),
                }
                .fail();
            };
            if !selector.matchers.or_matchers.is_empty() {
                return Ok(None);
            }
            if let Some(name) = selector.name {
                return Ok(Some(Matcher::new(MatchOp::Equal, METRIC_NAME_LABEL, &name)));
            }
            Ok(selector
                .matchers
                .matchers
                .into_iter()
                .find(|matcher| matcher.name == METRIC_NAME_LABEL))
        })
        .collect::<Result<Vec<_>>>()?;

    while let Some(table) = tables_stream.next().await {
        let table = table?;
        if !table
            .table_info()
            .meta
            .options
            .extra_options
            .contains_key(LOGICAL_TABLE_METADATA_KEY)
            || is_internal_metric_table(&table)
        {
            // skip non-prometheus (non-metricengine) tables for __name__ query
            continue;
        }

        let table_name = &table.table_info().name;

        if name_matchers.is_empty()
            || name_matchers.iter().any(|matcher| match matcher {
                None => true,
                Some(matcher) => match &matcher.op {
                    MatchOp::Equal => table_name == &matcher.value,
                    MatchOp::Re(reg) => reg.is_match(table_name),
                    // != and !~ are not supported, so include every table and
                    // let the caller authorize the complete candidate set.
                    _ => true,
                },
            })
        {
            table_names.push(table_name.clone());
        }
    }

    table_names.sort_unstable();
    Ok(table_names)
}

async fn retrieve_metric_metadata(
    query_ctx: &QueryContext,
    manager: CatalogManagerRef,
    params: &MetadataQuery,
) -> Result<BTreeMap<String, Vec<PromMetadata>>> {
    let mut metadata = BTreeMap::new();
    if params.limit == Some(0) {
        return Ok(metadata);
    }

    let catalog = query_ctx.current_catalog();
    let schema = query_ctx.current_schema();

    if let Some(metric) = &params.metric {
        let Some(table) = manager
            .table(catalog, &schema, metric, Some(query_ctx))
            .await?
        else {
            return Ok(metadata);
        };
        let table_info = table.table_info();
        if is_prometheus_metric_table(table_info.as_ref()) {
            metadata.insert(
                table_info.name.clone(),
                vec![prometheus_metadata_from_table(table_info.as_ref())],
            );
        }
        return Ok(metadata);
    }

    let mut tables_stream = manager.tables(catalog, &schema, Some(query_ctx));

    while let Some(table) = tables_stream.next().await {
        let table = table?;
        let table_info = table.table_info();
        if !is_prometheus_metric_table(table_info.as_ref()) {
            continue;
        }

        metadata.insert(
            table_info.name.clone(),
            vec![prometheus_metadata_from_table(table_info.as_ref())],
        );
    }

    Ok(metadata)
}

fn is_prometheus_metric_table(table_info: &TableInfo) -> bool {
    table_info
        .meta
        .options
        .extra_options
        .contains_key(LOGICAL_TABLE_METADATA_KEY)
}

fn prometheus_metadata_from_table(table_info: &TableInfo) -> PromMetadata {
    let options = &table_info.meta.options.extra_options;
    let metric_type = match options.get(SEMANTIC_METRIC_TYPE) {
        Some(metric_type)
            if options
                .get(SEMANTIC_METRIC_TEMPORALITY)
                .is_some_and(|temporality| {
                    matches!(
                        temporality.as_str(),
                        METRIC_TEMPORALITY_DELTA | SEMANTIC_VALUE_MIXED
                    )
                })
                && matches!(
                    metric_type.as_str(),
                    "counter" | "histogram" | "updown_counter"
                ) =>
        {
            "unknown".to_string()
        }
        Some(metric_type) => match metric_type.as_str() {
            "updown_counter" => "gauge".to_string(),
            "gauge_histogram" => "gaugehistogram".to_string(),
            "mixed" => "unknown".to_string(),
            metric_type => metric_type.to_string(),
        },
        None if table_has_native_histogram_value(table_info) => "histogram".to_string(),
        None => String::new(),
    };
    let unit = options
        .get(SEMANTIC_METRIC_UNIT)
        .map(|unit| ucum_to_openmetrics_unit(unit))
        .unwrap_or_default();

    PromMetadata {
        metric_type,
        unit,
        // TODO: Persist and return Prometheus help text and OTLP metric descriptions.
        help: String::new(),
    }
}

fn table_has_native_histogram_value(table_info: &TableInfo) -> bool {
    table_info
        .meta
        .schema
        .column_schemas()
        .iter()
        .any(|column| is_native_histogram_value_type(&column.data_type))
}

fn metadata_name_selectors(matches: &[String]) -> Result<Vec<Vec<Matcher>>> {
    matches
        .iter()
        .map(|query| {
            let expr = promql_parser::parser::parse(query)
                .map_err(|reason| InvalidQuerySnafu { reason }.build())?;
            let PromqlExpr::VectorSelector(mut selector) = expr else {
                return InvalidQuerySnafu {
                    reason: "expected vector selector".to_string(),
                }
                .fail();
            };
            ensure!(
                selector.matchers.or_matchers.is_empty(),
                InvalidQuerySnafu {
                    reason: "OR matchers are not supported in schema and field metadata queries"
                        .to_string(),
                }
            );
            Ok(take_metric_name_matchers(&mut selector))
        })
        .collect()
}

async fn readable_metadata_tables(
    query_ctx: &QueryContextRef,
    handler: &PrometheusHandlerRef,
    schema: &str,
    selectors: &[Vec<Matcher>],
) -> Result<Vec<TableRef>> {
    let manager = handler.catalog_manager();
    let exact_names = selectors
        .iter()
        .map(|matchers| {
            matchers
                .iter()
                .find(|matcher| matcher.op == MatchOp::Equal)
                .map(|matcher| &matcher.value)
        })
        .collect::<Option<HashSet<_>>>();
    let mut candidates = Vec::new();
    if let Some(names) = exact_names.filter(|names| !names.is_empty()) {
        for name in names {
            if let Some(table) = manager
                .table(query_ctx.current_catalog(), schema, name, Some(query_ctx))
                .await?
            {
                candidates.push(table);
            }
        }
    } else {
        let mut tables = manager.tables(query_ctx.current_catalog(), schema, Some(query_ctx));
        while let Some(table) = tables.next().await {
            candidates.push(table?);
        }
    }
    candidates.retain(|table| {
        !is_internal_metric_table(table)
            && (selectors.is_empty()
                || selectors
                    .iter()
                    .any(|matchers| metric_name_matches(&table.table_info().name, matchers)))
    });
    let names = candidates
        .iter()
        .map(|table| table.table_info().name.clone())
        .collect();
    let allowed: HashSet<_> = handler
        .filter_metadata_metric_names(names, schema, query_ctx)
        .await?
        .into_iter()
        .collect();
    candidates.retain(|table| allowed.contains(&table.table_info().name));
    Ok(candidates)
}

async fn retrieve_field_names(
    query_ctx: &QueryContextRef,
    handler: &PrometheusHandlerRef,
    matches: Vec<String>,
) -> Result<HashSet<String>> {
    let mut selectors = metadata_name_selectors(&matches)?;
    // Only an omitted match[] enumerates all fields; label-only selectors add no candidates.
    selectors.retain(|matchers| !matchers.is_empty());
    if !matches.is_empty() && selectors.is_empty() {
        return Ok(HashSet::new());
    }
    let tables =
        readable_metadata_tables(query_ctx, handler, &query_ctx.current_schema(), &selectors)
            .await?;
    Ok(tables
        .iter()
        .flat_map(|table| table.field_columns().map(|column| column.name))
        .collect())
}

async fn retrieve_schema_names(
    query_ctx: &QueryContextRef,
    handler: &PrometheusHandlerRef,
    matches: Vec<String>,
) -> Result<Vec<String>> {
    let selectors = metadata_name_selectors(&matches)?;
    let candidate_schemas = handler
        .catalog_manager()
        .schema_names(query_ctx.current_catalog(), Some(query_ctx))
        .await?;
    let candidate_schemas = handler
        .filter_metadata_schema_names(candidate_schemas, query_ctx)
        .await?;
    let mut schemas = Vec::new();
    for schema in candidate_schemas {
        if selectors.is_empty() {
            schemas.push(schema);
            continue;
        }
        let tables = readable_metadata_tables(query_ctx, handler, &schema, &selectors).await?;
        if selectors.iter().all(|matchers| {
            tables
                .iter()
                .any(|table| metric_name_matches(&table.table_info().name, matchers))
        }) {
            schemas.push(schema);
        }
    }
    schemas.sort_unstable();
    Ok(schemas)
}

fn retrieve_exact_metric_name_from_promql(query: &str) -> Option<String> {
    let PromqlExpr::VectorSelector(selector) = promql_parser::parser::parse(query).ok()? else {
        return None;
    };
    if let Some(name) = selector.name {
        return (!name.is_empty()).then_some(name);
    }

    let mut name_matchers = selector.matchers.find_matchers(METRIC_NAME);
    if name_matchers.len() != 1 {
        return None;
    }
    let matcher = name_matchers.pop()?;
    (matcher.op == MatchOp::Equal && !matcher.value.is_empty()).then_some(matcher.value)
}

#[derive(Debug, Default, Serialize, Deserialize)]
pub struct SeriesQuery {
    start: Option<String>,
    end: Option<String>,
    lookback: Option<String>,
    #[serde(flatten)]
    matches: Matches,
    db: Option<String>,
    experimental_narthex: Option<bool>,
}

#[axum_macros::debug_handler]
#[tracing::instrument(
    skip_all,
    fields(protocol = "prometheus", request_type = "series_query")
)]
pub async fn series_query(
    user_provider: Option<Extension<UserProviderRef>>,
    State(handler): State<PrometheusHandlerRef>,
    Query(params): Query<SeriesQuery>,
    Extension(mut query_ctx): Extension<QueryContext>,
    OptionalForm(form_params): OptionalForm<SeriesQuery>,
) -> PrometheusJsonResponse {
    let mut queries: Vec<String> = params.matches.0;
    if queries.is_empty() {
        queries = form_params.matches.0;
    }
    if queries.is_empty() {
        return PrometheusJsonResponse::error(
            StatusCode::Unsupported,
            "match[] parameter is required",
        );
    }
    let start_arg = params.start.or(form_params.start);
    let end_arg = params.end.or(form_params.end);
    let start = start_arg.clone().unwrap_or_else(yesterday_rfc3339);
    let end = end_arg.clone().unwrap_or_else(current_time_rfc3339);
    let lookback = lookback_or_default(params.lookback.or(form_params.lookback));

    // update catalog and schema in query context if necessary
    if let Err(error) = select_database(
        &mut query_ctx,
        first_non_empty(params.db.as_deref(), form_params.db.as_deref()),
        user_provider.as_ref().map(|Extension(provider)| provider),
    )
    .await
    {
        return PrometheusJsonResponse::error(error.status_code(), error.output_msg());
    }
    request_native_promql(
        &mut query_ctx,
        params
            .experimental_narthex
            .or(form_params.experimental_narthex),
    );
    let query_ctx = Arc::new(query_ctx);

    let _timer = crate::metrics::METRIC_HTTP_PROMETHEUS_PROMQL_ELAPSED
        .with_label_values(&[query_ctx.get_db_string().as_str(), "series_query"])
        .start_timer();

    let RoutedSelectors {
        old_queries,
        ordinary_selectors,
        exact_scans,
    } = try_call_return_response!(route_selector_queries(&handler, &query_ctx, queries).await);

    let mut series = Vec::new();
    let mut merge_map = HashMap::new();
    if !old_queries.is_empty() {
        let prom_queries = old_queries
            .into_iter()
            .map(|query| PromQuery {
                query,
                start: start.clone(),
                end: end.clone(),
                // TODO: find a better value for step
                step: DEFAULT_LOOKBACK_STRING.to_string(),
                lookback: lookback.clone(),
                alias: None,
            })
            .collect::<Vec<_>>();
        let mut expanded_queries = Vec::new();
        for prom_query in prom_queries {
            let prom_query = try_call_return_response!(
                @output_msg ParsedPromQuery::parse(prom_query, &query_ctx),
                StatusCode::InvalidArguments
            );
            let promql_expr = prom_query.expr();
            let Some(discovery) =
                try_call_return_response!(find_metric_name_not_equal_matchers(promql_expr))
            else {
                expanded_queries.push(prom_query);
                continue;
            };

            try_call_return_response!(handler.check_query_permission(&[], &query_ctx).await);
            let (static_targets, unresolved_selectors) =
                try_call_return_response!(static_promql_targets(promql_expr, &query_ctx));
            try_call_return_response!(
                handler
                    .check_query_target_permission(static_targets, &query_ctx)
                    .await
            );
            if unresolved_selectors != 1 {
                try_call_return_response!(
                    handler
                        .check_query_target_permission(
                            PermissionTableTargets::Unresolved,
                            &query_ctx
                        )
                        .await
                );
                expanded_queries.push(prom_query);
                continue;
            }

            let schema = discovery
                .schema
                .unwrap_or_else(|| query_ctx.current_schema());
            let metric_names = try_call_return_response!(
                handler
                    .query_metric_names(discovery.name_matchers, &schema, &query_ctx)
                    .await
            );
            expanded_queries.extend(expand_metric_name_queries(&prom_query, metric_names));
        }
        let prom_queries = expanded_queries;
        try_call_return_response!(
            handler
                .check_query_permission_parsed(&prom_queries, &query_ctx)
                .await
        );

        for prom_query in prom_queries {
            let Some(target) =
                resolved_promql_targets(std::slice::from_ref(&prom_query), &query_ctx).and_then(
                    |targets| match targets.as_slice() {
                        [target] => Some(target.clone()),
                        _ => None,
                    },
                )
            else {
                return PrometheusJsonResponse::error(
                    StatusCode::InvalidArguments,
                    "series selector must resolve exactly one metric table",
                );
            };
            let result = handler.do_query_parsed(prom_query, query_ctx.clone()).await;

            handle_schema_err!(
                retrieve_series_from_query_result(
                    result,
                    &mut series,
                    &query_ctx,
                    &target,
                    &handler.catalog_manager(),
                    &mut merge_map,
                )
                .await
            );
        }
    }

    if !ordinary_selectors.is_empty() || !exact_scans.is_empty() {
        let start =
            try_call_return_response!(parse_optional_promql_timestamp(start_arg.as_deref()));
        let end = try_call_return_response!(parse_optional_promql_timestamp(end_arg.as_deref()));
        let results = try_call_return_response!(
            query_ordinary_selector_rows(
                &handler,
                &query_ctx,
                &ordinary_selectors,
                exact_scans,
                start,
                end,
            )
            .await
        );
        for (target, rows) in results {
            for row in rows {
                series.push(series_labels_with_metric(&target.table, row));
            }
        }
    }
    deduplicate_series(&mut series);
    let merge_map = merge_map
        .into_iter()
        .map(|(k, v)| (k, Value::from(v)))
        .collect();
    let mut resp = PrometheusJsonResponse::success(PrometheusResponse::Series(series));
    resp.resp_metrics = merge_map;
    resp
}

#[derive(Debug, Default, Serialize, Deserialize)]
pub struct ParseQuery {
    query: Option<String>,
    db: Option<String>,
}

#[axum_macros::debug_handler]
#[tracing::instrument(
    skip_all,
    fields(protocol = "prometheus", request_type = "parse_query")
)]
pub async fn parse_query(
    State(_handler): State<PrometheusHandlerRef>,
    Query(params): Query<ParseQuery>,
    Extension(_query_ctx): Extension<QueryContext>,
    OptionalForm(form_params): OptionalForm<ParseQuery>,
) -> PrometheusJsonResponse {
    if let Some(query) = params.query.or(form_params.query) {
        let ast = try_call_return_response!(
            promql_parser::parser::parse(&query),
            StatusCode::InvalidArguments
        );
        PrometheusJsonResponse::success(PrometheusResponse::ParseResult(ast))
    } else {
        PrometheusJsonResponse::error(StatusCode::InvalidArguments, "query is required")
    }
}

#[cfg(test)]
mod tests {
    use std::collections::{HashMap, HashSet};
    use std::sync::{Arc, Mutex};

    use catalog::memory::MemoryCatalogManager;
    use catalog::{RegisterSchemaRequest, RegisterTableRequest};
    use common_catalog::consts::{DEFAULT_CATALOG_NAME, DEFAULT_SCHEMA_NAME};
    use common_query::native_histogram::{
        CounterResetHint, NativeHistogram, build_histogram_array, native_histogram_value_type,
    };
    use common_query::prelude::greptime_native_histogram;
    use datatypes::prelude::ConcreteDataType;
    use datatypes::schema::{ColumnSchema, Schema};
    use datatypes::vectors::{StringVector, StructVector};
    use itertools::Itertools;
    use promql_parser::parser::value::ValueType;
    use table::metadata::{TableInfoBuilder, TableMetaBuilder, TableType, TableVersion};
    use table::requests::{
        SEMANTIC_METRIC_TEMPORALITY, SEMANTIC_METRIC_TYPE, SEMANTIC_METRIC_UNIT, TableOptions,
    };
    use table::test_util::EmptyTable;
    use table::test_util::table_info::test_table_info;

    use super::*;
    use crate::prometheus_handler::PrometheusHandler;

    struct TestCase {
        name: &'static str,
        promql: &'static str,
        expected_metric: Option<&'static str>,
        expected_type: ValueType,
        should_error: bool,
    }

    struct TestPrometheusHandler {
        catalog_manager: CatalogManagerRef,
        /// Whether the query engine plans statements on the fused-series route.
        fused_series_planner: bool,
        deny_operation: bool,
        denied_table: Option<&'static str>,
        metric_names: Vec<String>,
        /// Names the label-matcher path resolves, kept apart from `metric_names`
        /// so a test can tell which path answered.
        label_metric_names: Vec<String>,
        label_lookups: Mutex<Vec<Vec<Matcher>>>,
        label_value_metrics: Mutex<Vec<LabelValueMetric>>,
        queries: Mutex<Vec<String>>,
        /// Each permission batch, with how many queries had executed when it was checked.
        permission_batches: Mutex<Vec<(Vec<String>, usize)>>,
        ordered_outputs: Mutex<Vec<bool>>,
        /// Whether each executed query asked the rollup cache to stay out of it.
        nocache: Mutex<Vec<bool>>,
        /// `host` values every executed query returns, one row each; `None` is a NULL tag.
        series_hosts: Vec<Option<&'static str>>,
    }

    #[async_trait::async_trait]
    impl PrometheusHandler for TestPrometheusHandler {
        async fn uses_fused_series_planner(&self, _: &QueryContextRef) -> Result<bool> {
            Ok(self.fused_series_planner)
        }

        async fn query_exemplars(
            &self,
            _: crate::exemplar::query::Query,
            ctx: QueryContextRef,
        ) -> Result<Vec<crate::exemplar::query::Series>> {
            if ctx.current_schema() == "analytics" {
                return Ok(Vec::new());
            }
            struct Scan<'a>(&'a Mutex<Vec<String>>);
            impl Drop for Scan<'_> {
                fn drop(&mut self) {
                    self.0.lock().unwrap().push("cancelled".into());
                }
            }
            let _scan = Scan(&self.queries);
            self.queries.lock().unwrap().push("started".into());
            futures::future::pending().await
        }

        async fn do_query(&self, _: &PromQuery, _: QueryContextRef) -> Result<Output> {
            unreachable!("HTTP handlers should execute the parsed query")
        }

        async fn do_query_parsed(
            &self,
            query: ParsedPromQuery,
            query_ctx: QueryContextRef,
        ) -> Result<Output> {
            self.ordered_outputs
                .lock()
                .unwrap()
                .push(query.requires_output_ordering());
            self.nocache
                .lock()
                .unwrap()
                .push(query_ctx.extension(PROMQL_ROLLUP_CACHE_NOCACHE).is_some());
            self.queries
                .lock()
                .unwrap()
                .push(query.query().query.clone());
            if self.series_hosts.is_empty() {
                return Ok(Output::new_with_record_batches(RecordBatches::empty()));
            }
            let schema = Arc::new(Schema::new(vec![ColumnSchema::new(
                "host",
                ConcreteDataType::string_datatype(),
                true,
            )]));
            let batch = RecordBatch::new(
                schema.clone(),
                vec![Arc::new(StringVector::from(self.series_hosts.clone())) as _],
            )
            .context(CollectRecordbatchSnafu)?;
            Ok(Output::new_with_record_batches(
                RecordBatches::try_new(schema, vec![batch]).context(CollectRecordbatchSnafu)?,
            ))
        }

        async fn check_query_permission(
            &self,
            queries: &[PromQuery],
            _: &QueryContextRef,
        ) -> Result<()> {
            let executed = self.queries.lock().unwrap().len();
            self.permission_batches.lock().unwrap().push((
                queries
                    .iter()
                    .map(|query| query.query.clone())
                    .collect::<Vec<_>>(),
                executed,
            ));
            if self.deny_operation {
                return auth::error::PermissionDeniedSnafu
                    .fail()
                    .context(crate::error::AuthSnafu);
            }
            Ok(())
        }

        async fn check_query_target_permission(
            &self,
            targets: PermissionTableTargets,
            _: &QueryContextRef,
        ) -> Result<()> {
            let denied = match targets {
                PermissionTableTargets::Unresolved => true,
                PermissionTableTargets::Resolved(targets) => self
                    .denied_table
                    .is_some_and(|denied| targets.iter().any(|target| target.table == denied)),
            };
            if denied {
                return auth::error::PermissionDeniedSnafu
                    .fail()
                    .context(crate::error::AuthSnafu);
            }
            Ok(())
        }

        async fn filter_metadata_metric_names(
            &self,
            metric_names: Vec<String>,
            _: &str,
            _: &QueryContextRef,
        ) -> Result<Vec<String>> {
            Ok(metric_names
                .into_iter()
                .filter(|metric| metric != "denied")
                .collect())
        }

        async fn filter_metadata_schema_names(
            &self,
            schema_names: Vec<String>,
            _: &QueryContextRef,
        ) -> Result<Vec<String>> {
            Ok(schema_names
                .into_iter()
                .filter(|schema| schema != "denied_schema")
                .collect())
        }

        async fn query_metric_names(
            &self,
            _: Vec<Matcher>,
            _: &str,
            _: &QueryContextRef,
        ) -> Result<Vec<String>> {
            Ok(self.metric_names.clone())
        }

        async fn query_metric_names_by_labels(
            &self,
            matchers: Vec<Matcher>,
            _: &str,
            _: std::time::SystemTime,
            _: std::time::SystemTime,
            _: &QueryContextRef,
        ) -> Result<Vec<String>> {
            self.label_lookups.lock().unwrap().push(matchers);
            Ok(self.label_metric_names.clone())
        }

        async fn query_label_values(
            &self,
            metric: LabelValueMetric,
            _: String,
            matchers: Vec<Matcher>,
            _: Option<SystemTime>,
            _: Option<SystemTime>,
            _: &QueryContextRef,
        ) -> Result<Vec<String>> {
            self.label_value_metrics
                .lock()
                .unwrap()
                .push(metric.clone());
            let metric = match metric {
                LabelValueMetric::Exact(metric) | LabelValueMetric::Discovered(metric) => metric,
            };
            self.queries.lock().unwrap().push(metric.clone());
            self.label_lookups.lock().unwrap().push(matchers);
            Ok(vec![metric])
        }

        async fn query_series_labels(
            &self,
            target: PermissionTableTarget,
            matchers: Vec<Matcher>,
            _: Option<SystemTime>,
            _: Option<SystemTime>,
            _: &QueryContextRef,
        ) -> Result<Vec<BTreeMap<String, String>>> {
            self.queries.lock().unwrap().push(target.table.clone());
            self.label_lookups.lock().unwrap().push(matchers);
            Ok(vec![BTreeMap::from([("host".to_string(), target.table)])])
        }

        fn catalog_manager(&self) -> CatalogManagerRef {
            self.catalog_manager.clone()
        }
    }

    impl TestPrometheusHandler {
        /// The permission batches that checked at least one query, with how many queries had
        /// executed when each was checked.
        fn query_permission_batches(&self) -> Vec<(Vec<String>, usize)> {
            self.permission_batches
                .lock()
                .unwrap()
                .iter()
                .filter(|(queries, _)| !queries.is_empty())
                .cloned()
                .collect()
        }
    }

    fn permission_denied_response() -> PrometheusJsonResponse {
        let result: auth::error::Result<()> = auth::error::PermissionDeniedSnafu.fail();
        try_call_return_response!(result);
        unreachable!()
    }

    fn invalid_promql_response() -> PrometheusJsonResponse {
        let result = ParsedPromQuery::parse(
            PromQuery {
                query: "up{".to_string(),
                ..Default::default()
            },
            &QueryContext::arc(),
        );
        try_call_return_response!(@output_msg result, StatusCode::InvalidArguments);
        unreachable!()
    }

    #[test]
    fn test_try_call_return_response_preserves_status() {
        use axum::response::IntoResponse;

        let response = permission_denied_response();
        assert_eq!(Some(StatusCode::PermissionDenied), response.status_code);
        assert_eq!(
            axum::http::StatusCode::FORBIDDEN,
            response.into_response().status()
        );
    }

    #[test]
    fn test_try_call_return_response_masks_internal_error() {
        fn internal_error_response() -> PrometheusJsonResponse {
            let result: crate::error::Result<()> = crate::error::InternalSnafu {
                err_msg: "kv backend detail",
            }
            .fail();
            try_call_return_response!(result);
            unreachable!()
        }

        let response = internal_error_response();
        assert_eq!(Some(StatusCode::Internal), response.status_code);
        let error = response.error.unwrap();
        assert!(!error.contains("kv backend detail"), "{error}");
    }

    #[test]
    fn test_try_call_return_response_preserves_error_source() {
        let response = invalid_promql_response();
        assert_eq!(Some(StatusCode::InvalidArguments), response.status_code);
        let error = response.error.unwrap();
        assert!(
            error.contains("unexpected end of input inside braces"),
            "{error}"
        );
    }

    #[tokio::test]
    async fn test_prometheus_endpoints_authorize_effective_database() {
        use axum::http::{Request, StatusCode as HttpStatusCode};
        use axum::response::IntoResponse;
        use tower::ServiceExt;

        for authorization in ["Basic cmVhZGVyOnB3ZA==", "Bearer test-token"] {
            for (path, form_db, encoded_db) in [
                ("/v1/prometheus/api/v1/query", false, false),
                ("/v1/prometheus/api/v1/query_range", false, false),
                ("/v1/prometheus/api/v1/metadata", false, false),
                ("/v1/prometheus/api/v1/labels", false, false),
                ("/v1/prometheus/api/v1/label/job/values", false, false),
                ("/v1/prometheus/api/v1/series", false, false),
                ("/v1/prometheus/api/v1/query_exemplars", false, false),
                ("/v1/prometheus/api/v1/query_exemplars", true, false),
                ("/v1/prometheus/api/v1/query", false, true),
            ] {
                let handler = Arc::new(TestPrometheusHandler {
                    fused_series_planner: false,
                    catalog_manager: MemoryCatalogManager::new(),
                    deny_operation: false,
                    denied_table: None,
                    metric_names: Vec::new(),
                    label_metric_names: Vec::new(),
                    label_lookups: Mutex::new(Vec::new()),
                    label_value_metrics: Mutex::new(Vec::new()),
                    queries: Mutex::new(Vec::new()),
                    permission_batches: Mutex::new(Vec::new()),
                    ordered_outputs: Mutex::new(Vec::new()),
                    nocache: Mutex::new(Vec::new()),
                    series_hosts: Vec::new(),
                });
                let app = axum::Router::new()
                    .route(
                        "/v1/prometheus/api/v1/query",
                        axum::routing::get(instant_query),
                    )
                    .route(
                        "/v1/prometheus/api/v1/query_range",
                        axum::routing::get(range_query),
                    )
                    .route(
                        "/v1/prometheus/api/v1/metadata",
                        axum::routing::get(metadata_query),
                    )
                    .route(
                        "/v1/prometheus/api/v1/labels",
                        axum::routing::get(labels_query),
                    )
                    .route(
                        "/v1/prometheus/api/v1/label/{name}/values",
                        axum::routing::get(label_values_query),
                    )
                    .route(
                        "/v1/prometheus/api/v1/series",
                        axum::routing::get(series_query),
                    )
                    .route(
                        "/v1/prometheus/api/v1/query_exemplars",
                        axum::routing::get(query_exemplars).post(query_exemplars),
                    )
                    .with_state(handler.clone() as PrometheusHandlerRef)
                    .layer(axum::middleware::from_fn_with_state(
                        crate::http::authorize::AuthState::new(Some(Arc::new(
                            crate::http::authorize::tests::ScopedUserProvider,
                        ))),
                        crate::http::authorize::check_http_auth,
                    ));
                let db = if encoded_db { "%64enied" } else { "denied" };
                let query = if form_db {
                    String::new()
                } else {
                    format!("&db={db}")
                };
                let mut request = Request::builder()
                    .method(if form_db { "POST" } else { "GET" })
                    .uri(format!(
                        "{path}?query=requests&start=0&end=1&step=1&match[]=requests{query}"
                    ))
                    .header("authorization", authorization)
                    .header("content-type", "application/x-www-form-urlencoded");
                if !encoded_db {
                    request = request.header("x-greptime-db-name", "public");
                }
                let body = if form_db { "db=denied" } else { "" };
                let response = tokio::time::timeout(
                    std::time::Duration::from_secs(5),
                    app.oneshot(request.body(axum::body::Body::from(body)).unwrap()),
                )
                .await
                .unwrap()
                .unwrap();
                assert_eq!(
                    HttpStatusCode::FORBIDDEN,
                    response.into_response().status(),
                    "{path}"
                );
                assert!(handler.queries.lock().unwrap().is_empty());
                assert!(handler.label_lookups.lock().unwrap().is_empty());
            }
        }
    }

    #[tokio::test]
    async fn test_prometheus_form_db_and_stateless_routes_for_analytics_only_user() {
        use axum::http::{Request, StatusCode as HttpStatusCode};
        use tower::ServiceExt;

        struct AnalyticsOnlyProvider;

        #[async_trait::async_trait]
        impl auth::UserProvider for AnalyticsOnlyProvider {
            fn name(&self) -> &str {
                "analytics-only"
            }

            async fn authenticate(
                &self,
                _: auth::Identity<'_>,
                _: auth::Password<'_>,
            ) -> auth::error::Result<auth::UserInfoRef> {
                Ok(auth::userinfo_by_name(Some("analyst".to_string())))
            }

            async fn authorize(
                &self,
                catalog: &str,
                schema: &str,
                user: &auth::UserInfoRef,
            ) -> auth::error::Result<()> {
                if catalog == "greptime" && schema == "analytics" {
                    Ok(())
                } else {
                    auth::error::AccessDeniedSnafu {
                        catalog: catalog.to_string(),
                        schema: schema.to_string(),
                        username: user.username().to_string(),
                    }
                    .fail()
                }
            }
        }

        let catalog_manager = MemoryCatalogManager::with_default_setup();
        catalog_manager
            .register_schema_sync(catalog::RegisterSchemaRequest {
                catalog: DEFAULT_CATALOG_NAME.to_string(),
                schema: "analytics".to_string(),
            })
            .unwrap();
        let handler = Arc::new(TestPrometheusHandler {
            fused_series_planner: false,
            catalog_manager,
            deny_operation: false,
            denied_table: None,
            metric_names: Vec::new(),
            label_metric_names: Vec::new(),
            label_lookups: Mutex::new(Vec::new()),
            label_value_metrics: Mutex::new(Vec::new()),
            queries: Mutex::new(Vec::new()),
            permission_batches: Mutex::new(Vec::new()),
            ordered_outputs: Mutex::new(Vec::new()),
            nocache: Mutex::new(Vec::new()),
            series_hosts: Vec::new(),
        });
        let server = crate::http::HttpServerBuilder::new(crate::http::HttpOptions::default())
            .with_prometheus_handler(handler.clone())
            .with_user_provider(Arc::new(AnalyticsOnlyProvider))
            .build();
        let app = server.build(server.make_app()).unwrap();

        // Stateless / metadata routes require AuthN only (401 without auth, 200 without public ACL).
        for (method, uri, body) in [
            ("GET", "/v1/prometheus/api/v1/status/buildinfo", ""),
            ("POST", "/v1/prometheus/api/v1/format_query", "query=up"),
            ("POST", "/v1/prometheus/api/v1/parse_query", "query=up"),
        ] {
            let unauth = app
                .clone()
                .oneshot(
                    Request::builder()
                        .method(method)
                        .uri(uri)
                        .header("content-type", "application/x-www-form-urlencoded")
                        .body(axum::body::Body::from(body))
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(HttpStatusCode::UNAUTHORIZED, unauth.status(), "{uri}");

            let authed = app
                .clone()
                .oneshot(
                    Request::builder()
                        .method(method)
                        .uri(uri)
                        .header("authorization", "Basic YW5hbHlzdDpwd2Q=")
                        .header("content-type", "application/x-www-form-urlencoded")
                        .body(axum::body::Body::from(body))
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(HttpStatusCode::OK, authed.status(), "{uri}");
        }

        // Form-only db=analytics (including with bare empty ?db=) succeeds for non-public user,
        // while omitted db defaults to public and returns 403.
        for (path, body) in [
            (
                "/v1/prometheus/api/v1/query",
                "query=requests&time=1&db=analytics",
            ),
            (
                "/v1/prometheus/api/v1/query?db=",
                "query=requests&time=1&db=analytics",
            ),
            (
                "/v1/prometheus/api/v1/query_range",
                "query=requests&start=0&end=1&step=1&db=analytics",
            ),
            ("/v1/prometheus/api/v1/labels", "start=0&end=1&db=analytics"),
            (
                "/v1/prometheus/api/v1/series",
                "match[]=requests&start=0&end=1&db=analytics",
            ),
            (
                "/v1/prometheus/api/v1/query_exemplars",
                "query=requests&start=0&end=1&db=analytics",
            ),
        ] {
            let ok_resp = app
                .clone()
                .oneshot(
                    Request::builder()
                        .method("POST")
                        .uri(path)
                        .header("authorization", "Basic YW5hbHlzdDpwd2Q=")
                        .header("content-type", "application/x-www-form-urlencoded")
                        .body(axum::body::Body::from(body))
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(HttpStatusCode::OK, ok_resp.status(), "{path}");
        }

        let denied_resp = app
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/v1/prometheus/api/v1/query")
                    .header("authorization", "Basic YW5hbHlzdDpwd2Q=")
                    .header("content-type", "application/x-www-form-urlencoded")
                    .body(axum::body::Body::from("query=requests&time=1"))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(HttpStatusCode::FORBIDDEN, denied_resp.status());
    }

    #[tokio::test]
    async fn test_exemplar_timeout_cancels_scan() {
        for explicit in [false, true] {
            let handler = Arc::new(TestPrometheusHandler {
                fused_series_planner: false,
                catalog_manager: MemoryCatalogManager::new(),
                deny_operation: false,
                denied_table: None,
                metric_names: Vec::new(),
                label_metric_names: Vec::new(),
                label_lookups: Mutex::new(Vec::new()),
                label_value_metrics: Mutex::new(Vec::new()),
                queries: Mutex::new(Vec::new()),
                permission_batches: Mutex::new(Vec::new()),
                ordered_outputs: Mutex::new(Vec::new()),
                nocache: Mutex::new(Vec::new()),
                series_hosts: Vec::new(),
            });
            let ctx = QueryContext::with(DEFAULT_CATALOG_NAME, DEFAULT_SCHEMA_NAME);
            if !explicit {
                ctx.set_query_timeout(std::time::Duration::from_millis(1));
            }
            let response = query_exemplars(
                None,
                State(handler.clone()),
                Query(ExemplarQuery {
                    query: Some("requests".into()),
                    start: Some("0".into()),
                    end: Some("1".into()),
                    timeout: explicit.then(|| "1ms".into()),
                    ..Default::default()
                }),
                Extension(ctx),
                OptionalForm(ExemplarQuery::default()),
            )
            .await;
            assert_eq!(response.status_code, Some(StatusCode::Cancelled));
            assert_eq!(*handler.queries.lock().unwrap(), ["started", "cancelled"]);
        }
    }

    #[tokio::test]
    async fn range_query_honors_nocache_from_the_url_and_from_the_post_form() {
        let handler = Arc::new(TestPrometheusHandler {
            fused_series_planner: false,
            catalog_manager: MemoryCatalogManager::new(),
            deny_operation: false,
            denied_table: None,
            metric_names: Vec::new(),
            label_metric_names: Vec::new(),
            label_lookups: Mutex::new(Vec::new()),
            label_value_metrics: Mutex::new(Vec::new()),
            queries: Mutex::new(Vec::new()),
            permission_batches: Mutex::new(Vec::new()),
            ordered_outputs: Mutex::new(Vec::new()),
            nocache: Mutex::new(Vec::new()),
            series_hosts: Vec::new(),
        });
        let state: PrometheusHandlerRef = handler.clone();

        // A client that fills the whole request as a form puts the flag in the body,
        // which is where every other field of such a request already comes from.
        for (url_nocache, form_nocache, expected) in [
            (None, Some("1"), true),
            (None, Some("true"), true),
            (None, None, false),
            (Some("1"), None, true),
            (Some("true"), None, true),
            // The URL wins over the body, exactly as it does for the other fields.
            (Some("0"), Some("1"), false),
        ] {
            range_query(
                None,
                State(state.clone()),
                Query(RangeQuery {
                    nocache: url_nocache.map(str::to_string),
                    ..Default::default()
                }),
                Extension(QueryContext::with(
                    DEFAULT_CATALOG_NAME,
                    DEFAULT_SCHEMA_NAME,
                )),
                OptionalForm(RangeQuery {
                    query: Some("sort(vector(1))".to_string()),
                    start: Some("0".to_string()),
                    end: Some("1".to_string()),
                    step: Some("1s".to_string()),
                    nocache: form_nocache.map(str::to_string),
                    ..Default::default()
                }),
            )
            .await;
            let recorded = *handler.nocache.lock().unwrap().last().unwrap();
            assert_eq!(
                expected, recorded,
                "url {url_nocache:?} against form {form_nocache:?}"
            );
        }
    }

    /// Minimal handler for the label metadata tests: records the native PromQL
    /// option each request hands to the permission check and to query execution.
    struct NarthexProbe {
        catalog_manager: CatalogManagerRef,
        /// Option seen by `check_query_permission`, once per request.
        checked: Mutex<Vec<Option<String>>>,
        /// Option seen by each executed query.
        executed: Mutex<Vec<Option<String>>>,
    }

    impl NarthexProbe {
        fn new(catalog_manager: CatalogManagerRef) -> Arc<Self> {
            Arc::new(Self {
                catalog_manager,
                checked: Mutex::new(Vec::new()),
                executed: Mutex::new(Vec::new()),
            })
        }
    }

    #[async_trait::async_trait]
    impl PrometheusHandler for NarthexProbe {
        async fn do_query(&self, _: &PromQuery, _: QueryContextRef) -> Result<Output> {
            unreachable!("HTTP handlers execute parsed queries")
        }

        async fn do_query_parsed(
            &self,
            _: ParsedPromQuery,
            query_ctx: QueryContextRef,
        ) -> Result<Output> {
            self.executed.lock().unwrap().push(
                query_ctx
                    .extension(NATIVE_PROMQL_EXTENSION_KEY)
                    .map(str::to_string),
            );
            let schema = Arc::new(Schema::new(vec![ColumnSchema::new(
                "value",
                ConcreteDataType::float64_datatype(),
                true,
            )]));
            Ok(Output::new_with_record_batches(
                RecordBatches::try_new(schema, Vec::new()).unwrap(),
            ))
        }

        async fn check_query_permission(
            &self,
            _: &[PromQuery],
            query_ctx: &QueryContextRef,
        ) -> Result<()> {
            self.checked.lock().unwrap().push(
                query_ctx
                    .extension(NATIVE_PROMQL_EXTENSION_KEY)
                    .map(str::to_string),
            );
            Ok(())
        }

        async fn check_query_target_permission(
            &self,
            _: PermissionTableTargets,
            _: &QueryContextRef,
        ) -> Result<()> {
            Ok(())
        }

        async fn filter_metadata_metric_names(
            &self,
            _: Vec<String>,
            _: &str,
            _: &QueryContextRef,
        ) -> Result<Vec<String>> {
            unreachable!()
        }

        async fn filter_metadata_schema_names(
            &self,
            _: Vec<String>,
            _: &QueryContextRef,
        ) -> Result<Vec<String>> {
            unreachable!()
        }

        async fn query_metric_names(
            &self,
            _: Vec<Matcher>,
            _: &str,
            _: &QueryContextRef,
        ) -> Result<Vec<String>> {
            unreachable!()
        }

        async fn query_metric_names_by_labels(
            &self,
            _: Vec<Matcher>,
            _: &str,
            _: std::time::SystemTime,
            _: std::time::SystemTime,
            _: &QueryContextRef,
        ) -> Result<Vec<String>> {
            unreachable!()
        }

        async fn query_label_values(
            &self,
            _: LabelValueMetric,
            _: String,
            _: Vec<Matcher>,
            _: Option<std::time::SystemTime>,
            _: Option<std::time::SystemTime>,
            _: &QueryContextRef,
        ) -> Result<Vec<String>> {
            unreachable!()
        }

        async fn query_series_labels(
            &self,
            _: PermissionTableTarget,
            _: Vec<Matcher>,
            _: Option<std::time::SystemTime>,
            _: Option<std::time::SystemTime>,
            _: &QueryContextRef,
        ) -> Result<Vec<BTreeMap<String, String>>> {
            unreachable!()
        }

        fn catalog_manager(&self) -> CatalogManagerRef {
            self.catalog_manager.clone()
        }
    }

    #[tokio::test]
    async fn metadata_queries_forward_experimental_narthex_to_their_queries() {
        let table_info = prometheus_metric_table_info(1024, "cpu_usage");
        let handler = NarthexProbe::new(MemoryCatalogManager::new_with_table(
            EmptyTable::from_table_info(&table_info),
        ));

        // The URL wins over the form and the form over the hint; when all are
        // absent the option stays unset.
        for (url, form, hint, expected) in [
            (Some(true), None, None, Some("true")),
            (None, Some(true), None, Some("true")),
            (Some(false), None, Some("true"), Some("false")),
            (Some(false), Some(true), None, Some("false")),
            (None, Some(false), Some("true"), Some("false")),
            (None, None, Some("true"), Some("true")),
            (None, None, None, None),
        ] {
            let query_ctx = || {
                let mut query_ctx = QueryContext::with(DEFAULT_CATALOG_NAME, DEFAULT_SCHEMA_NAME);
                if let Some(hint) = hint {
                    query_ctx.set_extension(NATIVE_PROMQL_EXTENSION_KEY, hint);
                }
                query_ctx
            };
            let case = format!("url {url:?}, form {form:?}, hint {hint:?}");

            let response = labels_query(
                None,
                State(handler.clone() as PrometheusHandlerRef),
                Query(LabelsQuery {
                    matches: Matches(vec!["cpu_usage".to_string()]),
                    experimental_narthex: url,
                    ..Default::default()
                }),
                Extension(query_ctx()),
                OptionalForm(LabelsQuery {
                    experimental_narthex: form,
                    ..Default::default()
                }),
            )
            .await;
            assert_eq!(
                None, response.status_code,
                "labels {case}: {:?}",
                response.error
            );
            assert_eq!(
                vec![expected.map(str::to_string)],
                *handler.executed.lock().unwrap(),
                "labels {case}"
            );

            handler.executed.lock().unwrap().clear();
            let response = series_query(
                None,
                State(handler.clone() as PrometheusHandlerRef),
                Query(SeriesQuery {
                    matches: Matches(vec!["cpu_usage".to_string()]),
                    experimental_narthex: url,
                    ..Default::default()
                }),
                Extension(query_ctx()),
                OptionalForm(SeriesQuery {
                    experimental_narthex: form,
                    ..Default::default()
                }),
            )
            .await;
            assert_eq!(
                None, response.status_code,
                "series {case}: {:?}",
                response.error
            );
            assert_eq!(
                vec![expected.map(str::to_string)],
                *handler.executed.lock().unwrap(),
                "series {case}"
            );
            handler.executed.lock().unwrap().clear();
        }
    }

    #[tokio::test]
    async fn labels_query_without_matchers_keeps_the_configured_route() {
        let handler = NarthexProbe::new(MemoryCatalogManager::with_default_setup());
        let mut query_ctx = QueryContext::with(DEFAULT_CATALOG_NAME, DEFAULT_SCHEMA_NAME);
        query_ctx.set_extension(NATIVE_PROMQL_EXTENSION_KEY, "true");

        // Only `match[]` reads the option, so an explicit `false` here keeps the
        // hint and enumerates labels without running a query.
        let response = labels_query(
            None,
            State(handler.clone() as PrometheusHandlerRef),
            Query(LabelsQuery {
                experimental_narthex: Some(false),
                ..Default::default()
            }),
            Extension(query_ctx),
            OptionalForm(LabelsQuery {
                experimental_narthex: Some(false),
                ..Default::default()
            }),
        )
        .await;

        assert_eq!(None, response.status_code, "{:?}", response.error);
        assert_eq!("success", response.status);
        assert!(handler.executed.lock().unwrap().is_empty());
        assert_eq!(
            vec![Some("true".to_string())],
            *handler.checked.lock().unwrap()
        );
    }

    #[tokio::test]
    async fn range_query_does_not_require_execution_output_ordering() {
        let handler = Arc::new(TestPrometheusHandler {
            fused_series_planner: false,
            catalog_manager: MemoryCatalogManager::new(),
            deny_operation: false,
            denied_table: None,
            metric_names: Vec::new(),
            label_metric_names: Vec::new(),
            label_lookups: Mutex::new(Vec::new()),
            label_value_metrics: Mutex::new(Vec::new()),
            queries: Mutex::new(Vec::new()),
            permission_batches: Mutex::new(Vec::new()),
            ordered_outputs: Mutex::new(Vec::new()),
            nocache: Mutex::new(Vec::new()),
            series_hosts: Vec::new(),
        });
        let state: PrometheusHandlerRef = handler.clone();
        instant_query(
            None,
            State(state.clone()),
            Query(InstantQuery {
                query: Some("sort(vector(1))".to_string()),
                time: Some("0".to_string()),
                ..Default::default()
            }),
            Extension(QueryContext::with(
                DEFAULT_CATALOG_NAME,
                DEFAULT_SCHEMA_NAME,
            )),
            OptionalForm(InstantQuery::default()),
        )
        .await;

        // Both a single-point and a multi-step range query take the same path.
        for end in ["0", "1"] {
            range_query(
                None,
                State(state.clone()),
                Query(RangeQuery {
                    query: Some("sort(vector(1))".to_string()),
                    start: Some("0".to_string()),
                    end: Some(end.to_string()),
                    step: Some("1s".to_string()),
                    ..Default::default()
                }),
                Extension(QueryContext::with(
                    DEFAULT_CATALOG_NAME,
                    DEFAULT_SCHEMA_NAME,
                )),
                OptionalForm(RangeQuery::default()),
            )
            .await;
        }

        // `sort()` stays observable for instant queries, but not for range queries.
        assert_eq!(
            *handler.ordered_outputs.lock().unwrap(),
            vec![true, false, false]
        );
    }

    #[tokio::test]
    async fn range_query_rejects_range_vector_with_equal_endpoints() {
        let handler = Arc::new(TestPrometheusHandler {
            fused_series_planner: false,
            catalog_manager: MemoryCatalogManager::new(),
            deny_operation: false,
            denied_table: None,
            metric_names: Vec::new(),
            label_metric_names: Vec::new(),
            label_lookups: Mutex::new(Vec::new()),
            label_value_metrics: Mutex::new(Vec::new()),
            queries: Mutex::new(Vec::new()),
            permission_batches: Mutex::new(Vec::new()),
            ordered_outputs: Mutex::new(Vec::new()),
            nocache: Mutex::new(Vec::new()),
            series_hosts: Vec::new(),
        });
        let response = range_query(
            None,
            State(handler.clone() as PrometheusHandlerRef),
            Query(RangeQuery {
                query: Some("vector(1)[5m:]".to_string()),
                start: Some("300".to_string()),
                end: Some("300".to_string()),
                step: Some("1".to_string()),
                ..Default::default()
            }),
            Extension(QueryContext::with(
                DEFAULT_CATALOG_NAME,
                DEFAULT_SCHEMA_NAME,
            )),
            OptionalForm(RangeQuery::default()),
        )
        .await;

        assert_eq!(Some(StatusCode::InvalidArguments), response.status_code);
        assert_eq!(
            response.error.as_deref(),
            Some(
                "invalid expression type \"range vector\" for range query, must be Scalar or instant Vector"
            )
        );
        assert!(handler.queries.lock().unwrap().is_empty());
    }

    fn string_query_handler(deny_operation: bool) -> Arc<TestPrometheusHandler> {
        Arc::new(TestPrometheusHandler {
            fused_series_planner: false,
            catalog_manager: MemoryCatalogManager::new(),
            deny_operation,
            denied_table: None,
            metric_names: Vec::new(),
            label_metric_names: Vec::new(),
            label_lookups: Mutex::new(Vec::new()),
            label_value_metrics: Mutex::new(Vec::new()),
            queries: Mutex::new(Vec::new()),
            permission_batches: Mutex::new(Vec::new()),
            ordered_outputs: Mutex::new(Vec::new()),
            nocache: Mutex::new(Vec::new()),
            series_hosts: Vec::new(),
        })
    }

    async fn run_instant_string_query(
        handler: &Arc<TestPrometheusHandler>,
        query: &str,
        time: &str,
    ) -> PrometheusJsonResponse {
        instant_query(
            None,
            State(handler.clone() as PrometheusHandlerRef),
            Query(InstantQuery {
                query: Some(query.to_string()),
                time: Some(time.to_string()),
                ..Default::default()
            }),
            Extension(QueryContext::with(
                DEFAULT_CATALOG_NAME,
                DEFAULT_SCHEMA_NAME,
            )),
            OptionalForm(InstantQuery::default()),
        )
        .await
    }

    #[tokio::test]
    async fn instant_query_answers_string_literals() {
        for (query, expected) in [
            (r#""Foo""#, "Foo"),
            (r#"("Foo")"#, "Foo"),
            (r#"" Foo ""#, " Foo "),
            (r#""""#, ""),
            (r#"("")"#, ""),
            (r#""a\nb\\c""#, "a\nb\\c"),
        ] {
            let handler = string_query_handler(false);
            let response = run_instant_string_query(&handler, query, "3000").await;

            assert_eq!(
                serde_json::to_value(&response).unwrap(),
                serde_json::json!({
                    "status": "success",
                    "data": {"resultType": "string", "result": [3000.0, expected]},
                }),
                "{query}"
            );
            assert!(handler.queries.lock().unwrap().is_empty(), "{query}");
        }

        let handler = string_query_handler(false);
        let response = run_instant_string_query(&handler, r#""Foo""#, "3000.500").await;
        assert_eq!(
            serde_json::to_value(&response).unwrap(),
            serde_json::json!({
                "status": "success",
                "data": {"resultType": "string", "result": [3000.5, "Foo"]},
            })
        );

        for (time, expected) in [
            ("1969-12-31T23:59:59.9995Z", -0.001),
            ("1970-01-01T00:00:00.0009Z", 0.0),
        ] {
            let handler = string_query_handler(false);
            let response = run_instant_string_query(&handler, r#""Foo""#, time).await;
            assert_eq!(
                serde_json::to_value(&response).unwrap(),
                serde_json::json!({
                    "status": "success",
                    "data": {"resultType": "string", "result": [expected, "Foo"]},
                }),
                "{time}"
            );
            assert!(handler.queries.lock().unwrap().is_empty(), "{time}");
        }
    }

    #[tokio::test]
    async fn instant_query_checks_permission_for_string_literals() {
        use axum::response::IntoResponse;

        let handler = string_query_handler(true);
        let response = run_instant_string_query(&handler, r#""Foo""#, "3000").await;

        assert_eq!(Some(StatusCode::PermissionDenied), response.status_code);
        assert_eq!(
            axum::http::StatusCode::FORBIDDEN,
            response.into_response().status()
        );
        assert!(handler.queries.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn range_query_rejects_string_expressions_with_equal_endpoints() {
        use axum::response::IntoResponse;

        let handler = string_query_handler(false);
        let response = range_query(
            None,
            State(handler.clone() as PrometheusHandlerRef),
            Query(RangeQuery {
                query: Some(r#""Foo""#.to_string()),
                start: Some("3000".to_string()),
                end: Some("3000".to_string()),
                step: Some("1".to_string()),
                ..Default::default()
            }),
            Extension(QueryContext::with(
                DEFAULT_CATALOG_NAME,
                DEFAULT_SCHEMA_NAME,
            )),
            OptionalForm(RangeQuery::default()),
        )
        .await;

        assert_eq!(Some(StatusCode::InvalidArguments), response.status_code);
        assert_eq!(
            response.error.as_deref(),
            Some(
                "invalid expression type \"string\" for range query, must be Scalar or instant Vector"
            )
        );
        assert_eq!(
            axum::http::StatusCode::BAD_REQUEST,
            response.into_response().status()
        );
        assert!(handler.queries.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn range_query_rejects_reversed_range() {
        let handler = Arc::new(TestPrometheusHandler {
            fused_series_planner: false,
            catalog_manager: MemoryCatalogManager::new(),
            deny_operation: false,
            denied_table: None,
            metric_names: Vec::new(),
            label_metric_names: Vec::new(),
            label_lookups: Mutex::new(Vec::new()),
            label_value_metrics: Mutex::new(Vec::new()),
            queries: Mutex::new(Vec::new()),
            permission_batches: Mutex::new(Vec::new()),
            ordered_outputs: Mutex::new(Vec::new()),
            nocache: Mutex::new(Vec::new()),
            series_hosts: Vec::new(),
        });
        let response = range_query(
            None,
            State(handler.clone() as PrometheusHandlerRef),
            Query(RangeQuery {
                query: Some("vector(1)".to_string()),
                start: Some("10".to_string()),
                end: Some("0".to_string()),
                step: Some("1".to_string()),
                ..Default::default()
            }),
            Extension(QueryContext::with(
                DEFAULT_CATALOG_NAME,
                DEFAULT_SCHEMA_NAME,
            )),
            OptionalForm(RangeQuery::default()),
        )
        .await;

        assert_eq!(Some(StatusCode::InvalidArguments), response.status_code);
        // The message is the one Prometheus' `queryRange` returns.
        let error_msg = response.error.unwrap_or_default();
        assert!(
            error_msg.contains("end timestamp must not be before start time"),
            "{error_msg}"
        );
        assert!(handler.queries.lock().unwrap().is_empty());
    }

    /// Records every evaluated query over the metrics the schema holds.
    fn recording_handler(
        metric_names: &[&str],
        fused_series_planner: bool,
    ) -> Arc<TestPrometheusHandler> {
        Arc::new(TestPrometheusHandler {
            fused_series_planner,
            catalog_manager: MemoryCatalogManager::new(),
            deny_operation: false,
            denied_table: None,
            metric_names: metric_names.iter().map(|name| name.to_string()).collect(),
            label_metric_names: Vec::new(),
            label_lookups: Mutex::new(Vec::new()),
            queries: Mutex::new(Vec::new()),
            permission_batches: Mutex::new(Vec::new()),
            ordered_outputs: Mutex::new(Vec::new()),
            nocache: Mutex::new(Vec::new()),
            series_hosts: Vec::new(),
        })
    }

    /// Runs a range query over the grid 0s, 15s, 30s, 45s and returns its response with the
    /// statements the handler evaluated.
    async fn evaluated_range_query(
        handler: Arc<TestPrometheusHandler>,
        query: &str,
        narthex: Option<bool>,
    ) -> (PrometheusJsonResponse, Vec<String>) {
        let response = range_query(
            None,
            State(handler.clone() as PrometheusHandlerRef),
            Query(RangeQuery {
                query: Some(query.to_string()),
                start: Some("0".to_string()),
                end: Some("45".to_string()),
                step: Some("15s".to_string()),
                experimental_narthex: narthex,
                ..Default::default()
            }),
            Extension(QueryContext::with(
                DEFAULT_CATALOG_NAME,
                DEFAULT_SCHEMA_NAME,
            )),
            OptionalForm(RangeQuery::default()),
        )
        .await;
        let queries = handler.queries.lock().unwrap().clone();
        (response, queries)
    }

    /// Runs an instant query and returns its response with the statements the handler evaluated.
    async fn evaluated_instant_query(
        handler: Arc<TestPrometheusHandler>,
        query: &str,
        narthex: Option<bool>,
    ) -> (PrometheusJsonResponse, Vec<String>) {
        let response = instant_query(
            None,
            State(handler.clone() as PrometheusHandlerRef),
            Query(InstantQuery {
                query: Some(query.to_string()),
                time: Some("15".to_string()),
                experimental_narthex: narthex,
                ..Default::default()
            }),
            Extension(QueryContext::with(
                DEFAULT_CATALOG_NAME,
                DEFAULT_SCHEMA_NAME,
            )),
            OptionalForm(InstantQuery::default()),
        )
        .await;
        let queries = handler.queries.lock().unwrap().clone();
        (response, queries)
    }

    /// A non-bare multi-metric expression is evaluated once as written, not once per metric.
    #[tokio::test]
    async fn range_query_evaluates_a_multi_metric_expression_as_written() {
        for query in [
            r#"scalar({__name__=~"cpu_user|cpu_system"})"#,
            r#"sum({__name__=~"cpu_user|cpu_system"})"#,
            r#"ceil({__name__=~"testmetric1|testmetric2"})"#,
            r#"changes({__name__=~"testmetric1|testmetric2"}[1m])"#,
            r#"-{__name__=~"testmetric1|testmetric2"}"#,
        ] {
            let handler = recording_handler(&["cpu_user", "cpu_system"], true);
            let (response, queries) = evaluated_range_query(handler, query, Some(true)).await;
            assert_eq!(vec![query.to_string()], queries, "{query}");
            assert_eq!(None, response.status_code, "{query}: {:?}", response.error);
        }

        // Empty discovery still dispatches the native scalar query once.
        let query = r#"scalar({__name__=~"no_such_metric_.+"})"#;
        let (response, queries) =
            evaluated_range_query(recording_handler(&[], true), query, Some(true)).await;
        assert_eq!(vec![query.to_string()], queries, "{query}");
        assert_eq!(None, response.status_code, "{query}: {:?}", response.error);
    }

    /// The instant endpoint answers a multi-metric scalar once too.
    #[tokio::test]
    async fn instant_query_evaluates_a_multi_metric_expression_as_written() {
        for (metric_names, query) in [
            (
                &["cpu_user", "cpu_system"][..],
                r#"scalar({__name__=~"cpu_user|cpu_system"})"#,
            ),
            (&[][..], r#"scalar({__name__=~"no_such_metric_.+"})"#),
        ] {
            let handler = recording_handler(metric_names, true);
            let (response, queries) = evaluated_instant_query(handler, query, Some(true)).await;
            assert_eq!(vec![query.to_string()], queries, "{query}");
            assert_eq!(None, response.status_code, "{query}: {:?}", response.error);
        }
    }

    /// A bare selector on the fused-series route still expands per discovered metric, and the
    /// expanded queries are authorized as one batch before any of them executes.
    #[tokio::test]
    async fn bare_selector_on_fused_series_route_expands_and_authorizes_before_execution() {
        for (query, expected) in [
            (
                r#"{__name__=~"cpu_user|cpu_system"}"#,
                vec![
                    r#"{__name__="cpu_user"}"#.to_string(),
                    r#"{__name__="cpu_system"}"#.to_string(),
                ],
            ),
            (
                r#"({__name__=~"cpu_user|cpu_system"})"#,
                vec![
                    r#"({__name__="cpu_user"})"#.to_string(),
                    r#"({__name__="cpu_system"})"#.to_string(),
                ],
            ),
        ] {
            for range in [true, false] {
                let handler = recording_handler(&["cpu_user", "cpu_system"], true);
                let (response, queries) = if range {
                    evaluated_range_query(handler.clone(), query, Some(true)).await
                } else {
                    evaluated_instant_query(handler.clone(), query, Some(true)).await
                };
                let context = format!("{query} range={range}");
                assert_eq!(expected, queries, "{context}");
                assert_eq!(
                    None, response.status_code,
                    "{context}: {:?}",
                    response.error
                );
                assert_eq!(
                    vec![(expected.clone(), 0)],
                    handler.query_permission_batches(),
                    "{context}"
                );
            }
        }
    }

    /// The handler's planner answer, not the request route, decides how a selector is dispatched.
    #[tokio::test]
    async fn query_dispatch_follows_the_planner_the_handler_reports() {
        let query = r#"scalar({__name__=~"cpu_user|cpu_system"})"#;

        // The request states the existing route, and the handler reports the fused-series one.
        let handler = recording_handler(&["cpu_user", "cpu_system"], true);
        let (_, queries) = evaluated_range_query(handler, query, Some(false)).await;
        assert_eq!(vec![query.to_string()], queries, "{query}");

        // The request asks for the fused-series route, and the handler reports the existing one.
        let handler = recording_handler(&["cpu_user", "cpu_system"], false);
        let (_, queries) = evaluated_range_query(handler, query, Some(true)).await;
        assert_eq!(
            vec![
                r#"scalar({__name__="cpu_user"})"#.to_string(),
                r#"scalar({__name__="cpu_system"})"#.to_string(),
            ],
            queries,
            "{query}"
        );
    }

    /// The existing planner evaluates one metric at a time with the matcher narrowed to it.
    #[tokio::test]
    async fn legacy_planner_evaluates_one_metric_at_a_time() {
        for (query, per_metric) in [
            (
                r#"{__name__=~"cpu_user|cpu_system"}"#,
                [r#"{__name__="cpu_user"}"#, r#"{__name__="cpu_system"}"#],
            ),
            (
                r#"scalar({__name__=~"cpu_user|cpu_system"})"#,
                [
                    r#"scalar({__name__="cpu_user"})"#,
                    r#"scalar({__name__="cpu_system"})"#,
                ],
            ),
        ] {
            let expected = per_metric
                .iter()
                .map(|query| query.to_string())
                .collect::<Vec<_>>();
            let (_, queries) = evaluated_range_query(
                recording_handler(&["cpu_user", "cpu_system"], false),
                query,
                None,
            )
            .await;
            assert_eq!(expected, queries, "range {query}");

            let (_, queries) = evaluated_instant_query(
                recording_handler(&["cpu_user", "cpu_system"], false),
                query,
                None,
            )
            .await;
            assert_eq!(expected, queries, "instant {query}");
        }
    }

    /// Several discovery selectors are one native statement: they are not expanded through the
    /// first selector's matcher, while operation and static target checks still run before it.
    #[tokio::test]
    async fn native_multi_discovery_expression_delegates_without_expanding_selectors() {
        let query = r#"scalar({__name__=~"cpu_.*"} + {__name__=~"mem_.*"})"#;
        let handler = recording_handler(&["cpu_user", "cpu_system"], true);
        let (response, queries) = evaluated_range_query(handler.clone(), query, Some(true)).await;
        assert_eq!(None, response.status_code, "{query}: {:?}", response.error);
        assert_eq!(vec![query.to_string()], queries, "{query}");
        assert!(handler.query_permission_batches().is_empty(), "{query}");

        let mut denied = recording_handler(&[], true);
        Arc::get_mut(&mut denied).unwrap().denied_table = Some("denied");
        let query = r#"denied + {__name__=~"cpu_.*"} + {__name__=~"mem_.*"}"#;
        let (response, queries) = evaluated_range_query(denied, query, Some(true)).await;
        assert_eq!(
            Some(StatusCode::PermissionDenied),
            response.status_code,
            "{query}"
        );
        assert!(queries.is_empty(), "{query}: {queries:?}");

        let mut deny_operation = recording_handler(&[], true);
        Arc::get_mut(&mut deny_operation).unwrap().deny_operation = true;
        let query = r#"scalar({__name__=~"cpu_.*"} + {__name__=~"mem_.*"})"#;
        let (response, queries) = evaluated_range_query(deny_operation, query, Some(true)).await;
        assert_eq!(
            Some(StatusCode::PermissionDenied),
            response.status_code,
            "{query}"
        );
        assert!(queries.is_empty(), "{query}: {queries:?}");

        let query = r#"scalar({__name__=~"cpu_.*"} + {__name__=~"mem_.*"})"#;
        let handler = recording_handler(&["cpu_user", "cpu_system"], false);
        let (response, queries) = evaluated_range_query(handler, query, Some(true)).await;
        assert_eq!(
            Some(StatusCode::PermissionDenied),
            response.status_code,
            "{query}"
        );
        assert!(queries.is_empty(), "{query}: {queries:?}");
    }

    #[tokio::test]
    async fn test_promql_timer_records_parse_errors() {
        let handler: PrometheusHandlerRef = Arc::new(TestPrometheusHandler {
            fused_series_planner: false,
            catalog_manager: MemoryCatalogManager::new(),
            deny_operation: false,
            denied_table: None,
            metric_names: Vec::new(),
            label_metric_names: Vec::new(),
            label_lookups: Mutex::new(Vec::new()),
            label_value_metrics: Mutex::new(Vec::new()),
            queries: Mutex::new(Vec::new()),
            permission_batches: Mutex::new(Vec::new()),
            ordered_outputs: Mutex::new(Vec::new()),
            nocache: Mutex::new(Vec::new()),
            series_hosts: Vec::new(),
        });
        let query_ctx = QueryContext::with("promql_timer_test", "parse_error");
        let db = query_ctx.get_db_string();

        let instant_histogram = crate::metrics::METRIC_HTTP_PROMETHEUS_PROMQL_ELAPSED
            .with_label_values(&[db.as_str(), "instant_query"]);
        let instant_count = instant_histogram.get_sample_count();
        let response = instant_query(
            None,
            State(handler.clone()),
            Query(InstantQuery {
                query: Some("up{".to_string()),
                ..Default::default()
            }),
            Extension(query_ctx),
            OptionalForm(InstantQuery::default()),
        )
        .await;
        assert_eq!(Some(StatusCode::InvalidArguments), response.status_code);
        assert_eq!(instant_count + 1, instant_histogram.get_sample_count());

        let range_histogram = crate::metrics::METRIC_HTTP_PROMETHEUS_PROMQL_ELAPSED
            .with_label_values(&[db.as_str(), "range_query"]);
        let range_count = range_histogram.get_sample_count();
        let response = range_query(
            None,
            State(handler),
            Query(RangeQuery {
                query: Some("up{".to_string()),
                start: Some("0".to_string()),
                end: Some("1".to_string()),
                step: Some("1s".to_string()),
                ..Default::default()
            }),
            Extension(QueryContext::with("promql_timer_test", "parse_error")),
            OptionalForm(RangeQuery::default()),
        )
        .await;
        assert_eq!(Some(StatusCode::InvalidArguments), response.status_code);
        assert_eq!(range_count + 1, range_histogram.get_sample_count());
    }

    fn metadata_test_handler(manager: CatalogManagerRef) -> PrometheusHandlerRef {
        Arc::new(TestPrometheusHandler {
            fused_series_planner: false,
            catalog_manager: manager,
            deny_operation: false,
            denied_table: Some("denied"),
            metric_names: Vec::new(),
            label_metric_names: Vec::new(),
            label_lookups: Mutex::new(Vec::new()),
            label_value_metrics: Mutex::new(Vec::new()),
            queries: Mutex::new(Vec::new()),
            permission_batches: Mutex::new(Vec::new()),
            ordered_outputs: Mutex::new(Vec::new()),
            nocache: Mutex::new(Vec::new()),
            series_hosts: Vec::new(),
        })
    }

    #[tokio::test]
    async fn test_metadata_enumeration_filters_inaccessible_candidates() {
        let manager = MemoryCatalogManager::with_default_setup();
        for schema in ["empty", "denied_schema"] {
            manager
                .register_schema_sync(RegisterSchemaRequest {
                    catalog: DEFAULT_CATALOG_NAME.to_string(),
                    schema: schema.to_string(),
                })
                .unwrap();
        }
        for (id, schema, name, field) in [
            (1024, DEFAULT_SCHEMA_NAME, "allowed", "allowed_field"),
            (1025, DEFAULT_SCHEMA_NAME, "denied", "secret_field"),
            (1026, "denied_schema", "allowed", "hidden_field"),
        ] {
            let info = test_table_info(
                id,
                name,
                schema,
                DEFAULT_CATALOG_NAME,
                Arc::new(Schema::new(vec![ColumnSchema::new(
                    field,
                    ConcreteDataType::float64_datatype(),
                    true,
                )])),
            );
            manager
                .register_table_sync(RegisterTableRequest {
                    catalog: DEFAULT_CATALOG_NAME.to_string(),
                    schema: schema.to_string(),
                    table_name: name.to_string(),
                    table_id: id,
                    table: EmptyTable::from_table_info(&info),
                })
                .unwrap();
        }
        let handler = metadata_test_handler(manager);
        let query_ctx = Arc::new(QueryContext::with(
            DEFAULT_CATALOG_NAME,
            DEFAULT_SCHEMA_NAME,
        ));
        for selectors in [
            vec![],
            vec![r#"{__name__=~"allowed|denied"}"#.to_string()],
            vec!["allowed".to_string(), "denied".to_string()],
            vec!["allowed".to_string(), r#"{job="nonexistent"}"#.to_string()],
            vec![r#"allowed{__schema__="other"}"#.to_string()],
        ] {
            let fields = retrieve_field_names(&query_ctx, &handler, selectors)
                .await
                .unwrap();
            assert_eq!(fields, HashSet::from(["allowed_field".to_string()]));
        }
        for selectors in [
            vec![r#"{job="nonexistent"}"#.to_string()],
            vec![r#"{__database__="nonexistent"}"#.to_string()],
            vec![r#"{__field__="nonexistent"}"#.to_string()],
            vec!["missing".to_string(), r#"{job="nonexistent"}"#.to_string()],
        ] {
            assert!(
                retrieve_field_names(&query_ctx, &handler, selectors)
                    .await
                    .unwrap()
                    .is_empty()
            );
        }
        assert!(
            retrieve_field_names(&query_ctx, &handler, vec!["denied".to_string()])
                .await
                .unwrap()
                .is_empty()
        );
        assert!(
            retrieve_field_names(&query_ctx, &handler, vec!["{".to_string()])
                .await
                .is_err()
        );
        for selector in ["allowed", r#"{__name__=~"allowed|denied"}"#] {
            assert_eq!(
                retrieve_schema_names(&query_ctx, &handler, vec![selector.to_string()])
                    .await
                    .unwrap(),
                vec![DEFAULT_SCHEMA_NAME]
            );
        }
        assert!(
            retrieve_schema_names(&query_ctx, &handler, vec!["denied".to_string()])
                .await
                .unwrap()
                .is_empty()
        );
        let schemas = retrieve_schema_names(&query_ctx, &handler, vec![])
            .await
            .unwrap();
        assert!(schemas.contains(&"empty".to_string()));
        assert!(!schemas.contains(&"denied_schema".to_string()));
        let response = label_values_query(
            None,
            State(handler),
            Path(FIELD_NAME_LABEL.to_string()),
            Extension(QueryContext::with(
                DEFAULT_CATALOG_NAME,
                DEFAULT_SCHEMA_NAME,
            )),
            Query(LabelValueQuery::default()),
        )
        .await;
        assert_eq!(None, response.status_code);
    }

    /// A handler over the logical metric tables `cpu_user` and `cpu_system`,
    /// which is what the metadata path enumerates, with the label-matcher path
    /// answering `label_metric_names`.
    fn label_values_handler(label_metric_names: Vec<&str>) -> Arc<TestPrometheusHandler> {
        let mut cpu_user = test_table_info(
            1024,
            "cpu_user",
            DEFAULT_SCHEMA_NAME,
            DEFAULT_CATALOG_NAME,
            Arc::new(Schema::new(vec![])),
        );
        cpu_user.meta.options.extra_options.insert(
            LOGICAL_TABLE_METADATA_KEY.to_string(),
            "physical_metrics".to_string(),
        );
        let manager = MemoryCatalogManager::new_with_table(EmptyTable::from_table_info(&cpu_user));
        let mut cpu_system = cpu_user.clone();
        cpu_system.ident.table_id = 1025;
        cpu_system.name = "cpu_system".to_string();
        manager
            .register_table_sync(RegisterTableRequest {
                catalog: DEFAULT_CATALOG_NAME.to_string(),
                schema: DEFAULT_SCHEMA_NAME.to_string(),
                table_name: cpu_system.name.clone(),
                table_id: cpu_system.table_id(),
                table: EmptyTable::from_table_info(&cpu_system),
            })
            .unwrap();

        Arc::new(TestPrometheusHandler {
            fused_series_planner: false,
            catalog_manager: manager,
            deny_operation: false,
            denied_table: None,
            metric_names: Vec::new(),
            label_metric_names: label_metric_names.into_iter().map(String::from).collect(),
            label_lookups: Mutex::new(Vec::new()),
            label_value_metrics: Mutex::new(Vec::new()),
            queries: Mutex::new(Vec::new()),
            permission_batches: Mutex::new(Vec::new()),
            ordered_outputs: Mutex::new(Vec::new()),
            nocache: Mutex::new(Vec::new()),
            series_hosts: Vec::new(),
        })
    }

    async fn query_metric_name_values(
        handler: Arc<TestPrometheusHandler>,
        matches: Vec<&str>,
    ) -> Vec<String> {
        let state: PrometheusHandlerRef = handler;
        let response = label_values_query(
            None,
            State(state),
            Path(METRIC_NAME_LABEL.to_string()),
            Extension(QueryContext::with(
                DEFAULT_CATALOG_NAME,
                DEFAULT_SCHEMA_NAME,
            )),
            Query(LabelValueQuery {
                matches: Matches(matches.into_iter().map(String::from).collect()),
                ..Default::default()
            }),
        )
        .await;

        assert!(
            response.status_code.is_none(),
            "status={:?}, error={:?}",
            response.status_code,
            response.error
        );
        match response.data {
            PrometheusResponse::LabelValues(values) => values,
            other => panic!("expected label values, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn label_matchers_resolve_metric_names_from_data() {
        let handler = label_values_handler(vec!["cpu_user"]);
        let values = query_metric_name_values(handler.clone(), vec![r#"{pod="abc"}"#]).await;

        // The metadata path would have enumerated both metrics.
        assert_eq!(vec!["cpu_user".to_string()], values);

        let lookups = handler.label_lookups.lock().unwrap();
        assert_eq!(1, lookups.len());
        assert_eq!(
            vec!["pod".to_string()],
            lookups[0]
                .iter()
                .map(|matcher| matcher.name.clone())
                .collect::<Vec<_>>()
        );
    }

    #[tokio::test]
    async fn metric_name_matchers_narrow_data_resolved_names() {
        let handler = label_values_handler(vec!["cpu_user", "cpu_system"]);
        let values =
            query_metric_name_values(handler, vec![r#"{__name__=~"cpu_u.*", pod="abc"}"#]).await;

        assert_eq!(vec!["cpu_user".to_string()], values);
    }

    #[tokio::test]
    async fn special_matchers_are_stripped_before_the_data_lookup() {
        let handler = label_values_handler(vec!["cpu_user"]);
        let values = query_metric_name_values(
            handler.clone(),
            vec![r#"{pod="abc", __field__="value", __database__="public"}"#],
        )
        .await;

        assert_eq!(vec!["cpu_user".to_string()], values);
        let lookups = handler.label_lookups.lock().unwrap();
        assert_eq!(
            vec!["pod".to_string()],
            lookups[0]
                .iter()
                .map(|matcher| matcher.name.clone())
                .collect::<Vec<_>>()
        );
    }

    #[tokio::test]
    async fn database_and_field_matchers_stay_on_the_metadata_path() {
        let handler = label_values_handler(vec!["never_returned"]);
        let values = query_metric_name_values(
            handler.clone(),
            vec![r#"{__name__=~"cpu_.*", __field__="value", __database__="other"}"#],
        )
        .await;

        assert_eq!(
            vec!["cpu_system".to_string(), "cpu_user".to_string()],
            values
        );
        assert!(handler.label_lookups.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn empty_match_still_enumerates_every_metric() {
        let handler = label_values_handler(Vec::new());
        let values = query_metric_name_values(handler, Vec::new()).await;

        assert_eq!(
            vec!["cpu_system".to_string(), "cpu_user".to_string()],
            values
        );
    }

    fn selector_test_handler(
        deny_operation: bool,
        denied_table: Option<&'static str>,
    ) -> Arc<TestPrometheusHandler> {
        let manager = MemoryCatalogManager::with_default_setup();
        manager
            .register_schema_sync(RegisterSchemaRequest {
                catalog: DEFAULT_CATALOG_NAME.to_string(),
                schema: "empty".to_string(),
            })
            .unwrap();
        for (id, name, logical) in [
            (1024, "allowed", true),
            (1025, "denied", true),
            (1026, "plain", false),
        ] {
            let mut info = test_table_info(
                id,
                name,
                DEFAULT_SCHEMA_NAME,
                DEFAULT_CATALOG_NAME,
                Arc::new(Schema::new(vec![])),
            );
            if logical {
                info.meta.engine = METRIC_ENGINE_NAME.to_string();
                info.meta.options.extra_options.insert(
                    LOGICAL_TABLE_METADATA_KEY.to_string(),
                    "physical_metric_table".to_string(),
                );
            }
            manager
                .register_table_sync(RegisterTableRequest {
                    catalog: DEFAULT_CATALOG_NAME.to_string(),
                    schema: DEFAULT_SCHEMA_NAME.to_string(),
                    table_name: name.to_string(),
                    table_id: id,
                    table: EmptyTable::from_table_info(&info),
                })
                .unwrap();
        }
        test_prometheus_handler(manager, deny_operation, denied_table)
    }

    fn test_prometheus_handler(
        catalog_manager: CatalogManagerRef,
        deny_operation: bool,
        denied_table: Option<&'static str>,
    ) -> Arc<TestPrometheusHandler> {
        Arc::new(TestPrometheusHandler {
            catalog_manager,
            deny_operation,
            denied_table,
            metric_names: Vec::new(),
            label_metric_names: Vec::new(),
            label_lookups: Mutex::new(Vec::new()),
            label_value_metrics: Mutex::new(Vec::new()),
            queries: Mutex::new(Vec::new()),
            ordered_outputs: Mutex::new(Vec::new()),
            nocache: Mutex::new(Vec::new()),
        })
    }

    fn narthex_selector_test_handler(
        deny_operation: bool,
        denied_table: Option<&'static str>,
    ) -> Arc<TestPrometheusHandler> {
        let manager = MemoryCatalogManager::with_default_setup();
        type MetricFixture<'a> = (u32, &'a str, &'a [(&'a str, &'a str)]);
        let tables: &[MetricFixture<'_>] = &[
            (
                1024,
                "nx.phy",
                &[
                    (
                        store_api::metric_engine_consts::PHYSICAL_TABLE_METADATA_KEY,
                        "",
                    ),
                    (SST_FORMAT_KEY, "narthex"),
                ],
            ),
            (
                1025,
                "nx_requests",
                &[(LOGICAL_TABLE_METADATA_KEY, "nx.phy")],
            ),
            (1026, "nx_errors", &[(LOGICAL_TABLE_METADATA_KEY, "nx.phy")]),
            (
                1027,
                "flat_phy",
                &[
                    (
                        store_api::metric_engine_consts::PHYSICAL_TABLE_METADATA_KEY,
                        "",
                    ),
                    (SST_FORMAT_KEY, "flat"),
                ],
            ),
            (
                1028,
                "pq_requests",
                &[(LOGICAL_TABLE_METADATA_KEY, "flat_phy")],
            ),
            (1029, "denied", &[(LOGICAL_TABLE_METADATA_KEY, "nx.phy")]),
            (1030, "plain_requests", &[]),
        ];
        for (id, name, options) in tables {
            let mut info = test_table_info(
                *id,
                name,
                DEFAULT_SCHEMA_NAME,
                DEFAULT_CATALOG_NAME,
                Arc::new(Schema::new(vec![])),
            );
            info.meta.engine = if options.is_empty() {
                "mito"
            } else {
                METRIC_ENGINE_NAME
            }
            .to_string();
            for (key, value) in *options {
                info.meta
                    .options
                    .extra_options
                    .insert((*key).to_string(), (*value).to_string());
            }
            manager
                .register_table_sync(RegisterTableRequest {
                    catalog: DEFAULT_CATALOG_NAME.to_string(),
                    schema: DEFAULT_SCHEMA_NAME.to_string(),
                    table_name: (*name).to_string(),
                    table_id: *id,
                    table: EmptyTable::from_table_info(&info),
                })
                .unwrap();
        }
        test_prometheus_handler(manager, deny_operation, denied_table)
    }

    fn selector_context() -> QueryContext {
        QueryContext::with(DEFAULT_CATALOG_NAME, DEFAULT_SCHEMA_NAME)
    }

    async fn query_label_values_response(
        handler: Arc<TestPrometheusHandler>,
        label_name: &str,
        matches: Vec<&str>,
    ) -> PrometheusJsonResponse {
        label_values_query(
            None,
            State(handler as PrometheusHandlerRef),
            Path(label_name.to_string()),
            Extension(selector_context()),
            Query(LabelValueQuery {
                matches: Matches(matches.into_iter().map(String::from).collect()),
                ..Default::default()
            }),
        )
        .await
    }

    async fn query_series_response(
        handler: Arc<TestPrometheusHandler>,
        matches: Vec<&str>,
    ) -> PrometheusJsonResponse {
        series_query(
            None,
            State(handler as PrometheusHandlerRef),
            Query(SeriesQuery {
                matches: Matches(matches.into_iter().map(String::from).collect()),
                ..Default::default()
            }),
            Extension(selector_context()),
            Form(SeriesQuery::default()),
        )
        .await
    }

    #[tokio::test]
    async fn ordinary_label_values_discover_only_authorized_logical_metrics() {
        let handler = selector_test_handler(false, None);
        let response =
            query_label_values_response(handler.clone(), "host", vec![r#"{job="demo"}"#]).await;
        assert!(response.status_code.is_none(), "{:?}", response.error);
        assert_eq!(
            response.data,
            PrometheusResponse::LabelValues(vec!["allowed".to_string()])
        );
        assert_eq!(
            *handler.queries.lock().unwrap(),
            vec!["allowed".to_string()]
        );
        assert_eq!(
            *handler.label_lookups.lock().unwrap(),
            vec![vec![Matcher::new(MatchOp::Equal, "job", "demo")]]
        );
        assert!(handler.ordered_outputs.lock().unwrap().is_empty());

        handler.queries.lock().unwrap().clear();
        handler.label_lookups.lock().unwrap().clear();
        let response = query_label_values_response(handler.clone(), "host", vec![]).await;
        assert_eq!(
            response.data,
            PrometheusResponse::LabelValues(vec!["allowed".to_string()])
        );
        assert_eq!(
            *handler.queries.lock().unwrap(),
            vec!["allowed".to_string()]
        );
        assert_eq!(
            *handler.label_lookups.lock().unwrap(),
            vec![Vec::<Matcher>::new()]
        );
    }

    #[tokio::test]
    async fn exact_metric_authorizes_every_equality_before_name_filters() {
        let handler = selector_test_handler(false, Some("denied"));
        for selector in [
            r#"{__name__="denied", __name__=~"den.*"}"#,
            r#"{__name__="denied", __name__=~"other.*"}"#,
        ] {
            let response =
                query_label_values_response(handler.clone(), "host", vec![selector]).await;
            assert_eq!(
                Some(StatusCode::PermissionDenied),
                response.status_code,
                "{selector}"
            );
        }
        assert!(handler.queries.lock().unwrap().is_empty());
        assert!(handler.label_lookups.lock().unwrap().is_empty());

        let response = query_label_values_response(
            handler.clone(),
            "host",
            vec![r#"{__name__="plain", __name__=~"pl.*"}"#],
        )
        .await;
        assert!(response.status_code.is_none(), "{:?}", response.error);
        assert_eq!(
            response.data,
            PrometheusResponse::LabelValues(vec!["plain".to_string()])
        );
        assert_eq!(*handler.queries.lock().unwrap(), vec!["plain".to_string()]);

        handler.queries.lock().unwrap().clear();
        handler.label_lookups.lock().unwrap().clear();
        let response = query_label_values_response(
            handler.clone(),
            "host",
            vec![r#"{__name__="plain", __name__=~"nope.*"}"#],
        )
        .await;
        assert!(response.status_code.is_none(), "{:?}", response.error);
        assert_eq!(response.data, PrometheusResponse::LabelValues(vec![]));
        assert!(handler.queries.lock().unwrap().is_empty());
        assert!(handler.label_lookups.lock().unwrap().is_empty());

        let response = query_label_values_response(
            handler,
            "host",
            vec![r#"{__name__="plain", __name__="allowed"}"#],
        )
        .await;
        assert_eq!(Some(StatusCode::InvalidArguments), response.status_code);
    }

    #[tokio::test]
    async fn series_nameless_selector_skips_promql_and_denied_tables() {
        let handler = selector_test_handler(false, None);
        let response =
            query_series_response(handler.clone(), vec![r#"{job="demo" or pod="pod1"}"#]).await;
        assert!(response.status_code.is_none(), "{:?}", response.error);
        assert!(handler.ordered_outputs.lock().unwrap().is_empty());
        assert_eq!(
            *handler.queries.lock().unwrap(),
            vec!["allowed".to_string(), "allowed".to_string()]
        );
        assert_eq!(
            *handler.label_lookups.lock().unwrap(),
            vec![
                vec![Matcher::new(MatchOp::Equal, "job", "demo")],
                vec![Matcher::new(MatchOp::Equal, "pod", "pod1")],
            ]
        );
        let expected = HashMap::from([
            (Column::from(METRIC_NAME_LABEL), "allowed".to_string()),
            (Column::from("host"), "allowed".to_string()),
        ]);
        assert_eq!(response.data, PrometheusResponse::Series(vec![expected]));

        let denied_handler = selector_test_handler(true, None);
        let response = query_series_response(denied_handler.clone(), vec![r#"{job="demo"}"#]).await;
        assert_eq!(Some(StatusCode::PermissionDenied), response.status_code);
        assert!(denied_handler.queries.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn series_mixed_old_and_new_selectors_keep_results() {
        let handler = selector_test_handler(false, None);
        let response =
            query_series_response(handler.clone(), vec!["cpu_usage", r#"{job="demo"}"#]).await;
        assert!(response.status_code.is_none(), "{:?}", response.error);
        assert_eq!(handler.ordered_outputs.lock().unwrap().len(), 1);
        assert_eq!(
            *handler.queries.lock().unwrap(),
            vec!["cpu_usage".to_string(), "allowed".to_string()]
        );
        let expected = HashMap::from([
            (Column::from(METRIC_NAME_LABEL), "allowed".to_string()),
            (Column::from("host"), "allowed".to_string()),
        ]);
        assert_eq!(response.data, PrometheusResponse::Series(vec![expected]));
    }

    #[tokio::test]
    async fn mixed_exact_selectors_reject_unauthorized_and_keep_old_routes() {
        let base = selector_test_handler(false, Some("denied"));
        let handler = Arc::new(TestPrometheusHandler {
            catalog_manager: base.catalog_manager.clone(),
            deny_operation: false,
            denied_table: Some("denied"),
            metric_names: vec!["allowed".to_string()],
            label_metric_names: Vec::new(),
            label_lookups: Mutex::new(Vec::new()),
            label_value_metrics: Mutex::new(Vec::new()),
            queries: Mutex::new(Vec::new()),
            ordered_outputs: Mutex::new(Vec::new()),
            nocache: Mutex::new(Vec::new()),
        });

        let response = query_series_response(
            handler.clone(),
            vec![
                r#"denied{__schema__="empty", job="demo"}"#,
                r#"{job="demo"}"#,
            ],
        )
        .await;
        assert_eq!(Some(StatusCode::PermissionDenied), response.status_code);
        assert!(handler.queries.lock().unwrap().is_empty());
        assert!(handler.label_lookups.lock().unwrap().is_empty());

        let response =
            query_series_response(handler.clone(), vec!["plain", r#"{job="demo"}"#]).await;
        assert!(response.status_code.is_none(), "{:?}", response.error);
        assert_eq!(
            *handler.queries.lock().unwrap(),
            vec!["plain".to_string(), "allowed".to_string()]
        );
        assert_eq!(
            *handler.label_lookups.lock().unwrap(),
            vec![vec![Matcher::new(MatchOp::Equal, "job", "demo")]]
        );
        assert_eq!(handler.ordered_outputs.lock().unwrap().len(), 1);

        handler.queries.lock().unwrap().clear();
        handler.label_lookups.lock().unwrap().clear();
        handler.ordered_outputs.lock().unwrap().clear();
        let regex = r#"{__name__=~"allowed"}"#;
        let response = query_series_response(handler.clone(), vec![regex, r#"{job="demo"}"#]).await;
        assert!(response.status_code.is_none(), "{:?}", response.error);
        assert_eq!(handler.queries.lock().unwrap().len(), 2);
        assert_eq!(
            *handler.label_lookups.lock().unwrap(),
            vec![vec![Matcher::new(MatchOp::Equal, "job", "demo")]]
        );
        assert_eq!(handler.ordered_outputs.lock().unwrap().len(), 1);
    }

    #[tokio::test]
    async fn labels_nameless_selector_uses_series_labels() {
        let handler = selector_test_handler(false, None);
        let response = labels_query(
            None,
            State(handler.clone() as PrometheusHandlerRef),
            Query(LabelsQuery {
                matches: Matches(vec![r#"{job="demo"}"#.to_string()]),
                ..Default::default()
            }),
            Extension(selector_context()),
            Form(LabelsQuery::default()),
        )
        .await;
        assert!(response.status_code.is_none(), "{:?}", response.error);
        assert!(handler.ordered_outputs.lock().unwrap().is_empty());
        assert_eq!(
            *handler.queries.lock().unwrap(),
            vec!["allowed".to_string()]
        );
        assert_eq!(
            response.data,
            PrometheusResponse::Labels(vec![METRIC_NAME_LABEL.to_string(), "host".to_string()])
        );

        handler.queries.lock().unwrap().clear();
        handler.label_lookups.lock().unwrap().clear();
        let response = labels_query(
            None,
            State(handler.clone() as PrometheusHandlerRef),
            Query(LabelsQuery {
                matches: Matches(vec![r#"{__schema__="empty", job="demo"}"#.to_string()]),
                ..Default::default()
            }),
            Extension(selector_context()),
            Form(LabelsQuery::default()),
        )
        .await;
        assert!(response.status_code.is_none(), "{:?}", response.error);
        assert_eq!(response.data, PrometheusResponse::Labels(vec![]));
        assert!(handler.queries.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn ordinary_selectors_reject_unsupported_conditions() {
        let handler = selector_test_handler(false, None);
        for selector in [
            r#"{__field__="value", job="demo"}"#,
            r#"{job="demo"} offset 5m"#,
            r#"{job="demo"} @ 100"#,
            r#"{job="demo" or pod=~".*"}"#,
        ] {
            let response = query_series_response(handler.clone(), vec![selector]).await;
            assert_eq!(
                Some(StatusCode::InvalidArguments),
                response.status_code,
                "{selector}"
            );
        }
        assert!(handler.queries.lock().unwrap().is_empty());
        assert!(handler.label_lookups.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn narthex_exact_selector_scans_without_promql() {
        let handler = narthex_selector_test_handler(false, None);
        for (selector, matchers) in [
            ("nx_requests", Vec::<Matcher>::new()),
            (
                r#"nx_requests{job="demo"}"#,
                vec![Matcher::new(MatchOp::Equal, "job", "demo")],
            ),
            (
                r#"{__name__="nx_requests",job="demo"}"#,
                vec![Matcher::new(MatchOp::Equal, "job", "demo")],
            ),
        ] {
            handler.queries.lock().unwrap().clear();
            handler.label_lookups.lock().unwrap().clear();
            handler.ordered_outputs.lock().unwrap().clear();
            let response = query_series_response(handler.clone(), vec![selector]).await;
            assert!(
                response.status_code.is_none(),
                "{selector}: {:?}",
                response.error
            );
            assert!(
                handler.ordered_outputs.lock().unwrap().is_empty(),
                "{selector}"
            );
            assert_eq!(
                *handler.queries.lock().unwrap(),
                vec!["nx_requests".to_string()],
                "{selector}"
            );
            assert_eq!(
                *handler.label_lookups.lock().unwrap(),
                vec![matchers],
                "{selector}"
            );
            let expected = HashMap::from([
                (Column::from(METRIC_NAME_LABEL), "nx_requests".to_string()),
                (Column::from("host"), "nx_requests".to_string()),
            ]);
            assert_eq!(
                response.data,
                PrometheusResponse::Series(vec![expected]),
                "{selector}"
            );
        }

        handler.queries.lock().unwrap().clear();
        let response = labels_query(
            None,
            State(handler.clone() as PrometheusHandlerRef),
            Query(LabelsQuery {
                matches: Matches(vec![r#"nx_requests{job="demo"}"#.to_string()]),
                ..Default::default()
            }),
            Extension(selector_context()),
            Form(LabelsQuery::default()),
        )
        .await;
        assert!(response.status_code.is_none(), "{:?}", response.error);
        assert!(handler.ordered_outputs.lock().unwrap().is_empty());
        assert_eq!(
            response.data,
            PrometheusResponse::Labels(vec![METRIC_NAME_LABEL.to_string(), "host".to_string()])
        );
    }

    #[tokio::test]
    async fn narthex_exact_selector_denied_before_lookup() {
        let handler = narthex_selector_test_handler(false, Some("nx_requests"));
        for selector in ["nx_requests", r#"nx_requests{job="demo"}"#] {
            let response = query_series_response(handler.clone(), vec![selector]).await;
            assert_eq!(
                Some(StatusCode::PermissionDenied),
                response.status_code,
                "{selector}"
            );
            let response =
                query_label_values_response(handler.clone(), "host", vec![selector]).await;
            assert_eq!(
                Some(StatusCode::PermissionDenied),
                response.status_code,
                "{selector}"
            );
            let response = labels_query(
                None,
                State(handler.clone() as PrometheusHandlerRef),
                Query(LabelsQuery {
                    matches: Matches(vec![selector.to_string()]),
                    ..Default::default()
                }),
                Extension(selector_context()),
                Form(LabelsQuery::default()),
            )
            .await;
            assert_eq!(
                Some(StatusCode::PermissionDenied),
                response.status_code,
                "{selector}"
            );
        }
        assert!(handler.queries.lock().unwrap().is_empty());
        assert!(handler.label_lookups.lock().unwrap().is_empty());
        assert!(handler.label_value_metrics.lock().unwrap().is_empty());
        assert!(handler.ordered_outputs.lock().unwrap().is_empty());

        let handler = narthex_selector_test_handler(true, None);
        let response = query_series_response(handler.clone(), vec!["nx_requests"]).await;
        assert_eq!(Some(StatusCode::PermissionDenied), response.status_code);
        assert!(handler.queries.lock().unwrap().is_empty());
        assert!(handler.label_lookups.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn narthex_regex_selector_uses_series_labels() {
        let handler = narthex_selector_test_handler(false, None);
        let selector = r#"{__name__=~"nx_.*", job="demo"}"#;
        let response = query_series_response(handler.clone(), vec![selector]).await;
        assert!(response.status_code.is_none(), "{:?}", response.error);
        assert!(handler.ordered_outputs.lock().unwrap().is_empty());
        let mut queries = handler.queries.lock().unwrap().clone();
        queries.sort();
        assert_eq!(
            queries,
            vec!["nx_errors".to_string(), "nx_requests".to_string()]
        );
        let lookups = handler.label_lookups.lock().unwrap().clone();
        assert_eq!(lookups.len(), 2);
        let job = Matcher::new(MatchOp::Equal, "job", "demo");
        assert!(lookups.iter().all(|lookup| lookup == &vec![job.clone()]));

        handler.queries.lock().unwrap().clear();
        handler.label_lookups.lock().unwrap().clear();
        let response = labels_query(
            None,
            State(handler.clone() as PrometheusHandlerRef),
            Query(LabelsQuery {
                matches: Matches(vec![selector.to_string()]),
                ..Default::default()
            }),
            Extension(selector_context()),
            Form(LabelsQuery::default()),
        )
        .await;
        assert!(response.status_code.is_none(), "{:?}", response.error);
        assert!(handler.ordered_outputs.lock().unwrap().is_empty());
        assert_eq!(
            response.data,
            PrometheusResponse::Labels(vec![METRIC_NAME_LABEL.to_string(), "host".to_string()])
        );
    }

    #[tokio::test]
    async fn cross_format_regex_scans_narthex_and_expands_old_side() {
        let handler = narthex_selector_test_handler(false, None);
        let selector = r#"{__name__=~"(nx|pq|plain)_requests", job="demo"}"#;
        let response = query_series_response(handler.clone(), vec![selector]).await;
        assert!(response.status_code.is_none(), "{:?}", response.error);
        assert_eq!(handler.ordered_outputs.lock().unwrap().len(), 1);
        let queries = handler.queries.lock().unwrap().clone();
        assert_eq!(queries.len(), 2);
        let old_query = queries
            .iter()
            .find(|query| *query != "nx_requests")
            .expect("expected an expanded old query");
        assert_eq!(
            retrieve_exact_metric_name_from_promql(old_query).as_deref(),
            Some("pq_requests")
        );
        assert!(!old_query.contains("=~"), "{old_query}");
        assert_eq!(
            *handler.label_lookups.lock().unwrap(),
            vec![vec![Matcher::new(MatchOp::Equal, "job", "demo")]]
        );
        let expected = HashMap::from([
            (Column::from(METRIC_NAME_LABEL), "nx_requests".to_string()),
            (Column::from("host"), "nx_requests".to_string()),
        ]);
        assert_eq!(response.data, PrometheusResponse::Series(vec![expected]));
    }

    #[tokio::test]
    async fn regex_routes_only_authorized_logical_metrics() {
        let handler: PrometheusHandlerRef = narthex_selector_test_handler(false, Some("denied"));
        let ctx = Arc::new(selector_context());
        let routed = route_selector_queries(
            &handler,
            &ctx,
            vec![r#"{__name__=~"pq_requests|denied",job="demo"}"#.to_string()],
        )
        .await
        .unwrap();
        assert!(routed.exact_scans.is_empty());
        assert!(routed.ordinary_selectors.is_empty());
        assert_eq!(routed.old_queries.len(), 1);
        let query = &routed.old_queries[0];
        assert_eq!(
            retrieve_exact_metric_name_from_promql(query).as_deref(),
            Some("pq_requests")
        );
        assert!(query.contains(r#"job="demo""#), "{query}");

        let routed =
            route_selector_queries(&handler, &ctx, vec![r#"{__name__=~"denied"}"#.to_string()])
                .await
                .unwrap();
        assert!(routed.old_queries.is_empty());
        assert!(routed.exact_scans.is_empty());
        assert!(routed.ordinary_selectors.is_empty());
    }

    #[tokio::test]
    async fn non_narthex_exact_selector_keeps_promql_path() {
        let handler = narthex_selector_test_handler(false, None);
        let selector = r#"pq_requests{job="demo"}"#;
        let response = query_series_response(handler.clone(), vec![selector]).await;
        assert!(response.status_code.is_none(), "{:?}", response.error);
        assert_eq!(handler.ordered_outputs.lock().unwrap().len(), 1);
        assert_eq!(*handler.queries.lock().unwrap(), vec![selector.to_string()]);
        assert!(handler.label_lookups.lock().unwrap().is_empty());
        assert_eq!(response.data, PrometheusResponse::Series(vec![]));
    }

    #[tokio::test]
    async fn label_values_exact_narthex_uses_discovered_metric() {
        let handler = narthex_selector_test_handler(false, None);
        let response =
            query_label_values_response(handler.clone(), "host", vec!["nx_requests"]).await;
        assert!(response.status_code.is_none(), "{:?}", response.error);
        assert_eq!(
            response.data,
            PrometheusResponse::LabelValues(vec!["nx_requests".to_string()])
        );
        assert_eq!(
            *handler.label_value_metrics.lock().unwrap(),
            vec![LabelValueMetric::Discovered("nx_requests".to_string())]
        );

        handler.label_value_metrics.lock().unwrap().clear();
        handler.queries.lock().unwrap().clear();
        handler.label_lookups.lock().unwrap().clear();
        let response = query_label_values_response(
            handler.clone(),
            "host",
            vec![r#"pq_requests{job="demo"}"#],
        )
        .await;
        assert!(response.status_code.is_none(), "{:?}", response.error);
        assert_eq!(
            response.data,
            PrometheusResponse::LabelValues(vec!["pq_requests".to_string()])
        );
        assert_eq!(
            *handler.label_value_metrics.lock().unwrap(),
            vec![LabelValueMetric::Exact("pq_requests".to_string())]
        );
        assert_eq!(
            *handler.label_lookups.lock().unwrap(),
            vec![vec![Matcher::new(MatchOp::Equal, "job", "demo")]]
        );
    }

    #[tokio::test]
    async fn test_series_query_expands_metric_name_regex() {
        let mut cpu_user = test_table_info(
            1024,
            "cpu_user",
            DEFAULT_SCHEMA_NAME,
            DEFAULT_CATALOG_NAME,
            Arc::new(Schema::new(vec![])),
        );
        cpu_user.meta.engine = METRIC_ENGINE_NAME.to_string();
        cpu_user.meta.options.extra_options.insert(
            LOGICAL_TABLE_METADATA_KEY.to_string(),
            "flat_phy".to_string(),
        );
        let manager = MemoryCatalogManager::new_with_table(EmptyTable::from_table_info(&cpu_user));
        let mut cpu_system = cpu_user.clone();
        cpu_system.ident.table_id = 1025;
        cpu_system.name = "cpu_system".to_string();
        manager
            .register_table_sync(RegisterTableRequest {
                catalog: DEFAULT_CATALOG_NAME.to_string(),
                schema: DEFAULT_SCHEMA_NAME.to_string(),
                table_name: cpu_system.name.clone(),
                table_id: cpu_system.table_id(),
                table: EmptyTable::from_table_info(&cpu_system),
            })
            .unwrap();

        let handler = Arc::new(TestPrometheusHandler {
            fused_series_planner: false,
            catalog_manager: manager,
            deny_operation: false,
            denied_table: None,
            metric_names: vec!["cpu_user".to_string(), "cpu_system".to_string()],
            label_metric_names: Vec::new(),
            label_lookups: Mutex::new(Vec::new()),
            label_value_metrics: Mutex::new(Vec::new()),
            queries: Mutex::new(Vec::new()),
            permission_batches: Mutex::new(Vec::new()),
            ordered_outputs: Mutex::new(Vec::new()),
            nocache: Mutex::new(Vec::new()),
            series_hosts: Vec::new(),
        });
        let state: PrometheusHandlerRef = handler.clone();
        let query_ctx = QueryContext::with(DEFAULT_CATALOG_NAME, DEFAULT_SCHEMA_NAME);
        let target_ctx = Arc::new(query_ctx.clone());
        let response = series_query(
            None,
            State(state),
            Query(SeriesQuery {
                matches: Matches(vec![r#"{__name__=~"cpu_.*"}"#.to_string()]),
                ..Default::default()
            }),
            Extension(query_ctx),
            OptionalForm(SeriesQuery::default()),
        )
        .await;

        assert!(
            response.status_code.is_none(),
            "status={:?}, error={:?}",
            response.status_code,
            response.error
        );
        let mut targets = handler
            .queries
            .lock()
            .unwrap()
            .iter()
            .map(|query| {
                let query = ParsedPromQuery::parse(
                    PromQuery {
                        query: query.clone(),
                        ..Default::default()
                    },
                    &target_ctx,
                )
                .unwrap();
                resolved_promql_targets(std::slice::from_ref(&query), &target_ctx)
                    .unwrap()
                    .pop()
                    .unwrap()
                    .table
            })
            .collect_vec();
        targets.sort_unstable();
        assert_eq!(vec!["cpu_system", "cpu_user"], targets);
    }

    #[tokio::test]
    async fn test_series_query_lists_each_series_once() {
        let table_info = prometheus_metric_table_info(1025, "http_requests_total");
        let handler: PrometheusHandlerRef = Arc::new(TestPrometheusHandler {
            fused_series_planner: false,
            catalog_manager: MemoryCatalogManager::new_with_table(EmptyTable::from_table_info(
                &table_info,
            )),
            deny_operation: false,
            denied_table: None,
            metric_names: Vec::new(),
            label_metric_names: Vec::new(),
            label_lookups: Mutex::new(Vec::new()),
            queries: Mutex::new(Vec::new()),
            permission_batches: Mutex::new(Vec::new()),
            ordered_outputs: Mutex::new(Vec::new()),
            nocache: Mutex::new(Vec::new()),
            // One row per evaluation step: `b` at one step, `a` at three. A NULL `host` and the
            // string `"Null"` are different series.
            series_hosts: vec![
                Some("a"),
                Some("b"),
                Some("a"),
                Some("a"),
                None,
                Some("Null"),
            ],
        });
        let response = series_query(
            None,
            State(handler),
            Query(SeriesQuery {
                matches: Matches(vec![
                    "http_requests_total".to_string(),
                    r#"http_requests_total{host=~"a|b"}"#.to_string(),
                ]),
                ..Default::default()
            }),
            Extension(QueryContext::with(
                DEFAULT_CATALOG_NAME,
                DEFAULT_SCHEMA_NAME,
            )),
            OptionalForm(SeriesQuery::default()),
        )
        .await;

        assert!(
            response.status_code.is_none(),
            "status={:?}, error={:?}",
            response.status_code,
            response.error
        );
        let PrometheusResponse::Series(series) = response.data else {
            panic!("expected series response");
        };
        let series_of = |host: &str| {
            HashMap::from([
                (Column::from("__name__"), "http_requests_total".to_string()),
                (Column::from("host"), host.to_string()),
            ])
        };
        assert_eq!(
            series,
            vec![
                HashMap::from([(Column::from("__name__"), "http_requests_total".to_string())]),
                series_of("Null"),
                series_of("a"),
                series_of("b"),
            ]
        );
    }

    #[test]
    fn test_retrieve_metric_name_and_result_type() {
        let test_cases = &[
            // Single metric cases
            TestCase {
                name: "simple metric",
                promql: "cpu_usage",
                expected_metric: Some("cpu_usage"),
                expected_type: ValueType::Vector,
                should_error: false,
            },
            TestCase {
                name: "metric with selector",
                promql: r#"cpu_usage{instance="localhost"}"#,
                expected_metric: Some("cpu_usage"),
                expected_type: ValueType::Vector,
                should_error: false,
            },
            TestCase {
                name: "metric with range selector",
                promql: "cpu_usage[5m]",
                expected_metric: Some("cpu_usage"),
                expected_type: ValueType::Matrix,
                should_error: false,
            },
            TestCase {
                name: "metric with __name__ matcher",
                promql: r#"{__name__="cpu_usage"}"#,
                expected_metric: Some("cpu_usage"),
                expected_type: ValueType::Vector,
                should_error: false,
            },
            TestCase {
                // A matcher that is not an equality selects several metrics, so the statement
                // names none of them and the plan names each series instead.
                name: "metric with __name__ regex matcher",
                promql: r#"{__name__=~"cpu.*"}"#,
                expected_metric: None,
                expected_type: ValueType::Vector,
                should_error: false,
            },
            TestCase {
                name: "scalar over a __name__ regex matcher",
                promql: r#"scalar({__name__=~"cpu.*"})"#,
                expected_metric: None,
                expected_type: ValueType::Scalar,
                should_error: false,
            },
            TestCase {
                name: "metric with unary operator",
                promql: "-cpu_usage",
                expected_metric: None,
                expected_type: ValueType::Vector,
                should_error: false,
            },
            // Aggregation and function cases
            TestCase {
                name: "topk preserves metric name",
                promql: "topk(1, cpu_usage)",
                expected_metric: Some("cpu_usage"),
                expected_type: ValueType::Vector,
                should_error: false,
            },
            TestCase {
                name: "bottomk preserves metric name",
                promql: "bottomk(1, cpu_usage)",
                expected_metric: Some("cpu_usage"),
                expected_type: ValueType::Vector,
                should_error: false,
            },
            TestCase {
                name: "topk without preserves metric name",
                promql: "topk without(host) (1, cpu_usage)",
                expected_metric: Some("cpu_usage"),
                expected_type: ValueType::Vector,
                should_error: false,
            },
            TestCase {
                name: "topk by preserves metric name",
                promql: "topk by(job) (1, cpu_usage)",
                expected_metric: Some("cpu_usage"),
                expected_type: ValueType::Vector,
                should_error: false,
            },
            TestCase {
                name: "limitk preserves metric name",
                promql: "limitk(1, cpu_usage)",
                expected_metric: Some("cpu_usage"),
                expected_type: ValueType::Vector,
                should_error: false,
            },
            TestCase {
                name: "topk does not restore folded metric name",
                promql: "topk(1, sum(cpu_usage))",
                expected_metric: None,
                expected_type: ValueType::Vector,
                should_error: false,
            },
            TestCase {
                name: "outer aggregate drops topk metric name",
                promql: "sum(topk(1, cpu_usage))",
                expected_metric: None,
                expected_type: ValueType::Vector,
                should_error: false,
            },
            TestCase {
                name: "ungrouped aggregate drops metric name",
                promql: "sum(cpu_usage)",
                expected_metric: None,
                expected_type: ValueType::Vector,
                should_error: false,
            },
            TestCase {
                name: "aggregate by non-name label drops metric name",
                promql: "sum by (job) (cpu_usage)",
                expected_metric: None,
                expected_type: ValueType::Vector,
                should_error: false,
            },
            TestCase {
                name: "aggregate without non-name label drops metric name",
                promql: "sum without (host) (cpu_usage)",
                expected_metric: None,
                expected_type: ValueType::Vector,
                should_error: false,
            },
            TestCase {
                name: "aggregate without empty label list drops metric name",
                promql: "sum without () (cpu_usage)",
                expected_metric: None,
                expected_type: ValueType::Vector,
                should_error: false,
            },
            TestCase {
                name: "aggregate without nonexistent label drops metric name",
                promql: "sum without (nonexistent) (cpu_usage)",
                expected_metric: None,
                expected_type: ValueType::Vector,
                should_error: false,
            },
            TestCase {
                name: "aggregate by name and job keeps metric name",
                promql: "sum by (__name__, job) (cpu_usage)",
                expected_metric: Some("cpu_usage"),
                expected_type: ValueType::Vector,
                should_error: false,
            },
            TestCase {
                name: "minimum without host drops metric name",
                promql: "min without (host) (cpu_usage)",
                expected_metric: None,
                expected_type: ValueType::Vector,
                should_error: false,
            },
            TestCase {
                name: "aggregate without name drops metric name",
                promql: "sum without (__name__) (cpu_usage)",
                expected_metric: None,
                expected_type: ValueType::Vector,
                should_error: false,
            },
            TestCase {
                name: "ungrouped average drops metric name",
                promql: "avg(cpu_usage)",
                expected_metric: None,
                expected_type: ValueType::Vector,
                should_error: false,
            },
            TestCase {
                name: "nested ungrouped aggregate drops metric name",
                promql: "sum(sum by (job) (cpu_usage))",
                expected_metric: None,
                expected_type: ValueType::Vector,
                should_error: false,
            },
            TestCase {
                name: "complex aggregation",
                promql: r#"sum by (instance) (cpu_usage{job="node"})"#,
                expected_metric: None,
                expected_type: ValueType::Vector,
                should_error: false,
            },
            TestCase {
                name: "complex aggregation",
                promql: r#"sum by (__name__) (cpu_usage{job="node"})"#,
                expected_metric: Some("cpu_usage"),
                expected_type: ValueType::Vector,
                should_error: false,
            },
            TestCase {
                name: "grouping by name preserves equality metric name",
                promql: r#"sum by (__name__) ({__name__="alpha_total"})"#,
                expected_metric: Some("alpha_total"),
                expected_type: ValueType::Vector,
                should_error: false,
            },
            TestCase {
                name: "aggregate without instance drops metric name",
                promql: r#"sum without (instance) (cpu_usage{job="node"})"#,
                expected_metric: None,
                expected_type: ValueType::Vector,
                should_error: false,
            },
            // Same metric binary operations
            TestCase {
                name: "same metric addition",
                promql: "cpu_usage + cpu_usage",
                expected_metric: None,
                expected_type: ValueType::Vector,
                should_error: false,
            },
            TestCase {
                name: "metric with scalar addition",
                promql: r#"sum(rate(cpu_usage{job="node"}[5m])) + 100"#,
                expected_metric: None,
                expected_type: ValueType::Vector,
                should_error: false,
            },
            // Multiple metrics cases
            TestCase {
                name: "different metrics addition",
                promql: "cpu_usage + memory_usage",
                expected_metric: None,
                expected_type: ValueType::Vector,
                should_error: false,
            },
            TestCase {
                name: "different metrics subtraction",
                promql: "network_in - network_out",
                expected_metric: None,
                expected_type: ValueType::Vector,
                should_error: false,
            },
            // Unless operator cases
            TestCase {
                name: "unless with different metrics",
                promql: "cpu_usage unless memory_usage",
                expected_metric: Some("cpu_usage"),
                expected_type: ValueType::Vector,
                should_error: false,
            },
            TestCase {
                name: "unless with same metric",
                promql: "cpu_usage unless cpu_usage",
                expected_metric: Some("cpu_usage"),
                expected_type: ValueType::Vector,
                should_error: false,
            },
            // Arithmetic operators always drop the metric name.
            TestCase {
                name: "arithmetic between metrics",
                promql: "a + b",
                expected_metric: None,
                expected_type: ValueType::Vector,
                should_error: false,
            },
            TestCase {
                name: "arithmetic with scalar",
                promql: "a * 2",
                expected_metric: None,
                expected_type: ValueType::Vector,
                should_error: false,
            },
            // Comparisons keep the metric name from the side whose labels the
            // result carries, i.e. the "many" side of the match: normally the
            // left operand, but `group_right` takes it from the right operand and
            // a scalar left operand leaves the vector on the right. The name is
            // dropped when the comparison returns a bool or is a one-to-one
            // `on(...)` match that does not keep `__name__` or an `ignoring(...)`
            // match that excludes it. A `group_left`/`group_right` modifier does
            // not reduce the labels, so the name is kept.
            TestCase {
                name: "bool comparison between metrics",
                promql: "a > bool b",
                expected_metric: None,
                expected_type: ValueType::Vector,
                should_error: false,
            },
            TestCase {
                name: "bool comparison with scalar",
                promql: "a > bool 0.5",
                expected_metric: None,
                expected_type: ValueType::Vector,
                should_error: false,
            },
            TestCase {
                name: "comparison with scalar",
                promql: "a > 0.5",
                expected_metric: Some("a"),
                expected_type: ValueType::Vector,
                should_error: false,
            },
            TestCase {
                name: "comparison with scalar on the left",
                promql: "0.5 < a",
                expected_metric: Some("a"),
                expected_type: ValueType::Vector,
                should_error: false,
            },
            TestCase {
                name: "equality comparison with scalar",
                promql: "up == 0",
                expected_metric: Some("up"),
                expected_type: ValueType::Vector,
                should_error: false,
            },
            TestCase {
                name: "comparison between metrics",
                promql: "a > b",
                expected_metric: Some("a"),
                expected_type: ValueType::Vector,
                should_error: false,
            },
            TestCase {
                name: "comparison with ignoring",
                promql: "a > ignoring(x) b",
                expected_metric: Some("a"),
                expected_type: ValueType::Vector,
                should_error: false,
            },
            TestCase {
                name: "comparison with ignoring __name__",
                promql: "a > ignoring(__name__) b",
                expected_metric: None,
                expected_type: ValueType::Vector,
                should_error: false,
            },
            TestCase {
                name: "comparison with ignoring __name__ and group_left",
                promql: "a > ignoring(__name__) group_left b",
                expected_metric: Some("a"),
                expected_type: ValueType::Vector,
                should_error: false,
            },
            TestCase {
                name: "comparison with ignoring __name__ and group_right",
                promql: "a > ignoring(__name__) group_right b",
                expected_metric: Some("b"),
                expected_type: ValueType::Vector,
                should_error: false,
            },
            TestCase {
                name: "unless with ignoring __name__",
                promql: "a unless ignoring(__name__) b",
                expected_metric: Some("a"),
                expected_type: ValueType::Vector,
                should_error: false,
            },
            TestCase {
                name: "comparison with on",
                promql: "a > on(x) b",
                expected_metric: None,
                expected_type: ValueType::Vector,
                should_error: false,
            },
            TestCase {
                name: "comparison with on keeping __name__",
                promql: "a > on(__name__) b",
                expected_metric: Some("a"),
                expected_type: ValueType::Vector,
                should_error: false,
            },
            TestCase {
                name: "comparison with on and group_left",
                promql: "a > on(x) group_left b",
                expected_metric: Some("a"),
                expected_type: ValueType::Vector,
                should_error: false,
            },
            TestCase {
                name: "comparison with on and group_right",
                promql: "a > on(x) group_right b",
                expected_metric: Some("b"),
                expected_type: ValueType::Vector,
                should_error: false,
            },
            // Subquery cases
            TestCase {
                name: "basic subquery",
                promql: "cpu_usage[5m:1m]",
                expected_metric: Some("cpu_usage"),
                expected_type: ValueType::Matrix,
                should_error: false,
            },
            TestCase {
                name: "subquery with multiple metrics",
                promql: "(cpu_usage + memory_usage)[5m:1m]",
                expected_metric: None,
                expected_type: ValueType::Matrix,
                should_error: false,
            },
            // Literal values
            TestCase {
                name: "scalar value",
                promql: "42",
                expected_metric: None,
                expected_type: ValueType::Scalar,
                should_error: false,
            },
            TestCase {
                name: "scalar of a metric",
                promql: "scalar(cpu_usage)",
                expected_metric: None,
                expected_type: ValueType::Scalar,
                should_error: false,
            },
            TestCase {
                name: "string literal",
                promql: r#""hello world""#,
                expected_metric: None,
                expected_type: ValueType::String,
                should_error: false,
            },
            // Error cases
            TestCase {
                name: "invalid syntax",
                promql: "cpu_usage{invalid=",
                expected_metric: None,
                expected_type: ValueType::Vector,
                should_error: true,
            },
            TestCase {
                name: "empty query",
                promql: "",
                expected_metric: None,
                expected_type: ValueType::Vector,
                should_error: true,
            },
            TestCase {
                name: "malformed brackets",
                promql: "cpu_usage[5m",
                expected_metric: None,
                expected_type: ValueType::Vector,
                should_error: true,
            },
        ];

        for test_case in test_cases {
            let result = promql_parser::parser::parse(test_case.promql)
                .map(|expr| retrieve_metric_name_and_result_type(&expr));

            if test_case.should_error {
                assert!(
                    result.is_err(),
                    "Test '{}' should have failed but succeeded with: {:?}",
                    test_case.name,
                    result
                );
            } else {
                let (metric_name, value_type) = result.unwrap_or_else(|e| {
                    panic!(
                        "Test '{}' should have succeeded but failed with error: {}",
                        test_case.name, e
                    )
                });

                let expected_metric_name = test_case.expected_metric.map(|s| s.to_string());
                assert_eq!(
                    metric_name, expected_metric_name,
                    "Test '{}': metric name mismatch. Expected: {:?}, Got: {:?}",
                    test_case.name, expected_metric_name, metric_name
                );

                assert_eq!(
                    value_type, test_case.expected_type,
                    "Test '{}': value type mismatch. Expected: {:?}, Got: {:?}",
                    test_case.name, test_case.expected_type, value_type
                );
            }
        }
    }

    #[tokio::test]
    async fn test_get_all_column_names_uses_tag_columns() {
        let schema = Arc::new(Schema::new(vec![
            ColumnSchema::new(
                "greptime_timestamp",
                ConcreteDataType::timestamp_millisecond_datatype(),
                false,
            )
            .with_time_index(true),
            ColumnSchema::new("host", ConcreteDataType::string_datatype(), false),
            ColumnSchema::new("region", ConcreteDataType::string_datatype(), false),
            ColumnSchema::new("value", ConcreteDataType::float64_datatype(), true),
            ColumnSchema::new(
                DATA_SCHEMA_TSID_COLUMN_NAME,
                ConcreteDataType::uint64_datatype(),
                true,
            ),
        ]));
        let mut options = TableOptions::default();
        options.extra_options.insert(
            LOGICAL_TABLE_METADATA_KEY.to_string(),
            "physical_metrics".to_string(),
        );
        let meta = TableMetaBuilder::empty()
            .schema(schema)
            .primary_key_indices(vec![1, 2, 4])
            .engine("metric".to_string())
            .next_column_id(5)
            .options(options)
            .build()
            .unwrap();
        let table_info = TableInfoBuilder::default()
            .table_id(1024)
            .table_version(0 as TableVersion)
            .name("cpu_usage")
            .catalog_name(DEFAULT_CATALOG_NAME)
            .schema_name(DEFAULT_SCHEMA_NAME)
            .table_type(TableType::Base)
            .meta(meta)
            .build()
            .unwrap();
        let manager =
            MemoryCatalogManager::new_with_table(EmptyTable::from_table_info(&table_info));

        let physical_schema = Arc::new(Schema::new(vec![
            ColumnSchema::new(
                "greptime_timestamp",
                ConcreteDataType::timestamp_millisecond_datatype(),
                false,
            )
            .with_time_index(true),
            ColumnSchema::new(
                "physical_only_tag",
                ConcreteDataType::string_datatype(),
                false,
            ),
            ColumnSchema::new(
                "physical_only_value",
                ConcreteDataType::float64_datatype(),
                true,
            ),
        ]));
        let mut physical_options = TableOptions::default();
        physical_options.extra_options.insert(
            store_api::metric_engine_consts::PHYSICAL_TABLE_METADATA_KEY.to_string(),
            String::new(),
        );
        let physical_meta = TableMetaBuilder::empty()
            .schema(physical_schema)
            .primary_key_indices(vec![1])
            .engine("metric".to_string())
            .next_column_id(3)
            .options(physical_options)
            .build()
            .unwrap();
        let physical_table_info = TableInfoBuilder::default()
            .table_id(1025)
            .table_version(0 as TableVersion)
            .name("physical_metrics")
            .catalog_name(DEFAULT_CATALOG_NAME)
            .schema_name(DEFAULT_SCHEMA_NAME)
            .table_type(TableType::Base)
            .meta(physical_meta)
            .build()
            .unwrap();
        let physical_table = EmptyTable::from_table_info(&physical_table_info);
        manager
            .register_table_sync(RegisterTableRequest {
                catalog: DEFAULT_CATALOG_NAME.to_string(),
                schema: DEFAULT_SCHEMA_NAME.to_string(),
                table_name: "physical_metrics".to_string(),
                table_id: 1025,
                table: physical_table,
            })
            .unwrap();
        let manager: CatalogManagerRef = manager;

        let (labels, table_names) =
            get_all_column_names(DEFAULT_CATALOG_NAME, DEFAULT_SCHEMA_NAME, &manager)
                .await
                .unwrap();

        assert_eq!(
            labels,
            HashSet::from(["host".to_string(), "region".to_string()])
        );
        assert_eq!(table_names, vec!["cpu_usage"]);

        let query_ctx = Arc::new(QueryContext::with(
            DEFAULT_CATALOG_NAME,
            DEFAULT_SCHEMA_NAME,
        ));
        let handler = metadata_test_handler(manager.clone());
        for selector in ["cpu_usage", r#"{__name__=~"cpu.*"}"#] {
            assert_eq!(
                retrieve_schema_names(&query_ctx, &handler, vec![selector.to_string()])
                    .await
                    .unwrap(),
                vec![DEFAULT_SCHEMA_NAME]
            );
        }
        assert!(
            retrieve_schema_names(&query_ctx, &handler, vec![])
                .await
                .unwrap()
                .contains(&DEFAULT_SCHEMA_NAME.to_string())
        );
        for selectors in [
            vec!["physical_metrics".to_string()],
            vec!["missing".to_string(), "physical_metrics".to_string()],
        ] {
            assert!(
                retrieve_schema_names(&query_ctx, &handler, selectors)
                    .await
                    .unwrap()
                    .is_empty()
            );
        }

        assert_eq!(
            vec!["cpu_usage".to_string()],
            retrieve_table_names(
                &query_ctx,
                manager.clone(),
                vec!["missing".to_string(), r#"{__name__=~"cpu.*"}"#.to_string(),],
            )
            .await
            .unwrap()
        );
        assert!(
            retrieve_table_names(
                &query_ctx,
                manager.clone(),
                vec!["cpu_usage".to_string(), "{".to_string()],
            )
            .await
            .is_err()
        );

        let fields =
            retrieve_field_names(&query_ctx, &handler, vec!["physical_metrics".to_string()])
                .await
                .unwrap();
        assert!(fields.is_empty());
        let fields = retrieve_field_names(&query_ctx, &handler, vec![])
            .await
            .unwrap();
        assert_eq!(fields, HashSet::from(["value".to_string()]));
    }

    #[tokio::test]
    async fn test_exemplar_table_is_hidden_from_metadata() {
        use common_catalog::consts::METRICS_EXEMPLARS_TABLE;
        use common_query::prelude::{EXEMPLAR_METRIC_COLUMN, greptime_exemplar_labels};
        use datatypes::types::json_type::JsonNativeType;

        let manager = MemoryCatalogManager::with_default_setup();
        for (id, name, tag, field, data_type) in [
            (
                1024,
                "cpu_usage",
                "host",
                "value",
                ConcreteDataType::float64_datatype(),
            ),
            (
                1025,
                METRICS_EXEMPLARS_TABLE,
                EXEMPLAR_METRIC_COLUMN,
                greptime_exemplar_labels(),
                ConcreteDataType::json2(JsonNativeType::Null),
            ),
        ] {
            let mut info = test_table_info(
                id,
                name,
                DEFAULT_SCHEMA_NAME,
                DEFAULT_CATALOG_NAME,
                Arc::new(Schema::new(vec![
                    ColumnSchema::new(tag, ConcreteDataType::string_datatype(), true),
                    ColumnSchema::new(field, data_type, true),
                ])),
            );
            info.meta.primary_key_indices = vec![0];
            manager
                .register_table_sync(RegisterTableRequest {
                    catalog: DEFAULT_CATALOG_NAME.to_string(),
                    schema: DEFAULT_SCHEMA_NAME.to_string(),
                    table_name: name.to_string(),
                    table_id: id,
                    table: EmptyTable::from_table_info(&info),
                })
                .unwrap();
        }
        let manager: CatalogManagerRef = manager;
        let handler: PrometheusHandlerRef = Arc::new(TestPrometheusHandler {
            fused_series_planner: false,
            catalog_manager: manager.clone(),
            deny_operation: false,
            denied_table: Some(METRICS_EXEMPLARS_TABLE),
            metric_names: Vec::new(),
            label_metric_names: Vec::new(),
            label_lookups: Mutex::new(Vec::new()),
            label_value_metrics: Mutex::new(Vec::new()),
            queries: Mutex::new(Vec::new()),
            permission_batches: Mutex::new(Vec::new()),
            ordered_outputs: Mutex::new(Vec::new()),
            nocache: Mutex::new(Vec::new()),
            series_hosts: Vec::new(),
        });
        let ctx = QueryContext::with(DEFAULT_CATALOG_NAME, DEFAULT_SCHEMA_NAME);
        let response = labels_query(
            None,
            State(handler.clone()),
            Query(LabelsQuery::default()),
            Extension(ctx.fork()),
            OptionalForm(LabelsQuery::default()),
        )
        .await;
        assert_eq!(None, response.status_code, "{:?}", response.error);
        assert_eq!(
            response.data,
            PrometheusResponse::Labels(vec![METRIC_NAME_LABEL.into(), "host".into()])
        );

        let targets = ["cpu_usage", METRICS_EXEMPLARS_TABLE].map(|name| {
            PermissionTableTarget::new(DEFAULT_CATALOG_NAME, DEFAULT_SCHEMA_NAME, name)
        });
        assert_eq!(
            get_target_column_names(&targets, &manager, &ctx)
                .await
                .unwrap(),
            HashSet::from(["host".to_string()])
        );

        let exemplar_selector = format!(r#"{{__name__=~"{METRICS_EXEMPLARS_TABLE}"}}"#);
        let mixed_selector = format!(r#"{{__name__=~"cpu_usage|{METRICS_EXEMPLARS_TABLE}"}}"#);
        for (label, selectors, expected) in [
            (FIELD_NAME_LABEL, vec![], vec!["value"]),
            (FIELD_NAME_LABEL, vec!["cpu_usage"], vec!["value"]),
            (
                FIELD_NAME_LABEL,
                vec![mixed_selector.as_str()],
                vec!["value"],
            ),
            (FIELD_NAME_LABEL, vec![METRICS_EXEMPLARS_TABLE], vec![]),
            (FIELD_NAME_LABEL, vec![exemplar_selector.as_str()], vec![]),
            ("__schema__", vec![METRICS_EXEMPLARS_TABLE], vec![]),
            ("__schema__", vec![exemplar_selector.as_str()], vec![]),
            (
                "__schema__",
                vec![mixed_selector.as_str()],
                vec![DEFAULT_SCHEMA_NAME],
            ),
        ] {
            let response = label_values_query(
                None,
                State(handler.clone()),
                Path(label.to_string()),
                Extension(ctx.fork()),
                Query(LabelValueQuery {
                    matches: Matches(selectors.iter().map(|value| value.to_string()).collect()),
                    ..Default::default()
                }),
            )
            .await;
            assert_eq!(None, response.status_code, "{:?}", response.error);
            assert_eq!(
                response.data,
                PrometheusResponse::LabelValues(expected.into_iter().map(String::from).collect()),
                "label={label}, selectors={selectors:?}",
            );
        }
    }

    #[tokio::test]
    async fn test_get_target_column_names_uses_selected_schema() {
        let manager = MemoryCatalogManager::with_default_setup();
        manager
            .register_schema_sync(RegisterSchemaRequest {
                catalog: DEFAULT_CATALOG_NAME.to_string(),
                schema: "private".to_string(),
            })
            .unwrap();

        for (schema_name, tag_name, table_id) in [
            (DEFAULT_SCHEMA_NAME, "public_tag", 2048),
            ("private", "private_tag", 2049),
        ] {
            let schema = Arc::new(Schema::new(vec![
                ColumnSchema::new(
                    "greptime_timestamp",
                    ConcreteDataType::timestamp_millisecond_datatype(),
                    false,
                )
                .with_time_index(true),
                ColumnSchema::new(tag_name, ConcreteDataType::string_datatype(), false),
                ColumnSchema::new("value", ConcreteDataType::float64_datatype(), true),
            ]));
            let meta = TableMetaBuilder::empty()
                .schema(schema)
                .primary_key_indices(vec![1])
                .engine("metric".to_string())
                .next_column_id(3)
                .build()
                .unwrap();
            let table_info = TableInfoBuilder::default()
                .table_id(table_id)
                .table_version(0 as TableVersion)
                .name("cpu")
                .catalog_name(DEFAULT_CATALOG_NAME)
                .schema_name(schema_name)
                .table_type(TableType::Base)
                .meta(meta)
                .build()
                .unwrap();
            manager
                .register_table_sync(RegisterTableRequest {
                    catalog: DEFAULT_CATALOG_NAME.to_string(),
                    schema: schema_name.to_string(),
                    table_name: "cpu".to_string(),
                    table_id,
                    table: EmptyTable::from_table_info(&table_info),
                })
                .unwrap();
        }

        let query_ctx = Arc::new(QueryContext::with(
            DEFAULT_CATALOG_NAME,
            DEFAULT_SCHEMA_NAME,
        ));
        let queries = [ParsedPromQuery::parse(
            PromQuery {
                query: r#"{__name__="cpu",__schema__="private"}"#.to_string(),
                ..Default::default()
            },
            &query_ctx,
        )
        .unwrap()];
        let targets = resolved_promql_targets(&queries, &query_ctx).unwrap();
        let manager: CatalogManagerRef = manager;

        assert_eq!(
            get_target_column_names(&targets, &manager, &query_ctx)
                .await
                .unwrap(),
            HashSet::from(["private_tag".to_string()])
        );
    }

    #[test]
    fn test_metric_name_discovery_uses_selected_schema() {
        let expr =
            promql_parser::parser::parse(r#"{__name__=~"cpu.*",__database__="private"}"#).unwrap();
        let discovery = find_metric_name_not_equal_matchers(&expr).unwrap().unwrap();

        assert_eq!(discovery.schema.as_deref(), Some("private"));
        assert_eq!(discovery.name_matchers.len(), 1);
        assert_eq!(discovery.name_matchers[0].value, "cpu.*");
        assert!(matches!(discovery.name_matchers[0].op, MatchOp::Re(_)));

        let expr = promql_parser::parser::parse(
            r#"{__name__=~"cpu.*",__database__="private",__schema__="public"}"#,
        )
        .unwrap();
        let discovery = find_metric_name_not_equal_matchers(&expr).unwrap().unwrap();
        assert_eq!(discovery.schema.as_deref(), Some("public"));
    }

    #[test]
    fn test_is_bare_selector_strips_parentheses() {
        for (promql, bare) in [
            (r#"{__name__=~"cpu_.*"}"#, true),
            (r#"({__name__=~"cpu_.*"})"#, true),
            (r#"{__name__=~"cpu_.*"}[5m]"#, true),
            (r#"(({__name__=~"cpu_.*"}[5m]))"#, true),
            ("cpu_usage", true),
            (r#"sum({__name__=~"cpu_.*"})"#, false),
            (r#"scalar({__name__=~"cpu_.*"})"#, false),
            (r#"-{__name__=~"cpu_.*"}"#, false),
            (r#"denied + {__name__=~"cpu_.*"}"#, false),
            (r#"(sum({__name__=~"cpu_.*"}))"#, false),
        ] {
            let expr = promql_parser::parser::parse(promql).unwrap();
            assert_eq!(bare, is_bare_selector(&expr), "{promql}");
        }
    }

    #[test]
    fn test_metric_name_discovery_rejects_unsafe_selector_shapes() {
        for promql in [
            r#"{__name__="denied",__name__=~"no_such_.*"}"#,
            r#"{__name__=~"cpu.*" or job="api"}"#,
        ] {
            let expr = promql_parser::parser::parse(promql).unwrap();
            assert!(
                find_metric_name_not_equal_matchers(&expr)
                    .unwrap()
                    .is_none(),
                "{promql}"
            );
        }

        let expr = promql_parser::parser::parse(r#"{__name__=~"cpu.*" or job="api"}"#).unwrap();
        assert_eq!(
            (PermissionTableTargets::Resolved(vec![]), 1),
            static_promql_targets(&expr, &QueryContext::arc()).unwrap()
        );

        let expr =
            promql_parser::parser::parse(r#"allowed{job="api" or instance="host"}"#).unwrap();
        assert_eq!(
            (
                PermissionTableTargets::Resolved(vec![PermissionTableTarget::new(
                    "greptime", "public", "allowed",
                )]),
                0,
            ),
            static_promql_targets(&expr, &QueryContext::arc()).unwrap()
        );
    }

    #[test]
    fn test_metric_name_discovery_ignores_or_matchers_on_named_selector() {
        let expr = promql_parser::parser::parse(
            r#"{__name__=~"cpu.*"} + allowed{job="api" or instance="host"}"#,
        )
        .unwrap();

        let discovery = find_metric_name_not_equal_matchers(&expr).unwrap().unwrap();
        assert_eq!(discovery.name_matchers[0].value, "cpu.*");
    }

    #[test]
    fn test_retrieve_exact_metric_name_from_selector() {
        assert_eq!(
            retrieve_exact_metric_name_from_promql(r#"cpu{host="a"}"#).as_deref(),
            Some("cpu")
        );
        assert_eq!(
            retrieve_exact_metric_name_from_promql(r#"{__name__="cpu",host="a"}"#).as_deref(),
            Some("cpu")
        );
        assert!(retrieve_exact_metric_name_from_promql(r#"{__name__=~"cpu.*"}"#).is_none());
    }

    #[test]
    fn test_expand_metric_name_queries_preserves_schema_matcher() {
        let query = PromQuery {
            query: r#"{__name__=~"cpu.*",__database__="private"}"#.to_string(),
            ..Default::default()
        };
        let ctx = QueryContext::arc();
        let query = ParsedPromQuery::parse(query, &ctx).unwrap();
        let queries = expand_metric_name_queries(
            &query,
            vec!["cpu_user".to_string(), "cpu_system".to_string()],
        );

        assert_eq!(queries.len(), 2);
        for (query, metric_name) in queries.iter().zip(["cpu_user", "cpu_system"]) {
            let PromqlExpr::VectorSelector(selector) = query.expr() else {
                panic!("expected vector selector");
            };
            assert!(selector.matchers.matchers.iter().any(|matcher| {
                matcher.name == METRIC_NAME
                    && matcher.op == MatchOp::Equal
                    && matcher.value == metric_name
            }));
            assert!(selector.matchers.matchers.iter().any(|matcher| {
                matcher.name == "__database__"
                    && matcher.op == MatchOp::Equal
                    && matcher.value == "private"
            }));
        }
    }

    #[test]
    fn test_expand_metric_name_queries_preserves_exact_selector() {
        let query = PromQuery {
            query: r#"denied + {__name__=~"cpu.*"}"#.to_string(),
            ..Default::default()
        };
        let ctx = QueryContext::arc();
        let query = ParsedPromQuery::parse(query, &ctx).unwrap();
        let queries = expand_metric_name_queries(&query, vec!["cpu_user".to_string()]);

        assert_eq!(queries.len(), 1);
        let expanded = queries[0].expr();
        let ctx = Arc::new(QueryContext::with("greptime", "public"));
        let (PermissionTableTargets::Resolved(mut targets), unresolved_selectors) =
            static_promql_targets(expanded, &ctx).unwrap()
        else {
            panic!("expected resolved targets");
        };
        assert_eq!(unresolved_selectors, 0);
        targets.sort_unstable_by(|left, right| left.table.cmp(&right.table));
        assert_eq!(
            targets,
            vec![
                PermissionTableTarget::new("greptime", "public", "cpu_user"),
                PermissionTableTarget::new("greptime", "public", "denied"),
            ]
        );
    }

    #[test]
    fn test_static_promql_targets_keep_exact_selector_during_discovery() {
        let expr = promql_parser::parser::parse(
            r#"denied + {__name__=~"no_match_.*",__schema__="private"}"#,
        )
        .unwrap();
        let ctx = Arc::new(QueryContext::with("greptime", "public"));

        assert_eq!(
            static_promql_targets(&expr, &ctx).unwrap(),
            (
                PermissionTableTargets::resolved(vec![PermissionTableTarget::new(
                    "greptime", "public", "denied",
                )]),
                1,
            )
        );
    }

    #[test]
    fn test_static_promql_targets_count_unresolved_selectors() {
        let expr =
            promql_parser::parser::parse(r#"{__name__=~"no_such_metric"} or {job="api"}"#).unwrap();
        let ctx = Arc::new(QueryContext::with("greptime", "public"));

        assert_eq!(
            static_promql_targets(&expr, &ctx).unwrap(),
            (PermissionTableTargets::resolved(Vec::new()), 2)
        );
    }

    #[test]
    fn test_record_batches_to_labels_name_accepts_native_histogram_value() {
        let schema = Arc::new(Schema::new(vec![
            ColumnSchema::new("host", ConcreteDataType::string_datatype(), false),
            ColumnSchema::new(
                greptime_native_histogram(),
                native_histogram_value_type().clone(),
                true,
            ),
        ]));
        let batch = RecordBatch::new_empty(schema.clone());
        let batches = RecordBatches::try_new(schema.clone(), vec![batch]).unwrap();
        let mut labels = HashSet::new();

        record_batches_to_labels_name(batches, &mut labels).unwrap();

        assert!(labels.is_empty());

        let histogram = NativeHistogram {
            schema: 0,
            zero_threshold: 0.001,
            sum: 1.0,
            reset_hint: CounterResetHint::Unknown,
            start_timestamp: None,
            custom_values: vec![],
            positive_spans: vec![],
            negative_spans: vec![],
            count: 1.0,
            zero_count: 1.0,
            positive_buckets: vec![],
            negative_buckets: vec![],
        };
        let histogram_array = build_histogram_array(&[Some(histogram)]);
        let histogram_array = histogram_array
            .as_any()
            .downcast_ref::<arrow::array::StructArray>()
            .unwrap()
            .clone();
        let ConcreteDataType::Struct(histogram_type) = native_histogram_value_type().clone() else {
            unreachable!("native histogram type must be a struct")
        };
        let batch = RecordBatch::new(
            schema.clone(),
            vec![
                Arc::new(StringVector::from(vec![Some("localhost")])) as _,
                Arc::new(StructVector::try_new(histogram_type, histogram_array).unwrap()) as _,
            ],
        )
        .unwrap();
        let batches = RecordBatches::try_new(schema, vec![batch]).unwrap();

        record_batches_to_labels_name(batches, &mut labels).unwrap();

        assert_eq!(
            labels,
            HashSet::from(["host".to_string(), greptime_native_histogram().to_string(),])
        );
    }

    #[test]
    fn test_record_batches_to_series_omits_null_tags() {
        let schema = Arc::new(Schema::new(vec![
            ColumnSchema::new("job", ConcreteDataType::string_datatype(), true),
            ColumnSchema::new("az", ConcreteDataType::string_datatype(), true),
        ]));
        let batch = RecordBatch::new(
            schema.clone(),
            vec![
                Arc::new(StringVector::from(vec![Some("late"), None])) as _,
                Arc::new(StringVector::from(vec![None::<&str>, None])) as _,
            ],
        )
        .unwrap();
        let batches = RecordBatches::try_new(schema, vec![batch]).unwrap();
        let tag_columns = HashSet::from(["job".to_string(), "az".to_string()]);
        let mut series = Vec::new();

        record_batches_to_series(batches, &mut series, "series_api", &tag_columns).unwrap();

        assert_eq!(
            series,
            vec![
                HashMap::from([
                    (Column::from("__name__"), "series_api".to_string()),
                    (Column::from("job"), "late".to_string()),
                ]),
                HashMap::from([(Column::from("__name__"), "series_api".to_string())]),
            ]
        );
    }

    fn prometheus_metric_table_info(table_id: u32, name: &str) -> TableInfo {
        let schema = Arc::new(Schema::new(vec![
            ColumnSchema::new(
                "greptime_timestamp",
                ConcreteDataType::timestamp_millisecond_datatype(),
                false,
            )
            .with_time_index(true),
            ColumnSchema::new("host", ConcreteDataType::string_datatype(), false),
            ColumnSchema::new("value", ConcreteDataType::float64_datatype(), true),
        ]));
        let mut options = TableOptions::default();
        options.extra_options.insert(
            LOGICAL_TABLE_METADATA_KEY.to_string(),
            "greptime_physical_table".to_string(),
        );
        options
            .extra_options
            .insert(SEMANTIC_METRIC_TYPE.to_string(), "counter".to_string());
        options
            .extra_options
            .insert(SEMANTIC_METRIC_UNIT.to_string(), "By".to_string());
        let meta = TableMetaBuilder::empty()
            .schema(schema)
            .primary_key_indices(vec![1])
            .engine("metric".to_string())
            .next_column_id(3)
            .options(options)
            .build()
            .unwrap();

        TableInfoBuilder::default()
            .table_id(table_id)
            .table_version(0 as TableVersion)
            .name(name)
            .catalog_name(DEFAULT_CATALOG_NAME)
            .schema_name(DEFAULT_SCHEMA_NAME)
            .table_type(TableType::Base)
            .meta(meta)
            .build()
            .unwrap()
    }

    #[tokio::test]
    async fn test_retrieve_metric_metadata_uses_semantic_options() {
        let table_info = prometheus_metric_table_info(1025, "http_requests_total");
        let manager: CatalogManagerRef =
            MemoryCatalogManager::new_with_table(EmptyTable::from_table_info(&table_info));
        let query_ctx = QueryContext::with(DEFAULT_CATALOG_NAME, DEFAULT_SCHEMA_NAME);

        let metadata = retrieve_metric_metadata(&query_ctx, manager, &MetadataQuery::default())
            .await
            .unwrap();

        assert_eq!(
            metadata.get("http_requests_total"),
            Some(&vec![PromMetadata {
                metric_type: "counter".to_string(),
                unit: "bytes".to_string(),
                help: String::new(),
            }])
        );

        for (ucum, openmetrics) in [
            ("1", "ratios"),
            ("ms", "milliseconds"),
            ("m/s", "meters_per_second"),
            ("USD", "USD"),
        ] {
            let mut table_info = table_info.clone();
            table_info
                .meta
                .options
                .extra_options
                .insert(SEMANTIC_METRIC_UNIT.to_string(), ucum.to_string());
            assert_eq!(
                prometheus_metadata_from_table(&table_info).unit,
                openmetrics
            );
        }

        for (metric_type, temporality, expected) in [
            ("updown_counter", None, "gauge"),
            ("gauge_histogram", None, "gaugehistogram"),
            ("summary", None, "summary"),
            ("mixed", None, "unknown"),
            ("counter", Some("delta"), "unknown"),
            ("histogram", Some("delta"), "unknown"),
            ("counter", Some("mixed"), "unknown"),
            ("histogram", Some("mixed"), "unknown"),
            ("updown_counter", Some("mixed"), "unknown"),
        ] {
            let mut table_info = table_info.clone();
            table_info
                .meta
                .options
                .extra_options
                .insert(SEMANTIC_METRIC_TYPE.to_string(), metric_type.to_string());
            if let Some(temporality) = temporality {
                table_info.meta.options.extra_options.insert(
                    SEMANTIC_METRIC_TEMPORALITY.to_string(),
                    temporality.to_string(),
                );
            }
            assert_eq!(
                prometheus_metadata_from_table(&table_info).metric_type,
                expected
            );
        }
    }

    #[tokio::test]
    async fn test_metadata_query_checks_permissions_and_filters_tables() {
        let allowed = prometheus_metric_table_info(1025, "allowed");
        let denied = prometheus_metric_table_info(1026, "denied");
        let manager = MemoryCatalogManager::new_with_table(EmptyTable::from_table_info(&allowed));
        manager
            .register_table_sync(RegisterTableRequest {
                catalog: DEFAULT_CATALOG_NAME.to_string(),
                schema: DEFAULT_SCHEMA_NAME.to_string(),
                table_name: denied.name.clone(),
                table_id: denied.table_id(),
                table: EmptyTable::from_table_info(&denied),
            })
            .unwrap();
        let query_ctx = QueryContext::with(DEFAULT_CATALOG_NAME, DEFAULT_SCHEMA_NAME);

        let metadata = retrieve_metric_metadata(
            &query_ctx,
            manager.clone(),
            &MetadataQuery {
                metric: Some("allowed".to_string()),
                ..Default::default()
            },
        )
        .await
        .unwrap();
        assert_eq!(metadata.len(), 1);
        assert!(metadata.contains_key("allowed"));

        let response = metadata_query(
            None,
            State(Arc::new(TestPrometheusHandler {
                fused_series_planner: false,
                catalog_manager: manager.clone(),
                deny_operation: true,
                denied_table: None,
                metric_names: Vec::new(),
                label_metric_names: Vec::new(),
                label_lookups: Mutex::new(Vec::new()),
                label_value_metrics: Mutex::new(Vec::new()),
                queries: Mutex::new(Vec::new()),
                permission_batches: Mutex::new(Vec::new()),
                ordered_outputs: Mutex::new(Vec::new()),
                nocache: Mutex::new(Vec::new()),
                series_hosts: Vec::new(),
            })),
            Query(MetadataQuery::default()),
            Extension(query_ctx.clone()),
        )
        .await;
        assert_eq!(Some(StatusCode::PermissionDenied), response.status_code);

        let handler: PrometheusHandlerRef = Arc::new(TestPrometheusHandler {
            fused_series_planner: false,
            catalog_manager: manager,
            deny_operation: false,
            denied_table: Some("denied"),
            metric_names: Vec::new(),
            label_metric_names: Vec::new(),
            label_lookups: Mutex::new(Vec::new()),
            label_value_metrics: Mutex::new(Vec::new()),
            queries: Mutex::new(Vec::new()),
            permission_batches: Mutex::new(Vec::new()),
            ordered_outputs: Mutex::new(Vec::new()),
            nocache: Mutex::new(Vec::new()),
            series_hosts: Vec::new(),
        });
        let response = metadata_query(
            None,
            State(handler.clone()),
            Query(MetadataQuery::default()),
            Extension(query_ctx.clone()),
        )
        .await;
        assert!(response.status_code.is_none());
        let PrometheusResponse::Metadata(metadata) = response.data else {
            panic!("expected metadata response");
        };
        assert_eq!(
            metadata.keys().cloned().collect::<Vec<_>>(),
            vec!["allowed".to_string()]
        );

        let response = metadata_query(
            None,
            State(handler),
            Query(MetadataQuery {
                metric: Some("denied".to_string()),
                ..Default::default()
            }),
            Extension(query_ctx),
        )
        .await;
        assert_eq!(Some(StatusCode::PermissionDenied), response.status_code);
    }

    #[tokio::test]
    async fn test_post_with_non_form_content_type_uses_query_params() {
        use axum::http::{Request, StatusCode as HttpStatusCode};
        use tower::ServiceExt;

        let handler = Arc::new(TestPrometheusHandler {
            fused_series_planner: false,
            catalog_manager: MemoryCatalogManager::with_default_setup(),
            deny_operation: false,
            denied_table: None,
            metric_names: Vec::new(),
            label_metric_names: Vec::new(),
            label_lookups: Mutex::new(Vec::new()),
            queries: Mutex::new(Vec::new()),
            permission_batches: Mutex::new(Vec::new()),
            ordered_outputs: Mutex::new(Vec::new()),
            nocache: Mutex::new(Vec::new()),
            series_hosts: Vec::new(),
        });
        let server = crate::http::HttpServerBuilder::new(crate::http::HttpOptions::default())
            .with_prometheus_handler(handler.clone())
            .build();
        let app = server.build(server.make_app()).unwrap();

        let uris = [
            "/v1/prometheus/api/v1/query?db=public&query=up",
            "/v1/prometheus/api/v1/query_range?db=public&query=up&start=0&end=1&step=1",
            "/v1/prometheus/api/v1/labels?db=public",
            "/v1/prometheus/api/v1/series?db=public&match[]=up",
            "/v1/prometheus/api/v1/query_exemplars?db=analytics&query=up&start=0&end=1",
            "/v1/prometheus/api/v1/format_query?query=up",
            "/v1/prometheus/api/v1/parse_query?query=up",
        ];

        for uri in uris {
            for content_type in [Some("application/json"), None] {
                let mut builder = Request::builder().method("POST").uri(uri);
                if let Some(ct) = content_type {
                    builder = builder.header("content-type", ct);
                }
                let response = app
                    .clone()
                    .oneshot(builder.body(axum::body::Body::empty()).unwrap())
                    .await
                    .unwrap();
                assert_eq!(
                    HttpStatusCode::OK,
                    response.status(),
                    "POST {uri} with content-type {content_type:?}"
                );
            }
        }

        // Form-urlencoded body still works.
        let response = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/v1/prometheus/api/v1/format_query")
                    .header("content-type", "application/x-www-form-urlencoded")
                    .body(axum::body::Body::from("query=up"))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(HttpStatusCode::OK, response.status());

        // Malformed form-urlencoded body still returns 422.
        let response = app
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/v1/prometheus/api/v1/query")
                    .header("content-type", "application/x-www-form-urlencoded")
                    .body(axum::body::Body::from("experimental_narthex=notabool"))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(HttpStatusCode::UNPROCESSABLE_ENTITY, response.status());
    }
}
