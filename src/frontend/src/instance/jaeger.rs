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

use std::collections::HashMap;
use std::sync::Arc;

use async_trait::async_trait;
use auth::{JAEGER_QUERY, PermissionReq, PermissionTableTarget, PermissionTableTargets};
use catalog::CatalogManagerRef;
use common_catalog::consts::{
    TRACE_TABLE_NAME, trace_operations_table_name, trace_services_table_name,
};
use common_error::ext::BoxedError;
use common_function::function::FunctionRef;
use common_function::scalars::json::json_get::{
    JsonGetBool, JsonGetFloat, JsonGetInt, JsonGetString, JsonGetWithType,
};
use common_function::scalars::udf::create_udf;
use common_query::{Output, OutputData};
use common_recordbatch::util;
use common_telemetry::warn;
use datafusion::common::{Column, ScalarValue};
use datafusion::dataframe::DataFrame;
use datafusion::execution::SessionStateBuilder;
use datafusion::execution::context::SessionContext;
use datafusion::functions::core::expr_fn::coalesce;
use datafusion::functions_aggregate::expr_fn::max;
use datafusion::functions_window::expr_fn::row_number;
use datafusion_expr::select_expr::SelectExpr;
use datafusion_expr::{
    Case, Expr, ExprFunctionExt, SortExpr, col, lit, lit_timestamp_nano, wildcard,
};
use datatypes::data_type::ConcreteDataType;
use query::QueryEngineRef;
use serde_json::Value as JsonValue;
use servers_api::error::{
    CollectRecordbatchSnafu, DataFusionSnafu, ExecuteQuerySnafu, Result as ServerResult,
    TableNotFoundSnafu,
};
use servers_api::http::jaeger::{JAEGER_QUERY_TABLE_NAME_KEY, QueryTraceParams, TraceUserAgent};
use servers_api::otlp::trace::{
    DURATION_NANO_COLUMN, KEY_OTEL_STATUS_ERROR_KEY, KEY_SERVICE_NAME, RESOURCE_ATTRIBUTES_COLUMN,
    SERVICE_NAME_COLUMN, SPAN_ATTRIBUTES_COLUMN, SPAN_KIND_COLUMN, SPAN_KIND_PREFIX,
    SPAN_NAME_COLUMN, SPAN_STATUS_CODE, SPAN_STATUS_ERROR, TIMESTAMP_COLUMN, TRACE_ID_COLUMN,
};
use servers_api::query_handler::JaegerQueryHandler;
use session::context::QueryContextRef;
use snafu::{OptionExt, ResultExt};
use table::TableRef;
use table::table::adapter::DfTableProviderAdapter;

use crate::instance::Instance;

const DEFAULT_LIMIT: usize = 2000;
const KEY_RN: &str = "greptime_rn";
const KEY_LATEST_MATCH: &str = "greptime_latest_match";

impl Instance {
    async fn check_jaeger_query_permission(&self, ctx: &QueryContextRef) -> ServerResult<()> {
        let table = ctx
            .extension(JAEGER_QUERY_TABLE_NAME_KEY)
            .unwrap_or(TRACE_TABLE_NAME);
        let targets = PermissionTableTargets::resolved(vec![PermissionTableTarget::new(
            ctx.current_catalog(),
            ctx.current_schema(),
            table,
        )]);
        self.check_server_table_permission(ctx, PermissionReq::Action(JAEGER_QUERY), targets)
            .await?;
        Ok(())
    }
}

#[async_trait]
impl JaegerQueryHandler for Instance {
    async fn get_services(&self, ctx: QueryContextRef) -> ServerResult<Output> {
        self.check_jaeger_query_permission(&ctx).await?;

        // It's equivalent to `SELECT DISTINCT(service_name) FROM {db}.{trace_table}`.
        Ok(query_trace_table(
            ctx,
            self,
            vec![SelectExpr::from(col(SERVICE_NAME_COLUMN))],
            vec![],
            vec![],
            None,
            None,
            vec![col(SERVICE_NAME_COLUMN)],
        )
        .await?)
    }

    async fn get_operations(
        &self,
        ctx: QueryContextRef,
        service_name: &str,
        span_kind: Option<&str>,
    ) -> ServerResult<Output> {
        self.check_jaeger_query_permission(&ctx).await?;

        let mut filters = vec![col(SERVICE_NAME_COLUMN).eq(lit(service_name))];

        if let Some(span_kind) = span_kind {
            filters.push(col(SPAN_KIND_COLUMN).eq(lit(format!(
                "{}{}",
                SPAN_KIND_PREFIX,
                span_kind.to_uppercase()
            ))));
        }

        // It's equivalent to the following SQL query:
        //
        // ```
        // SELECT DISTINCT span_name, span_kind
        // FROM
        //   {db}.{trace_table}
        // WHERE
        //   service_name = '{service_name}' AND
        //   span_kind = '{span_kind}'
        // ORDER BY
        //   span_name ASC
        // ```.
        Ok(query_trace_table(
            ctx,
            self,
            vec![
                SelectExpr::from(col(SPAN_NAME_COLUMN)),
                SelectExpr::from(col(SPAN_KIND_COLUMN)),
                SelectExpr::from(col(SERVICE_NAME_COLUMN)),
                SelectExpr::from(col(TIMESTAMP_COLUMN)),
            ],
            filters,
            vec![col(SPAN_NAME_COLUMN).sort(true, false)], // Sort by span_name in ascending order.
            Some(DEFAULT_LIMIT),
            None,
            vec![col(SPAN_NAME_COLUMN), col(SPAN_KIND_COLUMN)],
        )
        .await?)
    }

    async fn get_trace(
        &self,
        ctx: QueryContextRef,
        trace_id: &str,
        start_time: Option<i64>,
        end_time: Option<i64>,
        limit: Option<usize>,
    ) -> ServerResult<Output> {
        self.check_jaeger_query_permission(&ctx).await?;

        // It's equivalent to the following SQL query:
        //
        // ```
        // SELECT
        //   *
        // FROM
        //   {db}.{trace_table}
        // WHERE
        //   trace_id = '{trace_id}' AND
        //   timestamp >= {start_time} AND
        //   timestamp <= {end_time}
        // ORDER BY
        //   timestamp DESC
        // ```.
        let selects = vec![wildcard()];

        let mut filters = vec![col(TRACE_ID_COLUMN).eq(lit(trace_id))];

        if let Some(start_time) = start_time {
            filters.push(col(TIMESTAMP_COLUMN).gt_eq(lit_timestamp_nano(start_time)));
        }

        if let Some(end_time) = end_time {
            filters.push(col(TIMESTAMP_COLUMN).lt_eq(lit_timestamp_nano(end_time)));
        }

        Ok(query_trace_table(
            ctx,
            self,
            selects,
            filters,
            vec![col(TIMESTAMP_COLUMN).sort(false, false)], // Sort by timestamp in descending order.
            limit,
            None,
            vec![],
        )
        .await?)
    }

    async fn find_traces(
        &self,
        ctx: QueryContextRef,
        query_params: QueryTraceParams,
    ) -> ServerResult<Output> {
        self.check_jaeger_query_permission(&ctx).await?;

        let mut filters = vec![];

        if let Some(service_name) = query_params.service_name {
            filters.push(col(SERVICE_NAME_COLUMN).eq(lit(service_name)));
        }

        if let Some(operation_name) = query_params.operation_name {
            filters.push(col(SPAN_NAME_COLUMN).eq(lit(operation_name)));
        }

        if let Some(start_time) = query_params.start_time {
            filters.push(col(TIMESTAMP_COLUMN).gt_eq(lit_timestamp_nano(start_time)));
        }

        if let Some(end_time) = query_params.end_time {
            filters.push(col(TIMESTAMP_COLUMN).lt_eq(lit_timestamp_nano(end_time)));
        }

        if let Some(min_duration) = query_params.min_duration {
            filters.push(col(DURATION_NANO_COLUMN).gt_eq(lit(min_duration)));
        }

        if let Some(max_duration) = query_params.max_duration {
            filters.push(col(DURATION_NANO_COLUMN).lt_eq(lit(max_duration)));
        }

        // Get the ids of the most recent traces that match the filters.
        // It's equivalent to the following SQL query:
        //
        // ```
        // SELECT trace_id
        // FROM
        //   {db}.{trace_table}
        // WHERE
        //   service_name = '{service_name}' AND
        //   operation_name = '{operation_name}' AND
        //   timestamp >= {start_time} AND
        //   timestamp <= {end_time} AND
        //   duration >= {min_duration} AND
        //   duration <= {max_duration}
        // GROUP BY trace_id
        // ORDER BY max(timestamp) DESC, trace_id
        // LIMIT {limit}
        // ```.
        let output = find_latest_trace_ids(
            ctx.clone(),
            self,
            filters,
            query_params.limit.unwrap_or(DEFAULT_LIMIT),
            query_params.tags,
        )
        .await?;

        // Get all traces that match the trace ids from the previous query.
        // API v3 applies the time window only to the search, not to the returned spans.
        // It's equivalent to the following SQL query:
        //
        // ```
        // SELECT *
        // FROM
        //   {db}.{trace_table}
        // WHERE
        //   trace_id IN ({trace_ids}) AND
        //   timestamp >= {start_time} AND
        //   timestamp <= {end_time}
        // ```
        let trace_ids = trace_ids_from_output(output).await?;
        let mut filters = vec![
            col(TRACE_ID_COLUMN).in_list(trace_ids.iter().map(lit).collect::<Vec<Expr>>(), false),
        ];

        if !query_params.fetch_full_trace
            && let Some(start_time) = query_params.start_time
        {
            filters.push(col(TIMESTAMP_COLUMN).gt_eq(lit_timestamp_nano(start_time)));
        }

        if !query_params.fetch_full_trace
            && let Some(end_time) = query_params.end_time
        {
            filters.push(col(TIMESTAMP_COLUMN).lt_eq(lit_timestamp_nano(end_time)));
        }

        let sorts = trace_rank_sorts(&trace_ids);
        match query_params.user_agent {
            TraceUserAgent::Grafana => {
                // Grafana search only needs trace ids and timestamps (clicking a trace id invokes
                // the trace detail API), so it keeps the earliest three spans per trace.
                let table_name = ctx
                    .extension(JAEGER_QUERY_TABLE_NAME_KEY)
                    .unwrap_or(TRACE_TABLE_NAME);

                let table = get_table(ctx.clone(), self.catalog_manager(), table_name).await?;

                Ok(find_traces_rank_3(table, self.query_engine(), ctx, filters, sorts).await?)
            }
            _ => {
                // query all spans
                Ok(query_trace_table(
                    ctx,
                    self,
                    vec![wildcard()],
                    filters,
                    sorts,
                    None,
                    None,
                    vec![],
                )
                .await?)
            }
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn query_trace_table(
    ctx: QueryContextRef,
    instance: &Instance,
    selects: Vec<SelectExpr>,
    filters: Vec<Expr>,
    sorts: Vec<SortExpr>,
    limit: Option<usize>,
    tags: Option<HashMap<String, JsonValue>>,
    distincts: Vec<Expr>,
) -> ServerResult<Output> {
    let dataframe =
        build_trace_dataframe(&ctx, instance, selects, filters, tags, &distincts).await?;

    // Apply the distinct if needed.
    let dataframe = if !distincts.is_empty() {
        dataframe
            .distinct_on(distincts.clone(), distincts, None)
            .context(DataFusionSnafu)?
    } else {
        dataframe
    };

    // Apply the sorts if needed.
    let dataframe = if !sorts.is_empty() {
        dataframe.sort(sorts).context(DataFusionSnafu)?
    } else {
        dataframe
    };

    // Apply the limit if needed.
    let dataframe = if let Some(limit) = limit {
        dataframe.limit(0, Some(limit)).context(DataFusionSnafu)?
    } else {
        dataframe
    };

    execute_trace_dataframe(instance.query_engine(), dataframe, ctx).await
}

/// Returns the ids of the `limit` traces whose latest span matching `filters`
/// and `tags` is the most recent, newest first.
///
/// Ordering before the limit keeps a search that matches more traces than the
/// limit deterministic.
async fn find_latest_trace_ids(
    ctx: QueryContextRef,
    instance: &Instance,
    filters: Vec<Expr>,
    limit: usize,
    tags: Option<HashMap<String, JsonValue>>,
) -> ServerResult<Output> {
    let dataframe =
        build_trace_dataframe(&ctx, instance, vec![wildcard()], filters, tags, &[]).await?;
    let dataframe = dataframe
        .aggregate(
            vec![col(TRACE_ID_COLUMN)],
            vec![max(col(TIMESTAMP_COLUMN)).alias(KEY_LATEST_MATCH)],
        )
        .context(DataFusionSnafu)?
        .sort(vec![
            col(KEY_LATEST_MATCH).sort(false, false),
            col(TRACE_ID_COLUMN).sort(true, false),
        ])
        .context(DataFusionSnafu)?
        .limit(0, Some(limit))
        .context(DataFusionSnafu)?
        .select(vec![col(TRACE_ID_COLUMN)])
        .context(DataFusionSnafu)?;

    execute_trace_dataframe(instance.query_engine(), dataframe, ctx).await
}

/// Reads the trace table, or the services or operations lookup table that
/// answers `selects` and `distincts`, then projects `selects` and applies
/// `filters` and the Jaeger tag filters.
async fn build_trace_dataframe(
    ctx: &QueryContextRef,
    instance: &Instance,
    selects: Vec<SelectExpr>,
    filters: Vec<Expr>,
    tags: Option<HashMap<String, JsonValue>>,
    distincts: &[Expr],
) -> ServerResult<DataFrame> {
    let trace_table_name = ctx
        .extension(JAEGER_QUERY_TABLE_NAME_KEY)
        .unwrap_or(TRACE_TABLE_NAME);

    // If only select services, use the trace services table.
    // If querying operations (distinct by span_name and span_kind), use the trace operations table.
    let table_name = {
        if match selects.as_slice() {
            [SelectExpr::Expression(x)] => x == &col(SERVICE_NAME_COLUMN),
            _ => false,
        } {
            &trace_services_table_name(trace_table_name)
        } else if !distincts.is_empty()
            && distincts.contains(&col(SPAN_NAME_COLUMN))
            && distincts.contains(&col(SPAN_KIND_COLUMN))
        {
            &trace_operations_table_name(trace_table_name)
        } else {
            trace_table_name
        }
    };

    let table = instance
        .catalog_manager()
        .table(
            ctx.current_catalog(),
            &ctx.current_schema(),
            table_name,
            Some(ctx),
        )
        .await?
        .with_context(|| TableNotFoundSnafu {
            table: table_name,
            catalog: ctx.current_catalog(),
            schema: ctx.current_schema(),
        })?;

    let table_info = table.table_info();
    let data_model = table_info.meta.options.data_model();

    let df_context = create_df_context(instance.query_engine())?;

    let dataframe = df_context
        .read_table(Arc::new(DfTableProviderAdapter::new(table)))
        .context(DataFusionSnafu)?;

    let dataframe = dataframe.select(selects).context(DataFusionSnafu)?;

    // Apply all filters.
    let dataframe = filters
        .into_iter()
        .chain(tags.map_or(Ok(vec![]), |t| {
            let col_types = table_info
                .meta
                .schema
                .column_schemas()
                .iter()
                .map(|column| (column.name.clone(), column.data_type.clone()))
                .collect();
            tags_filters(&dataframe, t, data_model, &col_types)
        })?)
        .try_fold(dataframe, |df, expr| {
            df.filter(expr).context(DataFusionSnafu)
        })?;

    Ok(dataframe)
}

/// Builds Stage 2 sort expressions that preserve the first-stage trace ranking
/// and order spans within each trace newest first.
fn trace_rank_sorts(trace_ids: &[String]) -> Vec<SortExpr> {
    let mut sorts = Vec::with_capacity(2);
    if trace_ids.len() > 1 {
        let when_then_expr = trace_ids
            .iter()
            .enumerate()
            .map(|(rank, trace_id)| (Box::new(lit(trace_id.as_str())), Box::new(lit(rank as u64))))
            .collect();
        let rank_expr = Expr::Case(Case::new(
            Some(Box::new(col(TRACE_ID_COLUMN))),
            when_then_expr,
            Some(Box::new(lit(trace_ids.len() as u64))),
        ));
        sorts.push(rank_expr.sort(true, false));
    }
    sorts.push(col(TIMESTAMP_COLUMN).sort(false, false));
    sorts
}

/// Executes `dataframe` under the caller's context so distributed scans inherit
/// its session options, decoding dictionary columns to values.
async fn execute_trace_dataframe(
    query_engine: &QueryEngineRef,
    dataframe: DataFrame,
    ctx: QueryContextRef,
) -> ServerResult<Output> {
    let plan = dataframe.into_unoptimized_plan();
    query_engine
        .execute(plan, ctx)
        .await
        .map_err(BoxedError::new)
        .context(ExecuteQuerySnafu)?
        .map_dictionary_to_values()
        .context(CollectRecordbatchSnafu)
}

async fn get_table(
    ctx: QueryContextRef,
    catalog_manager: &CatalogManagerRef,
    table_name: &str,
) -> ServerResult<TableRef> {
    catalog_manager
        .table(
            ctx.current_catalog(),
            &ctx.current_schema(),
            table_name,
            Some(&ctx),
        )
        .await?
        .with_context(|| TableNotFoundSnafu {
            table: table_name,
            catalog: ctx.current_catalog(),
            schema: ctx.current_schema(),
        })
}

async fn find_traces_rank_3(
    table: TableRef,
    query_engine: &QueryEngineRef,
    ctx: QueryContextRef,
    filters: Vec<Expr>,
    sorts: Vec<SortExpr>,
) -> ServerResult<Output> {
    let df_context = create_df_context(query_engine)?;

    let dataframe = df_context
        .read_table(Arc::new(DfTableProviderAdapter::new(table)))
        .context(DataFusionSnafu)?;

    let dataframe = dataframe
        .select(vec![wildcard()])
        .context(DataFusionSnafu)?;

    // Apply all filters.
    let dataframe = filters.into_iter().try_fold(dataframe, |df, expr| {
        df.filter(expr).context(DataFusionSnafu)
    })?;

    // create rank column, for each trace, get the earliest 3 spans
    let trace_id_col = vec![col(TRACE_ID_COLUMN)];
    let timestamp_asc = vec![col(TIMESTAMP_COLUMN).sort(true, false)];

    let dataframe = dataframe
        .with_column(
            KEY_RN,
            row_number()
                .partition_by(trace_id_col)
                .order_by(timestamp_asc)
                .build()
                .context(DataFusionSnafu)?,
        )
        .context(DataFusionSnafu)?;

    let dataframe = dataframe
        .filter(col(KEY_RN).lt_eq(lit(3)))
        .context(DataFusionSnafu)?;

    // Apply the sorts if needed.
    let dataframe = if !sorts.is_empty() {
        dataframe.sort(sorts).context(DataFusionSnafu)?
    } else {
        dataframe
    };

    execute_trace_dataframe(query_engine, dataframe, ctx).await
}

// The current implementation registers UDFs during the planning stage, which makes it difficult
// to utilize them through DataFrame APIs. To address this limitation, we create a new session
// context and register the required UDFs, allowing them to be decoupled from the global context.
// TODO(zyy17): Is it possible or necessary to reuse the existing session context?
fn create_df_context(query_engine: &QueryEngineRef) -> ServerResult<SessionContext> {
    let df_context = SessionContext::new_with_state(
        SessionStateBuilder::new_from_existing(query_engine.engine_state().session_state()).build(),
    );

    // JSON UDFs used by the v0 and v2 tag filters.
    let udfs: Vec<FunctionRef> = vec![
        Arc::new(JsonGetWithType::default()),
        Arc::new(JsonGetInt::default()),
        Arc::new(JsonGetFloat::default()),
        Arc::new(JsonGetBool::default()),
        Arc::new(JsonGetString::default()),
    ];

    for udf in udfs {
        df_context.register_udf(create_udf(udf));
    }

    Ok(df_context)
}

// JSON-backed traces historically interpret numeric and boolean strings as typed tags.
fn coerce_json_tag_value(value: JsonValue) -> JsonValue {
    let Some(s) = value.as_str() else {
        return value;
    };
    if let Ok(n) = s.parse::<i64>() {
        n.into()
    } else if let Ok(f) = s.parse::<f64>()
        && let Some(n) = serde_json::Number::from_f64(f)
    {
        JsonValue::Number(n)
    } else if let Ok(b) = s.parse::<bool>() {
        b.into()
    } else {
        value
    }
}

fn json_tag_filters(
    dataframe: &DataFrame,
    tags: HashMap<String, JsonValue>,
) -> ServerResult<Vec<Expr>> {
    let has_resource_attributes = dataframe
        .schema()
        .has_column_with_unqualified_name(RESOURCE_ATTRIBUTES_COLUMN);
    let mut filters = vec![];

    // NOTE: The key of the tags may contain `.`, for example: `http.status_code`, so we need to use `["http.status_code"]` in json path to access the value.
    for (key, value) in tags {
        let (udf, value) = match coerce_json_tag_value(value) {
            JsonValue::String(value) => (JsonGetString::NAME, lit(value)),
            JsonValue::Number(value) => {
                if let Some(v) = value.as_i64() {
                    (JsonGetInt::NAME, lit(v))
                } else if value.is_f64()
                    && let Some(v) = value.as_f64()
                {
                    (JsonGetFloat::NAME, lit(v))
                } else {
                    return Ok(vec![lit(false)]);
                }
            }
            JsonValue::Bool(value) => (JsonGetBool::NAME, lit(value)),
            JsonValue::Null => {
                warn!("Ignoring null tag {} for v0 traces", key);
                continue;
            }
            JsonValue::Array(_) | JsonValue::Object(_) => return Ok(vec![lit(false)]),
        };
        let get = dataframe.registry().udf(udf).context(DataFusionSnafu)?;
        let path = lit(format!("[\"{}\"]", key));
        let span_value = get.call(vec![col(SPAN_ATTRIBUTES_COLUMN), path.clone()]);
        // Same precedence as `json2_tag_filters`: a span attribute shadows a resource attribute.
        let attribute = if has_resource_attributes {
            coalesce(vec![
                span_value,
                get.call(vec![col(RESOURCE_ATTRIBUTES_COLUMN), path]),
            ])
        } else {
            span_value
        };
        filters.push(attribute.eq(value));
    }

    Ok(filters)
}

/// Resolves each tag per row, falling back to Resource when the typed Span value is null.
fn json2_tag_filters(
    dataframe: &DataFrame,
    tags: HashMap<String, JsonValue>,
) -> ServerResult<Vec<Expr>> {
    let get = dataframe
        .registry()
        .udf(JsonGetWithType::NAME)
        .context(DataFusionSnafu)?;
    tags.into_iter()
        .map(|(key, value)| {
            let value = coerce_json_tag_value(value);
            if key == KEY_OTEL_STATUS_ERROR_KEY && value == JsonValue::Bool(true) {
                return Ok(col(SPAN_STATUS_CODE).eq(lit(SPAN_STATUS_ERROR)));
            }
            // JSON quoting preserves literal dots, quotes, and backslashes in attribute keys.
            let path = lit(format!("$[{}]", JsonValue::String(key)));
            let (value, value_type) = match value {
                JsonValue::String(value) => (
                    ScalarValue::Utf8View(Some(value)),
                    ScalarValue::Utf8View(None),
                ),
                JsonValue::Bool(value) => (
                    ScalarValue::Boolean(Some(value)),
                    ScalarValue::Boolean(None),
                ),
                JsonValue::Number(value) => {
                    if let Some(value) = value.as_i64() {
                        (ScalarValue::Int64(Some(value)), ScalarValue::Int64(None))
                    } else if let Some(value) = value.as_u64() {
                        (ScalarValue::UInt64(Some(value)), ScalarValue::UInt64(None))
                    } else if let Some(value) = value.as_f64() {
                        (
                            ScalarValue::Float64(Some(value)),
                            ScalarValue::Float64(None),
                        )
                    } else {
                        return Ok(lit(false));
                    }
                }
                JsonValue::Null => (ScalarValue::Utf8View(None), ScalarValue::Utf8View(None)),
                JsonValue::Array(_) | JsonValue::Object(_) => return Ok(lit(false)),
            };
            let attribute = coalesce(vec![
                get.call(vec![
                    col(SPAN_ATTRIBUTES_COLUMN),
                    path.clone(),
                    lit(value_type.clone()),
                ]),
                get.call(vec![col(RESOURCE_ATTRIBUTES_COLUMN), path, lit(value_type)]),
            ]);
            Ok(if value.is_null() {
                attribute.is_null()
            } else {
                attribute.eq(lit(value))
            })
        })
        .collect()
}

/// Parses an exact integer from plain integer, decimal, or scientific notation
/// (such as `"200.0"` or `"2e2"`) without routing through `f64`, rejecting
/// fractional values and decimal/scientific forms wider than 20 digits.
/// Narrowing to the target integer column width happens in
/// `build_typed_column_expr`.
fn parse_exact_integer_str(s: &str) -> Option<i128> {
    if let Ok(value) = s.parse::<i128>() {
        return Some(value);
    }

    let (negative, rest) = match s.as_bytes().first() {
        Some(b'-') => (true, &s[1..]),
        Some(b'+') => (false, &s[1..]),
        _ => (false, s),
    };

    let (mantissa, exp_str) = match rest.find(['e', 'E']) {
        Some(idx) => (&rest[..idx], Some(&rest[idx + 1..])),
        None => (rest, None),
    };
    if let Some(exp_str) = exp_str {
        let exp_digits = exp_str.strip_prefix(['+', '-']).unwrap_or(exp_str);
        if exp_digits.is_empty() || !exp_digits.bytes().all(|b| b.is_ascii_digit()) {
            return None;
        }
    }

    let (int_part, frac_part) = match mantissa.split_once('.') {
        Some((int_part, frac_part)) => (int_part, frac_part),
        None => (mantissa, ""),
    };
    if (int_part.is_empty() && frac_part.is_empty())
        || !int_part.bytes().all(|b| b.is_ascii_digit())
        || !frac_part.bytes().all(|b| b.is_ascii_digit())
    {
        return None;
    }

    let digits = int_part.bytes().chain(frac_part.bytes());
    let Some(first_nonzero) = digits.clone().position(|b| b != b'0') else {
        return Some(0);
    };
    let trailing_zeros = digits.clone().rev().position(|b| b != b'0')?;
    let total_digits = int_part.len() + frac_part.len();
    let sig_len = total_digits - first_nonzero - trailing_zeros;

    let exp = match exp_str {
        Some(exp_str) => exp_str.parse::<i64>().ok()?,
        None => 0,
    };
    let power = exp
        .checked_sub(i64::try_from(frac_part.len()).ok()?)?
        .checked_add(i64::try_from(trailing_zeros).ok()?)?;
    // Any non-zero significant digit followed by a negative power of ten leaves a fraction.
    if power < 0 {
        return None;
    }
    // `u64::MAX` has 20 decimal digits; wider values cannot fit in any 64-bit column.
    if i64::try_from(sig_len).ok()?.checked_add(power)? > 20 {
        return None;
    }

    let mut acc = 0i128;
    for byte in digits.skip(first_nonzero).take(sig_len) {
        acc = acc * 10 + i128::from(byte - b'0');
    }
    let scaled = acc * 10i128.pow(u32::try_from(power).ok()?);
    Some(if negative { -scaled } else { scaled })
}

fn json_value_to_i128(value: &JsonValue) -> Option<i128> {
    const MAX_EXACT_F64_INT: f64 = (1u64 << 53) as f64;
    match value {
        JsonValue::Number(n) => n
            .as_i64()
            .map(i128::from)
            .or_else(|| n.as_u64().map(i128::from))
            .or_else(|| {
                let f = n.as_f64()?;
                // Strictly below 2^53 avoids rounded neighbor collisions and i64/u64 max overflow.
                (f.is_finite() && f.fract() == 0.0 && f.abs() < MAX_EXACT_F64_INT)
                    .then_some(f as i128)
            }),
        JsonValue::String(s) => parse_exact_integer_str(s),
        _ => None,
    }
}

fn build_typed_column_expr(col_name: &str, col_type: &ConcreteDataType, value: &JsonValue) -> Expr {
    // Attribute names may contain dots or quotes and must not be parsed as SQL identifiers.
    let column = Expr::Column(Column::from_name(col_name));
    match value {
        JsonValue::Null => return column.is_null(),
        JsonValue::Array(_) | JsonValue::Object(_) => return lit(false),
        _ => {}
    }

    let integer = || json_value_to_i128(value);
    let float = || {
        value
            .as_f64()
            .or_else(|| value.as_str()?.parse::<f64>().ok())
            .filter(|f| f.is_finite())
    };
    let literal = match col_type {
        ConcreteDataType::String(_) => match value {
            JsonValue::String(s) => Some(lit(s.clone())),
            // Matches `servers_api::otlp::coerce::coerce_non_null_value`, which formats
            // coerced floats with `f64::to_string()` (for example `1.0` -> `"1"`).
            JsonValue::Number(n) if n.is_f64() => n.as_f64().map(|f| lit(f.to_string())),
            _ => Some(lit(value.to_string())),
        },
        ConcreteDataType::Boolean(_) => value
            .as_bool()
            .or_else(|| value.as_str()?.parse::<bool>().ok())
            .map(lit),
        ConcreteDataType::Int8(_) => integer().and_then(|n| i8::try_from(n).ok()).map(lit),
        ConcreteDataType::Int16(_) => integer().and_then(|n| i16::try_from(n).ok()).map(lit),
        ConcreteDataType::Int32(_) => integer().and_then(|n| i32::try_from(n).ok()).map(lit),
        ConcreteDataType::Int64(_) => integer().and_then(|n| i64::try_from(n).ok()).map(lit),
        ConcreteDataType::UInt8(_) => integer().and_then(|n| u8::try_from(n).ok()).map(lit),
        ConcreteDataType::UInt16(_) => integer().and_then(|n| u16::try_from(n).ok()).map(lit),
        ConcreteDataType::UInt32(_) => integer().and_then(|n| u32::try_from(n).ok()).map(lit),
        ConcreteDataType::UInt64(_) => integer().and_then(|n| u64::try_from(n).ok()).map(lit),
        ConcreteDataType::Float32(_) => {
            float().map(|f| f as f32).filter(|f| f.is_finite()).map(lit)
        }
        ConcreteDataType::Float64(_) => float().map(lit),
        _ => None,
    };
    literal.map_or_else(|| lit(false), |literal| column.eq(literal))
}

fn flatten_tag_filters(
    tags: HashMap<String, JsonValue>,
    col_types: &HashMap<String, ConcreteDataType>,
) -> ServerResult<Vec<Expr>> {
    let mut filters = Vec::with_capacity(tags.len());
    for (key, value) in tags {
        if key == KEY_OTEL_STATUS_ERROR_KEY
            && (value == JsonValue::Bool(true) || value.as_str() == Some("true"))
        {
            filters.push(col(SPAN_STATUS_CODE).eq(lit(SPAN_STATUS_ERROR)));
            continue;
        }

        let span_column = col_types.get_key_value(&format!("{SPAN_ATTRIBUTES_COLUMN}.{key}"));
        let mut resource_column =
            col_types.get_key_value(&format!("{RESOURCE_ATTRIBUTES_COLUMN}.{key}"));
        if resource_column.is_none() && key == KEY_SERVICE_NAME {
            resource_column = col_types.get_key_value(SERVICE_NAME_COLUMN);
        }
        let filter = match (span_column, resource_column) {
            (None, None) if value.is_null() => continue,
            (None, None) => {
                warn!("tag key {} not found in table columns", key);
                lit(false)
            }
            (Some((name, ty)), None) | (None, Some((name, ty))) => {
                build_typed_column_expr(name, ty, &value)
            }
            (Some((span_name, span_type)), Some((resource_name, resource_type))) => {
                let span_pred = build_typed_column_expr(span_name, span_type, &value);
                let resource_pred = build_typed_column_expr(resource_name, resource_type, &value);
                // A non-null span attribute shadows the resource even when its type cannot match.
                if value.is_null() {
                    span_pred.and(resource_pred)
                } else if resource_pred == lit(false) {
                    span_pred
                } else {
                    let fallback = Expr::Column(Column::from_name(span_name))
                        .is_null()
                        .and(resource_pred);
                    if span_pred == lit(false) {
                        fallback
                    } else {
                        span_pred.or(fallback)
                    }
                }
            }
        };
        filters.push(filter);
    }
    Ok(filters)
}

fn tags_filters(
    dataframe: &DataFrame,
    tags: HashMap<String, JsonValue>,
    data_model: Option<&str>,
    col_types: &HashMap<String, ConcreteDataType>,
) -> ServerResult<Vec<Expr>> {
    match data_model {
        Some(table::requests::TABLE_DATA_MODEL_TRACE_V1) => flatten_tag_filters(tags, col_types),
        Some(table::requests::TABLE_DATA_MODEL_TRACE_V2) => json2_tag_filters(dataframe, tags),
        _ => json_tag_filters(dataframe, tags),
    }
}

// Get trace ids from the output in recordbatches.
async fn trace_ids_from_output(output: Output) -> ServerResult<Vec<String>> {
    if let OutputData::Stream(stream) = output.data {
        let schema = stream.schema().clone();
        let recordbatches = util::collect(stream)
            .await
            .context(CollectRecordbatchSnafu)?;

        // Only contains `trace_id` column in string type.
        if !recordbatches.is_empty()
            && schema.num_columns() == 1
            && schema.contains_column(TRACE_ID_COLUMN)
        {
            let mut trace_ids = vec![];
            for recordbatch in recordbatches {
                recordbatch
                    .iter_column_as_string(0)
                    .flatten()
                    .for_each(|x| trace_ids.push(x));
            }

            return Ok(trace_ids);
        }
    }

    Ok(vec![])
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use catalog::memory::MemoryCatalogManager;
    use common_function::function_factory::ScalarFunctionFactory;
    use common_recordbatch::RecordBatch;
    use datafusion::catalog::TableFunction;
    use datafusion_expr::{AggregateUDF, LogicalPlan, WindowUDF};
    use datatypes::schema::{ColumnSchema, Schema};
    use datatypes::vectors::{StringVector, TimestampNanosecondVector, VectorRef};
    use query::QueryEngineFactory;
    use query::planner::LogicalPlanner;
    use query::query_engine::{DescribeResult, QueryEngineState};
    use query::{QueryEngine, QueryEngineContext};
    use serde_json::json;
    use session::ReadPreference;
    use session::context::{Channel, QueryContextBuilder};

    use super::*;

    fn engine() -> QueryEngineRef {
        QueryEngineFactory::new(
            MemoryCatalogManager::new(),
            None,
            None,
            None,
            None,
            false,
            Default::default(),
        )
        .query_engine()
    }

    // Checks context identity at execute entry, before the engine snapshots query options.
    struct ContextCheckingQueryEngine {
        inner: QueryEngineRef,
        expected_context: QueryContextRef,
        calls: AtomicUsize,
    }

    #[async_trait]
    impl QueryEngine for ContextCheckingQueryEngine {
        async fn execute(
            &self,
            plan: LogicalPlan,
            ctx: QueryContextRef,
        ) -> query::error::Result<Output> {
            assert!(Arc::ptr_eq(&self.expected_context, &ctx));
            self.calls.fetch_add(1, Ordering::Relaxed);
            self.inner.execute(plan, ctx).await
        }

        fn engine_state(&self) -> &QueryEngineState {
            self.inner.engine_state()
        }

        fn as_any(&self) -> &dyn std::any::Any {
            self
        }

        fn name(&self) -> &str {
            self.inner.name()
        }

        fn planner(&self) -> Arc<dyn LogicalPlanner> {
            self.inner.planner()
        }

        async fn describe(
            &self,
            plan: LogicalPlan,
            ctx: QueryContextRef,
        ) -> query::error::Result<DescribeResult> {
            self.inner.describe(plan, ctx).await
        }

        fn register_aggregate_function(&self, func: AggregateUDF) {
            self.inner.register_aggregate_function(func)
        }

        fn register_scalar_function(&self, func: ScalarFunctionFactory) {
            self.inner.register_scalar_function(func)
        }

        fn register_table_function(&self, func: Arc<TableFunction>) {
            self.inner.register_table_function(func)
        }

        fn register_window_function(&self, func: WindowUDF) {
            self.inner.register_window_function(func)
        }

        fn read_table(&self, table: TableRef) -> query::error::Result<DataFrame> {
            self.inner.read_table(table)
        }

        fn engine_context(&self, ctx: QueryContextRef) -> query::error::Result<QueryEngineContext> {
            self.inner.engine_context(ctx)
        }
    }

    #[tokio::test]
    async fn test_trace_execution_forwards_context_and_orders_ranked_spans() {
        let ctx = Arc::new(
            QueryContextBuilder::default()
                .current_schema("tracing".to_string())
                .read_preference(ReadPreference::Leader)
                .channel(Channel::Jaeger)
                .set_extension(
                    JAEGER_QUERY_TABLE_NAME_KEY.to_string(),
                    "custom_traces".to_string(),
                )
                .build(),
        );
        let context_checking_engine = Arc::new(ContextCheckingQueryEngine {
            inner: engine(),
            expected_context: ctx.clone(),
            calls: AtomicUsize::new(0),
        });
        let engine: QueryEngineRef = context_checking_engine.clone();
        let df = create_df_context(&engine).unwrap().read_empty().unwrap();
        execute_trace_dataframe(&engine, df, ctx.clone())
            .await
            .unwrap();
        assert_eq!(context_checking_engine.calls.load(Ordering::Relaxed), 1);

        let schema = Schema::new(vec![
            ColumnSchema::new(TRACE_ID_COLUMN, ConcreteDataType::string_datatype(), false),
            ColumnSchema::new(
                TIMESTAMP_COLUMN,
                ConcreteDataType::timestamp_nanosecond_datatype(),
                false,
            ),
            ColumnSchema::new("span_id", ConcreteDataType::string_datatype(), false),
        ]);
        let batch = RecordBatch::new(
            Arc::new(schema),
            vec![
                Arc::new(StringVector::from(vec!["a", "b", "a", "a", "a"])) as VectorRef,
                Arc::new(TimestampNanosecondVector::from_values([5, 4, 3, 2, 1])),
                Arc::new(StringVector::from(vec!["a5", "b4", "a3", "a2", "a1"])),
            ],
        )
        .unwrap();
        let table = table::test_util::MemTable::table("custom_traces", batch);
        assert_eq!(trace_rank_sorts(&[]).len(), 1);
        assert_eq!(trace_rank_sorts(&["a".to_string()]).len(), 1);
        let sorts = trace_rank_sorts(&["a".to_string(), "b".to_string()]);
        let output = find_traces_rank_3(table, &engine, ctx, vec![], sorts)
            .await
            .unwrap();
        assert_eq!(context_checking_engine.calls.load(Ordering::Relaxed), 2);
        let OutputData::Stream(stream) = output.data else {
            panic!("expected stream")
        };
        let batches = util::collect(stream).await.unwrap();
        let span_ids = batches
            .iter()
            .flat_map(|b| b.iter_column_as_string(2).flatten())
            .collect::<Vec<_>>();
        assert_eq!(span_ids, ["a3", "a2", "a1", "b4"]);
    }

    fn tag(key: &str, value: JsonValue) -> HashMap<String, JsonValue> {
        HashMap::from([(key.to_string(), value)])
    }

    #[test]
    fn test_flatten_typed_tags() {
        let name = "span_attributes.k";
        let column = || Expr::Column(Column::from_name(name));
        let filter = |ty, value| {
            flatten_tag_filters(tag("k", value), &HashMap::from([(name.to_string(), ty)]))
                .unwrap()
                .remove(0)
        };
        for s in ["123", "00123", "1.0", "true"] {
            assert_eq!(
                filter(ConcreteDataType::string_datatype(), json!(s)),
                column().eq(lit(s))
            );
        }
        for (value, expected) in [
            (json!(1.0), "1"),
            (json!(1e5), "100000"),
            (json!(-0.0), "-0"),
            (json!(2.5), "2.5"),
        ] {
            assert_eq!(
                filter(ConcreteDataType::string_datatype(), value),
                column().eq(lit(expected))
            );
        }
        for value in [json!("200"), json!(200.0), json!("200.0"), json!("2e2")] {
            assert_eq!(
                filter(ConcreteDataType::int64_datatype(), value),
                column().eq(lit(200i64))
            );
        }
        assert_eq!(
            filter(ConcreteDataType::int32_datatype(), json!("2.5e1")),
            column().eq(lit(25i32))
        );
        assert_eq!(
            filter(ConcreteDataType::int64_datatype(), json!("200e-2")),
            column().eq(lit(2i64))
        );
        assert_eq!(
            filter(
                ConcreteDataType::int64_datatype(),
                json!("9007199254740993.0")
            ),
            column().eq(lit(9_007_199_254_740_993i64))
        );
        assert_eq!(
            filter(
                ConcreteDataType::int64_datatype(),
                json!("-9223372036854775808.0")
            ),
            column().eq(lit(i64::MIN))
        );
        for value in [json!(u64::MAX), json!("18446744073709551615.0")] {
            assert_eq!(
                filter(ConcreteDataType::uint64_datatype(), value),
                column().eq(lit(u64::MAX))
            );
        }
        for value in [json!(-0.0), json!("-0.0"), json!("-0e5")] {
            assert_eq!(
                filter(ConcreteDataType::uint8_datatype(), value),
                column().eq(lit(0u8))
            );
        }
        assert_eq!(
            filter(ConcreteDataType::string_datatype(), json!(u64::MAX)),
            column().eq(lit(u64::MAX.to_string()))
        );
        assert_eq!(
            filter(ConcreteDataType::boolean_datatype(), json!("false")),
            column().eq(lit(false))
        );
        for (ty, value) in [
            (ConcreteDataType::int64_datatype(), json!(u64::MAX)),
            (ConcreteDataType::int64_datatype(), json!("not_a_number")),
            (ConcreteDataType::int64_datatype(), json!(200.5)),
            (ConcreteDataType::int64_datatype(), json!("200.5")),
            (ConcreteDataType::int64_datatype(), json!("200e-3")),
            (
                ConcreteDataType::int64_datatype(),
                json!((1u64 << 53) as f64),
            ),
            (ConcreteDataType::int64_datatype(), json!(i64::MAX as f64)),
            (ConcreteDataType::int64_datatype(), json!("1e20")),
            (ConcreteDataType::int64_datatype(), json!("NaN")),
            (ConcreteDataType::int64_datatype(), json!("inf")),
            (ConcreteDataType::int64_datatype(), json!(".")),
            (ConcreteDataType::int64_datatype(), json!("1e")),
            (ConcreteDataType::int8_datatype(), json!(128)),
            (ConcreteDataType::uint8_datatype(), json!(-1)),
            (ConcreteDataType::float32_datatype(), json!("1e40")),
            (ConcreteDataType::float64_datatype(), json!("NaN")),
            (ConcreteDataType::string_datatype(), json!([])),
        ] {
            assert_eq!(filter(ty, value), lit(false));
        }
        assert_eq!(
            flatten_tag_filters(tag("missing", json!("x")), &HashMap::new()).unwrap(),
            vec![lit(false)]
        );
        assert_eq!(
            flatten_tag_filters(tag("missing", JsonValue::Null), &HashMap::new()).unwrap(),
            Vec::<Expr>::new()
        );
        let mut mixed = tag("missing", JsonValue::Null);
        mixed.insert("k".to_string(), json!("v"));
        assert_eq!(
            flatten_tag_filters(
                mixed,
                &HashMap::from([(name.to_string(), ConcreteDataType::string_datatype())]),
            )
            .unwrap(),
            vec![column().eq(lit("v"))]
        );
    }

    #[test]
    fn test_flatten_resource_fallback() {
        let mut types = HashMap::from([(
            SERVICE_NAME_COLUMN.to_string(),
            ConcreteDataType::string_datatype(),
        )]);
        let service = || tag(KEY_SERVICE_NAME, json!("api"));
        let resource = col(SERVICE_NAME_COLUMN).eq(lit("api"));
        assert_eq!(
            flatten_tag_filters(service(), &types).unwrap(),
            vec![resource.clone()]
        );
        types.insert(
            "span_attributes.service.name".into(),
            ConcreteDataType::string_datatype(),
        );
        let span = Expr::Column(Column::from_name("span_attributes.service.name"));
        assert_eq!(
            flatten_tag_filters(service(), &types).unwrap(),
            vec![span.clone().eq(lit("api")).or(span.is_null().and(resource))]
        );

        let types = HashMap::from([
            (
                "span_attributes.k".into(),
                ConcreteDataType::int64_datatype(),
            ),
            (
                "resource_attributes.k".into(),
                ConcreteDataType::string_datatype(),
            ),
        ]);
        let span = || Expr::Column(Column::from_name("span_attributes.k"));
        let res = || Expr::Column(Column::from_name("resource_attributes.k"));
        let filters = |value| flatten_tag_filters(tag("k", value), &types).unwrap();
        assert_eq!(
            filters(json!("200")),
            vec![
                span()
                    .eq(lit(200i64))
                    .or(span().is_null().and(res().eq(lit("200"))))
            ]
        );
        assert_eq!(
            filters(json!("abc")),
            vec![span().is_null().and(res().eq(lit("abc")))]
        );
        assert_eq!(
            filters(JsonValue::Null),
            vec![span().is_null().and(res().is_null())]
        );
    }

    #[tokio::test]
    async fn test_json_tag_filters_ignore_null() {
        let df = create_df_context(&engine()).unwrap().read_empty().unwrap();
        let mut tags = tag("k", json!("200"));
        tags.insert("opt".into(), JsonValue::Null);
        let get = df.registry().udf(JsonGetInt::NAME).unwrap();
        let k = get.call(vec![col(SPAN_ATTRIBUTES_COLUMN), lit(r#"["k"]"#)]);
        assert_eq!(
            json_tag_filters(&df, tags).unwrap(),
            vec![k.eq(lit(200i64))]
        );
    }

    #[tokio::test]
    async fn test_json_tag_coercion_and_error_status() {
        let df = create_df_context(&engine()).unwrap().read_empty().unwrap();
        let get = df.registry().udf(JsonGetWithType::NAME).unwrap();
        for (s, typed, udf, literal, hint) in [
            (
                "200",
                json!(200),
                JsonGetInt::NAME,
                lit(200i64),
                ScalarValue::Int64(None),
            ),
            (
                "11.234",
                json!(11.234),
                JsonGetFloat::NAME,
                lit(11.234f64),
                ScalarValue::Float64(None),
            ),
            (
                "false",
                json!(false),
                JsonGetBool::NAME,
                lit(false),
                ScalarValue::Boolean(None),
            ),
        ] {
            assert_eq!(coerce_json_tag_value(json!(s)), typed);
            let v0 = df
                .registry()
                .udf(udf)
                .unwrap()
                .call(vec![col(SPAN_ATTRIBUTES_COLUMN), lit(r#"["k"]"#)])
                .eq(literal.clone());
            let attribute =
                |column| get.call(vec![col(column), lit(r#"$["k"]"#), lit(hint.clone())]);
            let v2 = coalesce(vec![
                attribute(SPAN_ATTRIBUTES_COLUMN),
                attribute(RESOURCE_ATTRIBUTES_COLUMN),
            ])
            .eq(literal);
            for value in [json!(s), typed] {
                let tags = tag("k", value);
                assert_eq!(
                    json_tag_filters(&df, tags.clone()).unwrap(),
                    std::slice::from_ref(&v0)
                );
                assert_eq!(
                    json2_tag_filters(&df, tags).unwrap(),
                    std::slice::from_ref(&v2)
                );
            }
        }
        for value in [json!(true), json!("true")] {
            let tags = tag("error", value);
            let expected = vec![col(SPAN_STATUS_CODE).eq(lit(SPAN_STATUS_ERROR))];
            assert_eq!(
                flatten_tag_filters(tags.clone(), &HashMap::new()).unwrap(),
                expected
            );
            assert_eq!(json2_tag_filters(&df, tags).unwrap(), expected);
        }
        for value in [json!(u64::MAX), json!([]), json!({})] {
            assert_eq!(
                json_tag_filters(&df, tag("k", value)).unwrap(),
                vec![lit(false)]
            );
        }
        let filters = json2_tag_filters(&df, tag("k", json!(u64::MAX))).unwrap();
        let Expr::BinaryExpr(expr) = &filters[0] else {
            panic!("expected equality")
        };
        assert_eq!(*expr.right, lit(u64::MAX));
    }

    /// A flattened attribute column is named after the attribute key verbatim. A key is not
    /// identifier text: a quote in it cannot be written by quoting, so it names that column.
    #[test]
    fn flatten_tag_filters_names_the_stored_attribute_column() {
        let col_types = HashMap::from([(
            "span_attributes.a\"b".to_string(),
            ConcreteDataType::string_datatype(),
        )]);

        let tag = flatten_tag_filters(
            HashMap::from([("a\"b".to_string(), JsonValue::String("quote".to_string()))]),
            &col_types,
        )
        .unwrap();

        assert_eq!(
            tag,
            vec![Expr::Column(Column::from_name("span_attributes.a\"b")).eq(lit("quote"))]
        );
    }
}
