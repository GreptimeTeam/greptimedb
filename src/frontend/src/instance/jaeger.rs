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

use async_trait::async_trait;
use auth::{JAEGER_QUERY, PermissionReq, PermissionTableTarget, PermissionTableTargets};
use catalog::CatalogManagerRef;
use common_catalog::consts::{
    TRACE_TABLE_NAME, trace_operations_table_name, trace_services_table_name,
};
use common_function::function::FunctionRef;
use common_function::scalars::json::json_get::{
    JsonGetBool, JsonGetFloat, JsonGetInt, JsonGetString, JsonGetWithType,
};
use common_function::scalars::udf::create_udf;
use common_query::{Output, OutputData};
use common_recordbatch::adapter::RecordBatchStreamAdapter;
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
use datafusion_expr::{Expr, ExprFunctionExt, SortExpr, col, lit, lit_timestamp_nano, wildcard};
use query::QueryEngineRef;
use serde_json::Value as JsonValue;
use servers::error::{
    CollectRecordbatchSnafu, DataFusionSnafu, Result as ServerResult, TableNotFoundSnafu,
};
use servers::http::jaeger::{JAEGER_QUERY_TABLE_NAME_KEY, QueryTraceParams, TraceUserAgent};
use servers::otlp::trace::{
    DURATION_NANO_COLUMN, KEY_OTEL_STATUS_ERROR_KEY, RESOURCE_ATTRIBUTES_COLUMN,
    SERVICE_NAME_COLUMN, SPAN_ATTRIBUTES_COLUMN, SPAN_KIND_COLUMN, SPAN_KIND_PREFIX,
    SPAN_NAME_COLUMN, SPAN_STATUS_CODE, SPAN_STATUS_ERROR, TIMESTAMP_COLUMN, TRACE_ID_COLUMN,
};
use servers::query_handler::JaegerQueryHandler;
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
        let mut filters = vec![
            col(TRACE_ID_COLUMN).in_list(
                trace_ids_from_output(output)
                    .await?
                    .iter()
                    .map(lit)
                    .collect::<Vec<Expr>>(),
                false,
            ),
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

        match query_params.user_agent {
            TraceUserAgent::Grafana => {
                // grafana only use trace id and timestamp
                // clicking the trace id will invoke the query trace api
                // so we only need to return 1 span for each trace
                let table_name = ctx
                    .extension(JAEGER_QUERY_TABLE_NAME_KEY)
                    .unwrap_or(TRACE_TABLE_NAME);

                let table = get_table(ctx.clone(), self.catalog_manager(), table_name).await?;

                Ok(find_traces_rank_3(
                    table,
                    self.query_engine(),
                    filters,
                    vec![col(TIMESTAMP_COLUMN).sort(false, false)], // Sort by timestamp in descending order.
                )
                .await?)
            }
            _ => {
                // query all spans
                Ok(query_trace_table(
                    ctx,
                    self,
                    vec![wildcard()],
                    filters,
                    vec![col(TIMESTAMP_COLUMN).sort(false, false)], // Sort by timestamp in descending order.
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

    execute_trace_dataframe(dataframe).await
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

    execute_trace_dataframe(dataframe).await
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

    // collect to set
    let col_names = table_info
        .meta
        .field_column_names()
        .cloned()
        .collect::<HashSet<String>>();

    let df_context = create_df_context(instance.query_engine())?;

    let dataframe = df_context
        .read_table(Arc::new(DfTableProviderAdapter::new(table)))
        .context(DataFusionSnafu)?;

    let dataframe = dataframe.select(selects).context(DataFusionSnafu)?;

    // Apply all filters.
    let dataframe = filters
        .into_iter()
        .chain(tags.map_or(Ok(vec![]), |t| {
            tags_filters(&dataframe, t, data_model, &col_names)
        })?)
        .try_fold(dataframe, |df, expr| {
            df.filter(expr).context(DataFusionSnafu)
        })?;

    Ok(dataframe)
}

/// Executes `dataframe` and wraps its stream into an [`Output`] with dictionary
/// columns decoded to values.
async fn execute_trace_dataframe(dataframe: DataFrame) -> ServerResult<Output> {
    let stream = dataframe.execute_stream().await.context(DataFusionSnafu)?;

    let output = Output::new_with_stream(Box::pin(
        RecordBatchStreamAdapter::try_new(stream).context(CollectRecordbatchSnafu)?,
    ));

    output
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

    // Apply the sorts if needed.
    let dataframe = if !sorts.is_empty() {
        dataframe.sort(sorts).context(DataFusionSnafu)?
    } else {
        dataframe
    };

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

    // Execute the query and collect the result.
    let stream = dataframe.execute_stream().await.context(DataFusionSnafu)?;

    let output = Output::new_with_stream(Box::pin(
        RecordBatchStreamAdapter::try_new(stream).context(CollectRecordbatchSnafu)?,
    ));

    output
        .map_dictionary_to_values()
        .context(CollectRecordbatchSnafu)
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

fn json_tag_filters(
    dataframe: &DataFrame,
    tags: HashMap<String, JsonValue>,
) -> ServerResult<Vec<Expr>> {
    let has_resource_attributes = dataframe
        .schema()
        .has_column_with_unqualified_name(RESOURCE_ATTRIBUTES_COLUMN);
    let mut filters = vec![];

    // NOTE: The key of the tags may contain `.`, for example: `http.status_code`, so we need to use `["http.status_code"]` in json path to access the value.
    for (key, value) in tags.iter() {
        let (udf, value) = match value {
            JsonValue::String(value) => (JsonGetString::NAME, lit(value)),
            JsonValue::Number(value) if value.is_i64() => {
                (JsonGetInt::NAME, lit(value.as_i64().unwrap()))
            }
            JsonValue::Number(value) if value.is_f64() => {
                (JsonGetFloat::NAME, lit(value.as_f64().unwrap()))
            }
            JsonValue::Bool(value) => (JsonGetBool::NAME, lit(*value)),
            _ => continue,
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

/// Helper function to check if span_key or resource_key exists in col_names and create an expression.
/// If neither exists, logs a warning and returns None.
#[inline]
fn check_col_and_build_expr<F>(
    span_key: String,
    resource_key: String,
    key: &str,
    col_names: &HashSet<String>,
    expr_builder: F,
) -> Option<Expr>
where
    F: FnOnce(String) -> Expr,
{
    if col_names.contains(&span_key) {
        return Some(expr_builder(span_key));
    }
    if col_names.contains(&resource_key) {
        return Some(expr_builder(resource_key));
    }
    warn!("tag key {} not found in table columns", key);
    None
}

fn flatten_tag_filters(
    tags: HashMap<String, JsonValue>,
    col_names: &HashSet<String>,
) -> ServerResult<Vec<Expr>> {
    let filters = tags
        .into_iter()
        .filter_map(|(key, value)| {
            if key == KEY_OTEL_STATUS_ERROR_KEY && value == JsonValue::Bool(true) {
                return Some(col(SPAN_STATUS_CODE).eq(lit(SPAN_STATUS_ERROR)));
            }

            // TODO(shuiyisong): add more precise mapping from key to col name
            let span_key = format!("span_attributes.{key}");
            let resource_key = format!("resource_attributes.{key}");
            match value {
                JsonValue::String(value) => {
                    check_col_and_build_expr(span_key, resource_key, &key, col_names, |k| {
                        Expr::Column(Column::from_name(k)).eq(lit(value))
                    })
                }
                JsonValue::Number(value) => {
                    if value.is_f64() {
                        // safe to unwrap as checked previously
                        let value = value.as_f64().unwrap();
                        check_col_and_build_expr(span_key, resource_key, &key, col_names, |k| {
                            Expr::Column(Column::from_name(k)).eq(lit(value))
                        })
                    } else {
                        let value = value.as_i64().unwrap();
                        check_col_and_build_expr(span_key, resource_key, &key, col_names, |k| {
                            Expr::Column(Column::from_name(k)).eq(lit(value))
                        })
                    }
                }
                JsonValue::Bool(value) => {
                    check_col_and_build_expr(span_key, resource_key, &key, col_names, |k| {
                        Expr::Column(Column::from_name(k)).eq(lit(value))
                    })
                }
                JsonValue::Null => {
                    check_col_and_build_expr(span_key, resource_key, &key, col_names, |k| {
                        Expr::Column(Column::from_name(k)).is_null()
                    })
                }
                // not supported at the moment
                JsonValue::Array(_value) => None,
                JsonValue::Object(_value) => None,
            }
        })
        .collect();
    Ok(filters)
}

fn tags_filters(
    dataframe: &DataFrame,
    tags: HashMap<String, JsonValue>,
    data_model: Option<&str>,
    col_names: &HashSet<String>,
) -> ServerResult<Vec<Expr>> {
    match data_model {
        Some(table::requests::TABLE_DATA_MODEL_TRACE_V1) => flatten_tag_filters(tags, col_names),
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
    use datafusion::arrow::array::{ArrayRef, StringArray};
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use datafusion::arrow::record_batch::RecordBatch;
    use datafusion::prelude::SessionContext;

    use super::*;

    /// A flattened attribute column is named after the attribute key verbatim. The key is not
    /// identifier text, so a quote or a dot in it names that column and nothing else.
    #[tokio::test]
    async fn flatten_tag_filters_names_the_stored_attribute_column() {
        let col_names = [
            "span_attributes.a\"b",
            "span_attributes.Server.Port",
            "resource_attributes.host",
        ]
        .into_iter()
        .map(str::to_string)
        .collect::<HashSet<String>>();

        let mut filters = Vec::new();
        for (key, value, column) in [
            ("a\"b", "quote", "span_attributes.a\"b"),
            ("Server.Port", "8080", "span_attributes.Server.Port"),
            ("host", "localhost", "resource_attributes.host"),
        ] {
            let tag = flatten_tag_filters(
                HashMap::from([(key.to_string(), JsonValue::String(value.to_string()))]),
                &col_names,
            )
            .unwrap();
            assert_eq!(
                tag,
                vec![Expr::Column(Column::from_name(column)).eq(lit(value))],
                "key={key}"
            );
            filters.extend(tag);
        }

        let schema = Arc::new(Schema::new(vec![
            Field::new("span_attributes.a\"b", DataType::Utf8, true),
            Field::new("span_attributes.Server.Port", DataType::Utf8, true),
            Field::new("resource_attributes.host", DataType::Utf8, true),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(StringArray::from(vec!["quote"])) as ArrayRef,
                Arc::new(StringArray::from(vec!["8080"])) as ArrayRef,
                Arc::new(StringArray::from(vec!["localhost"])) as ArrayRef,
            ],
        )
        .unwrap();

        let ctx = SessionContext::new();
        let dataframe = filters
            .into_iter()
            .try_fold(ctx.read_batch(batch).unwrap(), |df, expr| df.filter(expr))
            .unwrap();
        let batches = dataframe.collect().await.unwrap();
        assert_eq!(
            batches.iter().map(|batch| batch.num_rows()).sum::<usize>(),
            1,
            "the tags select the row that carries their values"
        );
    }
}
