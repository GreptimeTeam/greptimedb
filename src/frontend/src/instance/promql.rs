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

use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::sync::Arc;
use std::time::SystemTime;

use auth::{PermissionTableTarget, PermissionTableTargets};
use catalog::information_schema::TABLES;
use client::OutputData;
use common_catalog::consts::{INFORMATION_SCHEMA_NAME, METRICS_EXEMPLARS_TABLE};
use common_catalog::format_full_table_name;
use common_error::ext::{BoxedError, ErrorExt};
use common_error::status_code::StatusCode;
use common_recordbatch::{RecordBatch, util};
use common_telemetry::tracing;
use datafusion_expr::{Expr, LogicalPlan};
use datatypes::arrow::array::{Array, UInt32Array};
use futures::StreamExt;
use promql_parser::label::{METRIC_NAME, Matcher, Matchers};
use query::promql;
use query::promql::planner::PromPlanner;
use servers::error::{self as server_error, ExecuteQuerySnafu};
use servers::prom_store::{FIELD_NAME_LABEL, METRIC_NAME_LABEL, is_database_selection_label};
use servers::prometheus;
use servers::prometheus_handler::{
    LabelValueMetric, LegacyQuery, MetadataPurpose, MetadataQueryResult, MetadataSelector,
    MetadataSeries, PrometheusHandler, metric_name_matches,
};
use session::context::QueryContextRef;
use snafu::{OptionExt, ResultExt};
use store_api::metric_engine_consts::{
    DATA_SCHEMA_TABLE_ID_COLUMN_NAME, LOGICAL_TABLE_METADATA_KEY, METRIC_ENGINE_NAME,
    is_metric_engine_internal_column,
};
use store_api::mito_engine_options::SST_FORMAT_KEY;
use store_api::storage::TableId;
use table::TableRef;

use crate::error::{
    CatalogSnafu, CollectRecordbatchSnafu, ExecLogicalPlanSnafu,
    PrometheusLabelValuesQueryPlanSnafu, PrometheusMetricNamesQueryPlanSnafu, ReadTableSnafu,
    Result, TableNotFoundSnafu, TableSnafu, UnexpectedColumnTypeSnafu,
};
use crate::instance::Instance;

/// Strips the output sort a PromQL plan ends with, keeping the plan schema intact.
///
/// Only the sort the caller would observe is removed: recursion stops at any other
/// node, so ordering consumed by windows, limits or PromQL extension nodes stays.
pub(super) fn remove_output_sort(plan: LogicalPlan) -> LogicalPlan {
    match plan {
        LogicalPlan::Sort(sort) if sort.fetch.is_none() => Arc::unwrap_or_clone(sort.input),
        LogicalPlan::Projection(mut projection) => {
            projection.input = Arc::new(remove_output_sort(Arc::unwrap_or_clone(projection.input)));
            LogicalPlan::Projection(projection)
        }
        plan => plan,
    }
}

impl Instance {
    /// Handles metric names query request, returns the names.
    #[tracing::instrument(skip_all)]
    pub(crate) async fn handle_query_metric_names(
        &self,
        matchers: Vec<Matcher>,
        schema: &str,
        ctx: &QueryContextRef,
    ) -> Result<Vec<String>> {
        let _timer = crate::metrics::PROMQL_QUERY_METRICS_ELAPSED
            .with_label_values(&[ctx.get_db_string().as_str()])
            .start_timer();

        let table = self
            .catalog_manager
            .table(
                ctx.current_catalog(),
                INFORMATION_SCHEMA_NAME,
                TABLES,
                Some(ctx),
            )
            .await
            .context(CatalogSnafu)?
            .with_context(|| TableNotFoundSnafu {
                table_name: "greptime.information_schema.tables",
            })?;

        let dataframe = self
            .query_engine
            .read_table(table)
            .with_context(|_| ReadTableSnafu {
                table_name: "greptime.information_schema.tables",
            })?;

        let logical_plan =
            prometheus::metric_name_matchers_to_plan(dataframe, matchers, schema, ctx)
                .context(PrometheusMetricNamesQueryPlanSnafu)?;

        let results = self
            .query_engine
            .execute(logical_plan, ctx.clone())
            .await
            .context(ExecLogicalPlanSnafu)?;

        let batches = match results.data {
            OutputData::Stream(stream) => util::collect(stream)
                .await
                .context(CollectRecordbatchSnafu)?,
            OutputData::RecordBatches(rbs) => rbs.take(),
            _ => unreachable!("should not happen"),
        };

        let mut results = Vec::with_capacity(batches.iter().map(|b| b.num_rows()).sum());

        for batch in batches {
            // Only one column the results, ensured by `prometheus::metric_name_matchers_to_plan`.
            batch
                .iter_column_as_string(0)
                .flatten()
                .for_each(|x| results.push(x))
        }

        Ok(results)
    }

    /// Handles a metric names query constrained by matchers on ordinary labels.
    ///
    /// [`Instance::handle_query_metric_names`] answers from table metadata, which
    /// cannot resolve a label matcher: whether a metric carries `pod="abc"` is a
    /// property of its data. The metric engine multiplexes the logical tables of
    /// one physical table into a region holding the union of their label columns
    /// alongside `__table_id`, so a single distinct scan per physical table
    /// resolves the matchers for all of its logical tables at once.
    ///
    /// Only metric engine tables are covered. Tables on other engines share no
    /// column space to scan, and a scan per table does not scale to the table
    /// counts this API is expected to answer over.
    #[tracing::instrument(skip_all)]
    pub(crate) async fn handle_query_metric_names_by_labels(
        &self,
        matchers: Vec<Matcher>,
        schema: &str,
        start: SystemTime,
        end: SystemTime,
        ctx: &QueryContextRef,
    ) -> Result<Vec<String>> {
        let _timer = crate::metrics::PROMQL_QUERY_METRICS_ELAPSED
            .with_label_values(&[ctx.get_db_string().as_str()])
            .start_timer();

        let catalog = ctx.current_catalog();
        let mut table_ids = HashSet::new();
        for physical in self.physical_metric_tables(catalog, schema, ctx).await? {
            table_ids.extend(
                self.scan_matching_table_ids(physical, &matchers, start, end, ctx)
                    .await?,
            );
        }

        // Batch-resolve only the ids the scan produced. An id dropped between the
        // scan and here simply has no entry.
        let table_ids = table_ids.into_iter().collect::<Vec<_>>();
        let mut names = self
            .catalog_manager
            .tables_by_ids(catalog, schema, &table_ids)
            .await
            .context(CatalogSnafu)?
            .into_iter()
            .map(|table| table.table_info().name.clone())
            .collect::<Vec<_>>();
        names.sort_unstable();
        Ok(names)
    }

    /// Runs one batch metadata query for the HTTP Prometheus metadata endpoints.
    #[tracing::instrument(skip_all)]
    pub(crate) async fn handle_query_metadata(
        &self,
        purpose: MetadataPurpose,
        selectors: Vec<MetadataSelector>,
        start: Option<SystemTime>,
        end: Option<SystemTime>,
        ctx: &QueryContextRef,
    ) -> server_error::Result<MetadataQueryResult> {
        if selectors.is_empty() && matches!(&purpose, MetadataPurpose::Labels) {
            return self.metadata_all_labels(ctx).await;
        }
        let selectors =
            if selectors.is_empty() && matches!(&purpose, MetadataPurpose::LabelValues(_)) {
                vec![MetadataSelector {
                    query: String::new(),
                    schema: ctx.current_schema().to_string(),
                    name_matchers: Vec::new(),
                    matchers: Vec::new(),
                    exact_metric: None,
                    legacy_only: false,
                }]
            } else {
                selectors
            };
        self.metadata_query(selectors, purpose, start, end, ctx)
            .await
    }

    async fn metadata_all_labels(
        &self,
        ctx: &QueryContextRef,
    ) -> server_error::Result<MetadataQueryResult> {
        let mut tables =
            self.catalog_manager
                .tables(ctx.current_catalog(), ctx.current_schema(), None);
        let mut values = Vec::new();
        let mut targets = Vec::new();
        while let Some(table) = tables.next().await {
            let table = map_server_query_result(table.context(CatalogSnafu))?;
            if is_metadata_internal_table(&table) {
                continue;
            }
            targets.push(PermissionTableTarget::new(
                ctx.current_catalog(),
                ctx.current_schema(),
                table.table_info().name.as_str(),
            ));
            for column in table.primary_key_columns() {
                if column.name != DATA_SCHEMA_TABLE_ID_COLUMN_NAME
                    && column.name != DATA_SCHEMA_TSID_COLUMN_NAME
                {
                    values.push(column.name.clone());
                }
            }
        }
        PrometheusHandler::check_query_target_permission(
            self,
            PermissionTableTargets::resolved(targets),
            ctx,
        )
        .await?;
        values.push(METRIC_NAME_LABEL.to_string());
        Ok(MetadataQueryResult {
            values,
            ..Default::default()
        })
    }

    async fn metadata_schema_tables(
        &self,
        schema: &str,
        ctx: &QueryContextRef,
    ) -> Result<Vec<TableRef>> {
        let mut tables = self
            .catalog_manager
            .tables(ctx.current_catalog(), schema, Some(ctx));
        let mut resolved = Vec::new();
        while let Some(table) = tables.next().await {
            resolved.push(table.context(CatalogSnafu)?);
        }
        Ok(resolved)
    }

    async fn metadata_table(
        &self,
        schema: &str,
        table: &str,
        ctx: &QueryContextRef,
    ) -> Result<Option<TableRef>> {
        self.catalog_manager
            .table(ctx.current_catalog(), schema, table, Some(ctx))
            .await
            .context(CatalogSnafu)
    }

    async fn narthex_logical_metric_table(
        &self,
        schema: &str,
        table: &TableRef,
        ctx: &QueryContextRef,
    ) -> Result<bool> {
        let info = table.table_info();
        if info.meta.engine != METRIC_ENGINE_NAME
            || info.is_physical_table()
            || info.name == METRICS_EXEMPLARS_TABLE
        {
            return Ok(false);
        }
        let Some(physical_name) = info
            .meta
            .options
            .extra_options
            .get(LOGICAL_TABLE_METADATA_KEY)
            .filter(|name| !name.is_empty())
        else {
            return Ok(false);
        };
        let Some(physical) = self.metadata_table(schema, physical_name, ctx).await? else {
            return Ok(false);
        };
        Ok(is_narthex_physical_table(&physical))
    }

    async fn metadata_candidate_tables(
        &self,
        schema: &str,
        name_matchers: &[Matcher],
        ctx: &QueryContextRef,
    ) -> server_error::Result<(Vec<TableRef>, Vec<String>)> {
        let tables = map_server_query_result(self.metadata_schema_tables(schema, ctx).await)?;
        let narthex_physical = narthex_physical_names(&tables);
        let mut candidates = Vec::new();
        for table in &tables {
            if is_metadata_internal_table(table) {
                continue;
            }
            if !metric_name_matches(&table.table_info().name, name_matchers) {
                continue;
            }
            candidates.push(table.clone());
        }
        let names = candidates
            .iter()
            .map(|table| table.table_info().name.clone())
            .collect::<Vec<_>>();
        let allowed = PrometheusHandler::filter_metadata_metric_names(self, names, schema, ctx)
            .await?
            .into_iter()
            .collect::<HashSet<_>>();
        let mut narthex_tables = Vec::new();
        let mut legacy_names = Vec::new();
        for table in candidates {
            let name = table.table_info().name.clone();
            if !allowed.contains(&name) {
                continue;
            }
            if is_narthex_logical_table(&table, &narthex_physical) {
                narthex_tables.push(table);
            } else if is_logical_metric_table(&table) {
                legacy_names.push(name);
            }
        }
        Ok((narthex_tables, legacy_names))
    }

    async fn metadata_query(
        &self,
        selectors: Vec<MetadataSelector>,
        purpose: MetadataPurpose,
        start: Option<SystemTime>,
        end: Option<SystemTime>,
        ctx: &QueryContextRef,
    ) -> server_error::Result<MetadataQueryResult> {
        let mut values = Vec::new();
        let mut series = Vec::new();
        let mut legacy_queries = Vec::new();
        for selector in selectors {
            if selector.legacy_only {
                if matches!(&purpose, MetadataPurpose::Labels | MetadataPurpose::Series) {
                    legacy_queries.push(LegacyQuery {
                        query: selector.query,
                        metric_names: None,
                    });
                }
                continue;
            }
            if let Some(metric) = selector.exact_metric.clone() {
                if matches!(&purpose, MetadataPurpose::LabelValues(_))
                    && !metric_name_matches(&metric, &selector.name_matchers)
                {
                    continue;
                }
                let schema = selector.schema;
                let table =
                    map_server_query_result(self.metadata_table(&schema, &metric, ctx).await)?;
                let is_narthex = match table {
                    Some(ref table) => map_server_query_result(
                        self.narthex_logical_metric_table(&schema, table, ctx).await,
                    )?,
                    None => false,
                };
                match &purpose {
                    MetadataPurpose::Labels | MetadataPurpose::Series => {
                        if is_narthex {
                            if let Some(table) = table {
                                let rows = map_server_query_result(
                                    self.scan_table_series_labels(
                                        table,
                                        selector.matchers,
                                        start,
                                        end,
                                        ctx,
                                    )
                                    .await,
                                )?;
                                record_metadata_rows(
                                    &purpose,
                                    metric,
                                    rows,
                                    &mut values,
                                    &mut series,
                                );
                                continue;
                            }
                        }
                        legacy_queries.push(LegacyQuery {
                            query: selector.query,
                            metric_names: None,
                        });
                    }
                    MetadataPurpose::LabelValues(label_name) => {
                        let Some(table) = table else {
                            continue;
                        };
                        let kind = if is_narthex {
                            LabelValueMetric::Discovered(metric)
                        } else {
                            LabelValueMetric::Exact(metric)
                        };
                        values.extend(
                            self.query_metadata_label_values(
                                kind,
                                label_name,
                                selector.matchers,
                                start,
                                end,
                                ctx,
                            )
                            .await?,
                        );
                    }
                }
                continue;
            }
            let (tables, legacy_names) = self
                .metadata_candidate_tables(&selector.schema, &selector.name_matchers, ctx)
                .await?;
            match &purpose {
                MetadataPurpose::Labels | MetadataPurpose::Series => {
                    for table in tables {
                        let metric = table.table_info().name.clone();
                        let rows = map_server_query_result(
                            self.scan_table_series_labels(
                                table,
                                selector.matchers.clone(),
                                start,
                                end,
                                ctx,
                            )
                            .await,
                        )?;
                        record_metadata_rows(&purpose, metric, rows, &mut values, &mut series);
                    }
                    if matches!(&purpose, MetadataPurpose::Series)
                        && !selector.name_matchers.is_empty()
                        && !legacy_names.is_empty()
                    {
                        legacy_queries.push(LegacyQuery {
                            query: selector.query,
                            metric_names: Some(legacy_names),
                        });
                    }
                }
                MetadataPurpose::LabelValues(label_name) => {
                    for table in tables {
                        let table_name = table.table_info().name.clone();
                        values.extend(
                            self.query_metadata_label_values(
                                LabelValueMetric::Discovered(table_name),
                                label_name,
                                selector.matchers.clone(),
                                start,
                                end,
                                ctx,
                            )
                            .await?,
                        );
                    }
                }
            }
        }
        Ok(MetadataQueryResult {
            values,
            series,
            legacy_queries,
        })
    }

    async fn query_metadata_label_values(
        &self,
        metric: LabelValueMetric,
        label_name: &str,
        matchers: Vec<Matcher>,
        start: Option<SystemTime>,
        end: Option<SystemTime>,
        ctx: &QueryContextRef,
    ) -> server_error::Result<Vec<String>> {
        match PrometheusHandler::query_label_values(
            self,
            metric,
            label_name.to_string(),
            matchers,
            start,
            end,
            ctx,
        )
        .await
        {
            Ok(values) => Ok(values),
            Err(error)
                if error.status_code() == StatusCode::TableNotFound
                    || error.status_code() == StatusCode::TableColumnNotFound =>
            {
                Ok(Vec::new())
            }
            Err(error) => Err(error),
        }
    }

    async fn scan_table_series_labels(
        &self,
        table: TableRef,
        matchers: Vec<Matcher>,
        start: Option<SystemTime>,
        end: Option<SystemTime>,
        ctx: &QueryContextRef,
    ) -> Result<Vec<BTreeMap<String, String>>> {
        let Some((tag_names, matchers)) = logical_metric_label_scan(&table, None, matchers) else {
            return Ok(Vec::new());
        };
        let batches = self
            .scan_distinct_series_labels(table, matchers, tag_names.clone(), start, end, ctx)
            .await?;
        Ok(collect_series_label_rows(batches, &tag_names))
    }

    /// Returns the metric engine physical tables of a schema.
    ///
    /// Their data regions carry the union of their logical tables' label columns,
    /// so scanning these covers every metric of the schema.
    async fn physical_metric_tables(
        &self,
        catalog: &str,
        schema: &str,
        ctx: &QueryContextRef,
    ) -> Result<Vec<TableRef>> {
        let mut tables = self.catalog_manager.tables(catalog, schema, Some(ctx));
        let mut physical_tables = Vec::new();

        while let Some(table) = tables.next().await {
            let table = table.context(CatalogSnafu)?;
            if table.table_info().is_physical_table() {
                physical_tables.push(table);
            }
        }

        Ok(physical_tables)
    }

    fn distinct_scan_input(
        &self,
        table: &TableRef,
        matchers: Vec<Matcher>,
    ) -> Result<(LogicalPlan, Vec<Expr>)> {
        let dataframe = self
            .query_engine
            .read_table(table.clone())
            .with_context(|_| ReadTableSnafu {
                table_name: table.table_info().full_table_name(),
            })?;

        let scan_plan = dataframe.into_unoptimized_plan();
        let conditions = PromPlanner::matchers_to_expr(Matchers::new(matchers), scan_plan.schema())
            .context(PrometheusLabelValuesQueryPlanSnafu)?;
        Ok((scan_plan, conditions))
    }

    async fn execute_distinct_query(
        &self,
        logical_plan: LogicalPlan,
        ctx: &QueryContextRef,
    ) -> Result<Vec<RecordBatch>> {
        let results = self
            .query_engine
            .execute(logical_plan, ctx.clone())
            .await
            .context(ExecLogicalPlanSnafu)?;

        match results.data {
            OutputData::Stream(stream) => {
                util::collect(stream).await.context(CollectRecordbatchSnafu)
            }
            OutputData::RecordBatches(rbs) => Ok(rbs.take()),
            _ => unreachable!("should not happen"),
        }
    }

    /// Scans `table` for the distinct values of `column` that match `matchers`
    /// within the optional inclusive time range.
    ///
    /// Callers look the table up and decode the batches; the plan between is the
    /// same whether the projected column is a label or `__table_id`.
    async fn scan_distinct_column(
        &self,
        table: TableRef,
        matchers: Vec<Matcher>,
        column: String,
        start: Option<SystemTime>,
        end: Option<SystemTime>,
        ctx: &QueryContextRef,
    ) -> Result<Vec<RecordBatch>> {
        let (scan_plan, conditions) = self.distinct_scan_input(&table, matchers)?;
        let logical_plan = promql::label_values::rewrite_label_values_query_with_bounds(
            table, scan_plan, conditions, column, start, end,
        )
        .context(PrometheusLabelValuesQueryPlanSnafu)?;
        self.execute_distinct_query(logical_plan, ctx).await
    }

    /// Scans `table` for the distinct tag tuples that match `matchers` within the
    /// optional inclusive time range.
    async fn scan_distinct_series_labels(
        &self,
        table: TableRef,
        matchers: Vec<Matcher>,
        tag_names: Vec<String>,
        start: Option<SystemTime>,
        end: Option<SystemTime>,
        ctx: &QueryContextRef,
    ) -> Result<Vec<RecordBatch>> {
        let (scan_plan, conditions) = self.distinct_scan_input(&table, matchers)?;
        let logical_plan = promql::label_values::rewrite_series_labels_query(
            table, scan_plan, conditions, tag_names, start, end,
        )
        .context(PrometheusLabelValuesQueryPlanSnafu)?;
        self.execute_distinct_query(logical_plan, ctx).await
    }

    /// Returns the `__table_id`s of `physical` carrying a row that matches every
    /// matcher within the time range.
    async fn scan_matching_table_ids(
        &self,
        physical: TableRef,
        matchers: &[Matcher],
        start: SystemTime,
        end: SystemTime,
        ctx: &QueryContextRef,
    ) -> Result<Vec<TableId>> {
        // `__table_id` attributes a row to its logical table, and a physical
        // table that never took a column from one does not expose it. Skipping
        // such a table can only miss a metric carrying no labels at all.
        if physical
            .schema()
            .column_schema_by_name(DATA_SCHEMA_TABLE_ID_COLUMN_NAME)
            .is_none()
        {
            return Ok(Vec::new());
        }

        let table_name = physical.table_info().full_table_name();
        let batches = self
            .scan_distinct_column(
                physical,
                matchers.to_vec(),
                DATA_SCHEMA_TABLE_ID_COLUMN_NAME.to_string(),
                Some(start),
                Some(end),
                ctx,
            )
            .await?;

        let mut table_ids = Vec::new();
        for batch in batches {
            // Only one column in results, ensured by `rewrite_label_values_query`.
            let column = batch.column(0);
            let ids = column
                .as_any()
                .downcast_ref::<UInt32Array>()
                .with_context(|| UnexpectedColumnTypeSnafu {
                    table_name: table_name.clone(),
                    column: DATA_SCHEMA_TABLE_ID_COLUMN_NAME,
                    data_type: column.data_type().to_string(),
                })?;
            table_ids.extend(ids.iter().flatten());
        }

        Ok(table_ids)
    }

    /// Handles label values query request, returns the values.
    #[tracing::instrument(skip_all)]
    pub(crate) async fn handle_query_label_values(
        &self,
        metric: LabelValueMetric,
        target: PermissionTableTarget,
        label_name: String,
        matchers: Vec<Matcher>,
        (start, end): (Option<SystemTime>, Option<SystemTime>),
        ctx: &QueryContextRef,
    ) -> Result<Vec<String>> {
        let full_table_name =
            format_full_table_name(&target.catalog, &target.schema, &target.table);
        let table = self
            .catalog_manager
            .table(&target.catalog, &target.schema, &target.table, Some(ctx))
            .await
            .context(CatalogSnafu)?
            .with_context(|| TableNotFoundSnafu {
                table_name: full_table_name.clone(),
            })?;

        let matchers = match metric {
            LabelValueMetric::Exact(_) => {
                // Check label column existence before building the query plan so a missing label
                // can be reported as `TableColumnNotFound` and handled like Prometheus expects.
                if table.schema().column_schema_by_name(&label_name).is_none() {
                    return table::error::ColumnNotExistsSnafu {
                        column_name: label_name,
                        table_name: full_table_name,
                    }
                    .fail()
                    .context(TableSnafu);
                }
                matchers
            }
            LabelValueMetric::Discovered(_) => {
                let Some((_, matchers)) =
                    logical_metric_label_scan(&table, Some(&label_name), matchers)
                else {
                    return Ok(Vec::new());
                };
                matchers
            }
        };

        let batches = self
            .scan_distinct_column(table, matchers, label_name, start, end, ctx)
            .await?;

        let mut results = Vec::with_capacity(batches.iter().map(|b| b.num_rows()).sum());
        for batch in batches {
            // Only one column in results, ensured by `prometheus::label_values_matchers_to_plan`.
            batch
                .iter_column_as_string(0)
                .flatten()
                .for_each(|x| results.push(x))
        }

        Ok(results)
    }
}

fn map_server_query_result<T>(result: Result<T>) -> server_error::Result<T> {
    result.map_err(BoxedError::new).context(ExecuteQuerySnafu)
}

fn is_metadata_internal_table(table: &TableRef) -> bool {
    let info = table.table_info();
    info.is_physical_table() || info.name == METRICS_EXEMPLARS_TABLE
}

fn narthex_physical_names(tables: &[TableRef]) -> HashSet<String> {
    tables
        .iter()
        .filter(|table| is_narthex_physical_table(table))
        .map(|table| table.table_info().name.clone())
        .collect()
}

fn is_narthex_logical_table(table: &TableRef, narthex_physical: &HashSet<String>) -> bool {
    let info = table.table_info();
    info.meta.engine == METRIC_ENGINE_NAME
        && !info.is_physical_table()
        && info.name != METRICS_EXEMPLARS_TABLE
        && info
            .meta
            .options
            .extra_options
            .get(LOGICAL_TABLE_METADATA_KEY)
            .is_some_and(|physical| !physical.is_empty() && narthex_physical.contains(physical))
}

fn record_metadata_rows(
    purpose: &MetadataPurpose,
    metric: String,
    rows: Vec<BTreeMap<String, String>>,
    values: &mut Vec<String>,
    series: &mut Vec<MetadataSeries>,
) {
    if matches!(purpose, MetadataPurpose::Labels) {
        extend_metadata_labels(values, rows);
    } else {
        for labels in rows {
            series.push(MetadataSeries {
                metric: metric.clone(),
                labels,
            });
        }
    }
}

fn extend_metadata_labels(labels: &mut Vec<String>, rows: Vec<BTreeMap<String, String>>) {
    if rows.is_empty() {
        return;
    }
    labels.push(METRIC_NAME_LABEL.to_string());
    for row in rows {
        labels.extend(row.into_keys());
    }
}

/// Returns whether `table` is a logical metric table.
fn is_logical_metric_table(table: &TableRef) -> bool {
    let info = table.table_info();
    info.meta.engine == METRIC_ENGINE_NAME
        && !info.is_physical_table()
        && info
            .meta
            .options
            .extra_options
            .contains_key(LOGICAL_TABLE_METADATA_KEY)
}

/// Returns whether `table` is a metric engine physical table with Narthex
/// storage.
fn is_narthex_physical_table(table: &TableRef) -> bool {
    let info = table.table_info();
    info.meta.engine == METRIC_ENGINE_NAME
        && info.is_physical_table()
        && info
            .meta
            .options
            .extra_options
            .get(SST_FORMAT_KEY)
            .is_some_and(|format| format == "narthex")
}

/// Returns whether a matcher selects a table or schema rather than a label column.
fn is_selection_matcher(name: &str) -> bool {
    name == FIELD_NAME_LABEL || is_database_selection_label(name)
}

/// Returns whether `name` is reserved by Prometheus rather than a table tag.
fn is_reserved_label(name: &str) -> bool {
    name == METRIC_NAME || is_selection_matcher(name)
}

/// Returns the real row key tags of a logical metric table.
fn metric_tag_names(table: &TableRef) -> Vec<String> {
    let info = table.table_info();
    let time_index = info
        .meta
        .schema
        .timestamp_column()
        .map(|column| column.name.as_str());
    info.meta
        .row_key_column_names()
        .filter(|name| {
            let name = name.as_str();
            !is_metric_engine_internal_column(name)
                && Some(name) != time_index
                && !is_reserved_label(name)
        })
        .cloned()
        .collect()
}

/// Restricts `matchers` to real tags, applying missing-label semantics to the rest.
///
/// Returns `None` when a non-tag matcher rejects the empty string, which leaves
/// the table with no matching series.
fn metric_tag_matchers(tag_names: &[String], matchers: Vec<Matcher>) -> Option<Vec<Matcher>> {
    let mut filtered = Vec::with_capacity(matchers.len());
    for matcher in matchers {
        if is_selection_matcher(&matcher.name) {
            continue;
        }
        if tag_names.iter().any(|tag| tag == &matcher.name) {
            filtered.push(matcher);
        } else if !matcher.is_match("") {
            return None;
        }
    }
    Some(filtered)
}

/// Resolves the tags and tag-only matchers of a logical metric table.
///
/// Returns `None` when the table is not a logical metric table, when
/// `label_name` is not a tag, or when a matcher excludes the missing-label
/// value, so callers return no rows without reading non-tag columns.
fn logical_metric_label_scan(
    table: &TableRef,
    label_name: Option<&str>,
    matchers: Vec<Matcher>,
) -> Option<(Vec<String>, Vec<Matcher>)> {
    if !is_logical_metric_table(table) {
        return None;
    }
    let tag_names = metric_tag_names(table);
    if label_name.is_some_and(|label| !tag_names.iter().any(|tag| tag == label)) {
        return None;
    }
    let matchers = metric_tag_matchers(&tag_names, matchers)?;
    Some((tag_names, matchers))
}

fn collect_series_label_rows(
    batches: Vec<RecordBatch>,
    tag_names: &[String],
) -> Vec<BTreeMap<String, String>> {
    let mut rows = BTreeSet::new();
    for batch in batches {
        if tag_names.is_empty() {
            if batch.num_rows() > 0 {
                rows.insert(BTreeMap::new());
            }
            continue;
        }
        let columns = tag_names
            .iter()
            .enumerate()
            .map(|(index, name)| {
                (
                    name.clone(),
                    batch.iter_column_as_string(index).collect::<Vec<_>>(),
                )
            })
            .collect::<Vec<_>>();
        for row in 0..batch.num_rows() {
            let mut labels = BTreeMap::new();
            for (name, values) in &columns {
                if let Some(Some(value)) = values.get(row)
                    && !value.is_empty()
                {
                    labels.insert(name.clone(), value.clone());
                }
            }
            rows.insert(labels);
        }
    }
    rows.into_iter().collect()
}

#[cfg(test)]
mod tests {
    use datafusion::arrow::array::Int64Array;
    use datafusion::datasource::provider_as_source;
    use datafusion::prelude::{SessionConfig, SessionContext};
    use datafusion_expr::{LogicalPlanBuilder, Sort, col, lit};
    use datatypes::prelude::ConcreteDataType;
    use datatypes::schema::{ColumnSchema, Schema};
    use datatypes::vectors::{StringVector, VectorRef};
    use promql_parser::label::MatchOp;
    use store_api::metric_engine_consts::{
        DATA_SCHEMA_TSID_COLUMN_NAME, PHYSICAL_TABLE_METADATA_KEY,
    };
    use table::metadata::{TableInfoBuilder, TableMetaBuilder};
    use table::requests::TableOptions;
    use table::table::adapter::DfTableProviderAdapter;
    use table::test_util::EmptyTable;

    use super::*;

    #[tokio::test]
    async fn remove_output_sort_keeps_schema_and_row_selection() {
        let input =
            LogicalPlanBuilder::values(vec![vec![lit(3_i64)], vec![lit(1_i64)], vec![lit(2_i64)]])
                .unwrap()
                .build()
                .unwrap();
        let sort = Sort {
            expr: vec![col("column1").sort(true, false)],
            input: Arc::new(input),
            fetch: None,
        };
        let projected = LogicalPlanBuilder::from(LogicalPlan::Sort(sort.clone()))
            .project(vec![col("column1").alias("sample")])
            .unwrap()
            .project(vec![col("sample")])
            .unwrap()
            .build()
            .unwrap();
        // The root sort is removed, but the sort feeding the limit selects the rows.
        let limited = LogicalPlanBuilder::from(LogicalPlan::Sort(sort.clone()))
            .limit(0, Some(2))
            .unwrap()
            .sort(vec![col("column1").sort(false, false)])
            .unwrap()
            .build()
            .unwrap();
        let fetched = LogicalPlan::Sort(Sort {
            fetch: Some(2),
            ..sort.clone()
        });

        let context =
            SessionContext::new_with_config(SessionConfig::new().with_target_partitions(1));
        for (name, plan, expected) in [
            ("root", LogicalPlan::Sort(sort), vec![3, 1, 2]),
            ("projection", projected, vec![3, 1, 2]),
            ("sort below limit", limited, vec![1, 2]),
            ("fetch", fetched, vec![1, 2]),
        ] {
            let schema = plan.schema().clone();
            let plan = remove_output_sort(plan);
            assert_eq!(plan.schema(), &schema, "{name}");
            let output = context
                .execute_logical_plan(plan)
                .await
                .unwrap()
                .collect()
                .await
                .unwrap();
            let values = output
                .iter()
                .flat_map(|batch| {
                    batch
                        .column(0)
                        .as_any()
                        .downcast_ref::<Int64Array>()
                        .unwrap()
                        .values()
                        .iter()
                        .copied()
                })
                .collect::<Vec<_>>();
            assert_eq!(values, expected, "{name}");
        }
    }

    #[test]
    fn series_label_rows_omit_empty_and_missing_tags() {
        let schema = Arc::new(Schema::new(vec![
            ColumnSchema::new("host", ConcreteDataType::string_datatype(), true),
            ColumnSchema::new("zone", ConcreteDataType::string_datatype(), true),
        ]));
        let batch = RecordBatch::new(
            schema,
            vec![
                Arc::new(StringVector::from(vec![Some("api"), Some(""), Some("api")])) as VectorRef,
                Arc::new(StringVector::from(vec![Some("east"), Some("west"), None])) as VectorRef,
            ],
        )
        .unwrap();
        let rows = collect_series_label_rows(
            vec![batch.clone(), batch],
            &["host".to_string(), "zone".to_string()],
        );
        assert_eq!(
            rows,
            vec![
                BTreeMap::from([("host".to_string(), "api".to_string())]),
                BTreeMap::from([
                    ("host".to_string(), "api".to_string()),
                    ("zone".to_string(), "east".to_string()),
                ]),
                BTreeMap::from([("zone".to_string(), "west".to_string())]),
            ]
        );
    }

    fn metric_table_with_schema(physical: bool) -> TableRef {
        metric_table_with_format(physical, None)
    }

    fn metric_table_with_format(physical: bool, sst_format: Option<&str>) -> TableRef {
        let schema = Arc::new(Schema::new(vec![
            ColumnSchema::new("host", ConcreteDataType::string_datatype(), false),
            ColumnSchema::new("zone", ConcreteDataType::string_datatype(), true),
            ColumnSchema::new(
                "greptime_timestamp",
                ConcreteDataType::timestamp_millisecond_datatype(),
                false,
            )
            .with_time_index(true),
            ColumnSchema::new("value", ConcreteDataType::float64_datatype(), true),
            ColumnSchema::new(
                DATA_SCHEMA_TABLE_ID_COLUMN_NAME,
                ConcreteDataType::uint32_datatype(),
                false,
            ),
            ColumnSchema::new(
                DATA_SCHEMA_TSID_COLUMN_NAME,
                ConcreteDataType::uint64_datatype(),
                false,
            ),
            ColumnSchema::new(METRIC_NAME, ConcreteDataType::string_datatype(), true),
        ]));
        let mut options = TableOptions::default();
        options.extra_options.insert(
            if physical {
                PHYSICAL_TABLE_METADATA_KEY
            } else {
                LOGICAL_TABLE_METADATA_KEY
            }
            .to_string(),
            "physical_metric".to_string(),
        );
        if let Some(sst_format) = sst_format {
            options
                .extra_options
                .insert(SST_FORMAT_KEY.to_string(), sst_format.to_string());
        }
        let meta = TableMetaBuilder::empty()
            .schema(schema)
            .primary_key_indices(vec![0, 1, 4, 5, 6])
            .value_indices(vec![3])
            .engine(METRIC_ENGINE_NAME.to_string())
            .next_column_id(7)
            .options(options)
            .build()
            .unwrap();
        let info = TableInfoBuilder::default()
            .name("cpu_usage")
            .meta(meta)
            .build()
            .unwrap();
        EmptyTable::from_table_info(&info)
    }

    fn scan_plan(table: &TableRef) -> LogicalPlan {
        let source = provider_as_source(Arc::new(DfTableProviderAdapter::new(table.clone())));
        LogicalPlanBuilder::scan("cpu_usage", source, None)
            .unwrap()
            .build()
            .unwrap()
    }

    #[test]
    fn metric_tags_only_include_real_row_key_tags() {
        let table = metric_table_with_schema(false);
        assert!(is_logical_metric_table(&table));
        assert_eq!(
            metric_tag_names(&table),
            vec!["host".to_string(), "zone".to_string()]
        );
        assert!(!is_logical_metric_table(&metric_table_with_schema(true)));
    }

    #[test]
    fn narthex_physical_table_requires_narthex_format() {
        assert!(is_narthex_physical_table(&metric_table_with_format(
            true,
            Some("narthex")
        )));
        for table in [
            metric_table_with_format(true, Some("flat")),
            metric_table_with_format(true, None),
            metric_table_with_format(false, Some("narthex")),
        ] {
            assert!(!is_narthex_physical_table(&table));
        }
    }

    #[test]
    fn discovered_label_projection_rejects_non_tags() {
        let table = metric_table_with_schema(false);
        for label in [
            "value",
            "greptime_timestamp",
            DATA_SCHEMA_TABLE_ID_COLUMN_NAME,
            DATA_SCHEMA_TSID_COLUMN_NAME,
            METRIC_NAME,
            "__schema__",
            "__field__",
        ] {
            assert!(
                logical_metric_label_scan(&table, Some(label), vec![]).is_none(),
                "{label}"
            );
        }

        let (tag_names, matchers) = logical_metric_label_scan(
            &table,
            Some("host"),
            vec![Matcher::new(MatchOp::Equal, "host", "a")],
        )
        .unwrap();
        assert_eq!(tag_names, vec!["host".to_string(), "zone".to_string()]);
        assert_eq!(matchers, vec![Matcher::new(MatchOp::Equal, "host", "a")]);
        assert!(
            logical_metric_label_scan(&metric_table_with_schema(true), Some("host"), vec![])
                .is_none()
        );
    }

    fn regex_matcher(label: &str, value: &str) -> Matcher {
        Matcher::new_matcher(
            promql_parser::parser::token::T_EQL_REGEX,
            label.to_string(),
            value.to_string(),
        )
        .unwrap()
    }

    #[test]
    fn non_tag_matchers_follow_missing_label_semantics() {
        let table = metric_table_with_schema(false);
        for label in [
            "value",
            "greptime_timestamp",
            DATA_SCHEMA_TABLE_ID_COLUMN_NAME,
            DATA_SCHEMA_TSID_COLUMN_NAME,
            METRIC_NAME,
        ] {
            for (matcher, matches) in [
                (Matcher::new(MatchOp::Equal, label, ""), true),
                (Matcher::new(MatchOp::NotEqual, label, "42"), true),
                (regex_matcher(label, ".*"), true),
                (Matcher::new(MatchOp::Equal, label, "42"), false),
                (Matcher::new(MatchOp::NotEqual, label, ""), false),
                (regex_matcher(label, ".+"), false),
            ] {
                let scan = logical_metric_label_scan(&table, Some("host"), vec![matcher.clone()]);
                if matches {
                    assert_eq!(
                        scan,
                        Some((
                            vec!["host".to_string(), "zone".to_string()],
                            Vec::<Matcher>::new(),
                        )),
                        "{label}: {matcher:?}"
                    );
                } else {
                    assert!(scan.is_none(), "{label}: {matcher:?}");
                }
            }
        }

        let matchers = vec![
            Matcher::new(MatchOp::Equal, "host", "a"),
            Matcher::new(MatchOp::NotEqual, "value", "42"),
            Matcher::new(MatchOp::Equal, "__schema__", "private"),
        ];
        let (_, matchers) = logical_metric_label_scan(&table, Some("host"), matchers).unwrap();
        assert_eq!(matchers, vec![Matcher::new(MatchOp::Equal, "host", "a")]);
    }

    #[test]
    fn series_label_scan_matches_tags_and_missing_labels() {
        let table = metric_table_with_schema(false);
        let (tag_names, matchers) = logical_metric_label_scan(
            &table,
            None,
            vec![
                Matcher::new(MatchOp::NotEqual, "value", "42"),
                Matcher::new(MatchOp::Equal, "zone", "east"),
            ],
        )
        .unwrap();
        assert_eq!(tag_names, vec!["host".to_string(), "zone".to_string()]);
        assert_eq!(matchers, vec![Matcher::new(MatchOp::Equal, "zone", "east")]);
        assert!(
            logical_metric_label_scan(
                &table,
                None,
                vec![Matcher::new(MatchOp::Equal, "value", "42")],
            )
            .is_none()
        );
        assert!(logical_metric_label_scan(&metric_table_with_schema(true), None, vec![]).is_none());
    }

    #[test]
    fn discovered_label_plan_only_reads_tags() {
        let table = metric_table_with_schema(false);
        let (_, matchers) = logical_metric_label_scan(
            &table,
            Some("host"),
            vec![
                Matcher::new(MatchOp::Equal, "host", "a"),
                Matcher::new(MatchOp::NotEqual, "value", "42"),
                Matcher::new(MatchOp::Equal, "greptime_timestamp", ""),
                Matcher::new(MatchOp::Equal, DATA_SCHEMA_TABLE_ID_COLUMN_NAME, ""),
            ],
        )
        .unwrap();
        let plan = scan_plan(&table);
        let conditions =
            PromPlanner::matchers_to_expr(Matchers::new(matchers), plan.schema()).unwrap();
        let plan = promql::label_values::rewrite_label_values_query_with_bounds(
            table,
            plan,
            conditions,
            "host".to_string(),
            None,
            None,
        )
        .unwrap();
        assert_eq!(plan.schema().fields().len(), 1);
        assert_eq!(plan.schema().fields()[0].name(), "host");

        let LogicalPlan::Distinct(distinct) = &plan else {
            panic!("expected distinct, got {plan:?}");
        };
        let LogicalPlan::Projection(projection) = distinct.input().as_ref() else {
            panic!("expected projection below distinct, got {plan:?}");
        };
        let LogicalPlan::Filter(filter) = projection.input.as_ref() else {
            panic!("expected filter below projection, got {plan:?}");
        };
        let predicate = filter.predicate.to_string();
        assert!(predicate.contains("host"), "{predicate}");
        for column in [
            "value",
            "greptime_timestamp",
            DATA_SCHEMA_TABLE_ID_COLUMN_NAME,
        ] {
            assert!(!predicate.contains(column), "{predicate}");
        }
    }

    #[test]
    fn series_label_rows_without_tags_preserve_visibility() {
        let schema = Arc::new(Schema::new(vec![ColumnSchema::new(
            "constant",
            ConcreteDataType::string_datatype(),
            false,
        )]));
        let visible = RecordBatch::new(
            schema.clone(),
            vec![Arc::new(StringVector::from(vec![""])) as VectorRef],
        )
        .unwrap();
        assert_eq!(
            collect_series_label_rows(vec![visible], &[]),
            vec![BTreeMap::new()]
        );
        assert!(collect_series_label_rows(Vec::new(), &[]).is_empty());
        let empty = RecordBatch::new_empty(schema);
        assert!(collect_series_label_rows(vec![empty], &[]).is_empty());
    }
}
