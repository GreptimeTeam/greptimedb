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

mod discovery;
mod permission;

use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::sync::Arc;
use std::time::SystemTime;

use auth::PermissionTableTarget;
use client::OutputData;
use common_catalog::format_full_table_name;
use common_error::ext::{BoxedError, ErrorExt};
use common_error::status_code::StatusCode;
use common_recordbatch::{RecordBatch, util};
use common_telemetry::tracing;
use datafusion::common::DFSchemaRef;
use datafusion_expr::{Expr, LogicalPlan};
use datatypes::arrow::array::{Array, Int64Array, UInt32Array};
use promql_parser::label::{MatchOp, Matcher, Matchers};
use query::promql;
use query::promql::planner::PromPlanner;
use servers_api::error::{self as server_error, ExecuteQuerySnafu};
use servers_api::prom_store::{FIELD_NAME_LABEL, METRIC_NAME_LABEL, is_database_selection_label};
use servers_api::prometheus;
use servers_api::prometheus_handler::{
    MetadataPurpose, MetadataQueryResult, MetadataQueryTime, MetadataSelector,
    is_promql_schema_matcher, metric_name_matches,
};
use session::context::QueryContextRef;
use snafu::{OptionExt, ResultExt};
use store_api::metric_engine_consts::DATA_SCHEMA_TABLE_ID_COLUMN_NAME;
use store_api::storage::TableId;
use table::TableRef;

pub(super) use self::permission::{filter_metadata_metric_names, filter_metadata_schema_names};
use crate::error::{
    CatalogSnafu, CollectRecordbatchSnafu, ExecLogicalPlanSnafu,
    PrometheusLabelValuesQueryPlanSnafu, PrometheusMetricNamesQueryPlanSnafu, ReadTableSnafu,
    Result, TableNotFoundSnafu, TableSnafu, UnexpectedColumnTypeSnafu,
};
use crate::instance::Instance;
use crate::instance::promql::discovery::{
    MetadataScanCandidate, PhysicalMetricMember, logical_metric_label_scan,
    physical_metric_required_tags,
};
use crate::instance::promql::permission::check_metadata_permissions;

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

        let table = self.metric_names_table(ctx).await?;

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
            .metric_names_by_table_ids(catalog, schema, &table_ids)
            .await?;
        names.sort_unstable();
        Ok(names)
    }

    #[tracing::instrument(skip_all)]
    pub(crate) async fn handle_query_metadata(
        &self,
        purpose: MetadataPurpose,
        selectors: Vec<MetadataSelector>,
        time: MetadataQueryTime,
        ctx: &QueryContextRef,
    ) -> server_error::Result<MetadataQueryResult> {
        let selectors = check_metadata_permissions(self, &purpose, selectors, ctx).await?;
        if let MetadataPurpose::LabelValues(label_name) = &purpose
            && (label_name == METRIC_NAME_LABEL
                || label_name == FIELD_NAME_LABEL
                || is_database_selection_label(label_name))
        {
            return self
                .handle_special_label_values(label_name, selectors, time, ctx)
                .await;
        }
        let start = time.start;
        let end = time.end;

        let mut result = MetadataQueryResult::default();
        for selector in selectors {
            let MetadataSelector {
                schema,
                name_matchers,
                matchers,
                exact_metric,
                ..
            } = selector;
            let candidates = if let Some(metric) = exact_metric {
                self.resolve_exact_metric(&metric, &schema, &name_matchers, ctx)
                    .await?
                    .into_iter()
                    .collect::<Vec<_>>()
            } else {
                self.metadata_candidate_tables(&purpose, &matchers, &schema, &name_matchers, ctx)
                    .await?
            };

            for candidate in candidates {
                match &purpose {
                    MetadataPurpose::Labels => {
                        let names = self
                            .scan_label_names_candidate(candidate, &matchers, start, end, ctx)
                            .await?;
                        result.values.extend(names);
                    }
                    MetadataPurpose::Series => {
                        let rows = self
                            .scan_series_candidate(candidate, &matchers, start, end, ctx)
                            .await?;
                        result.series.extend(rows);
                    }
                    MetadataPurpose::LabelValues(label_name) => {
                        let values = match candidate {
                            MetadataScanCandidate::Logical { table } => {
                                self.scan_label_values(
                                    &table, label_name, &matchers, start, end, ctx,
                                )
                                .await
                            }
                            MetadataScanCandidate::Physical {
                                physical,
                                members,
                                columns,
                                tag_matchers,
                            } => {
                                let table_name = physical.table_info().full_table_name();
                                self.scan_physical_metric_metadata(
                                    physical,
                                    &members,
                                    tag_matchers,
                                    &columns,
                                    start,
                                    end,
                                    ctx,
                                )
                                .await
                                .and_then(|batches| {
                                    collect_physical_label_values(batches, &table_name, &members)
                                })
                            }
                        };
                        append_label_values(&mut result, values)?;
                    }
                }
            }
        }
        Ok(result)
    }

    async fn scan_label_names_candidate(
        &self,
        candidate: MetadataScanCandidate,
        matchers: &[Matcher],
        start: Option<SystemTime>,
        end: Option<SystemTime>,
        ctx: &QueryContextRef,
    ) -> server_error::Result<Vec<String>> {
        match candidate {
            MetadataScanCandidate::Logical { table } => {
                let Some((tag_names, table_matchers)) =
                    logical_metric_label_scan(&table, None, matchers.to_vec())
                else {
                    return Ok(Vec::new());
                };
                let table_name = table.table_info().full_table_name();
                let batches = map_server_query_result(
                    self.scan_logical_label_names(
                        table,
                        tag_names,
                        table_matchers,
                        start,
                        end,
                        ctx,
                    )
                    .await,
                )?;
                map_server_query_result(collect_present_label_names(batches, &table_name))
            }
            MetadataScanCandidate::Physical {
                physical,
                members,
                tag_matchers,
                ..
            } => {
                let table_name = physical.table_info().full_table_name();
                let batches = map_server_query_result(
                    self.scan_physical_label_names(
                        physical,
                        &members,
                        tag_matchers,
                        start,
                        end,
                        ctx,
                    )
                    .await,
                )?;
                map_server_query_result(collect_present_label_names(batches, &table_name))
            }
        }
    }

    async fn scan_series_candidate(
        &self,
        candidate: MetadataScanCandidate,
        matchers: &[Matcher],
        start: Option<SystemTime>,
        end: Option<SystemTime>,
        ctx: &QueryContextRef,
    ) -> server_error::Result<Vec<(String, BTreeMap<String, String>)>> {
        match candidate {
            MetadataScanCandidate::Logical { table } => {
                let Some((tag_names, table_matchers)) =
                    logical_metric_label_scan(&table, None, matchers.to_vec())
                else {
                    return Ok(Vec::new());
                };
                let batches = map_server_query_result(
                    self.scan_distinct_series_labels(
                        table.clone(),
                        table_matchers,
                        tag_names.clone(),
                        start,
                        end,
                        ctx,
                    )
                    .await,
                )?;
                let metric = table.table_info().name.clone();
                Ok(collect_series_label_rows(batches, &tag_names)
                    .into_iter()
                    .map(|labels| (metric.clone(), labels))
                    .collect())
            }
            MetadataScanCandidate::Physical {
                physical,
                members,
                columns,
                tag_matchers,
            } => {
                let table_name = physical.table_info().full_table_name();
                let batches = map_server_query_result(
                    self.scan_physical_metric_metadata(
                        physical,
                        &members,
                        tag_matchers,
                        &columns,
                        start,
                        end,
                        ctx,
                    )
                    .await,
                )?;
                map_server_query_result(collect_physical_series_labels(
                    batches,
                    &table_name,
                    &members,
                    &columns,
                ))
            }
        }
    }

    async fn collect_series_names(
        &self,
        candidate: MetadataScanCandidate,
        matchers: &[Matcher],
        start: Option<SystemTime>,
        end: Option<SystemTime>,
        ctx: &QueryContextRef,
    ) -> server_error::Result<Vec<String>> {
        match candidate {
            MetadataScanCandidate::Logical { table } => {
                let Some((_, table_matchers)) =
                    logical_metric_label_scan(&table, None, matchers.to_vec())
                else {
                    return Ok(Vec::new());
                };
                let batches = map_server_query_result(
                    self.scan_distinct_series_labels(
                        table.clone(),
                        table_matchers,
                        Vec::new(),
                        start,
                        end,
                        ctx,
                    )
                    .await,
                )?;
                if batches.iter().any(|batch| batch.num_rows() > 0) {
                    Ok(vec![table.table_info().name.clone()])
                } else {
                    Ok(Vec::new())
                }
            }
            MetadataScanCandidate::Physical {
                physical,
                members,
                tag_matchers,
                ..
            } => {
                let table_name = physical.table_info().full_table_name();
                let batches = map_server_query_result(
                    self.scan_physical_metric_metadata(
                        physical,
                        &members,
                        tag_matchers,
                        &[],
                        start,
                        end,
                        ctx,
                    )
                    .await,
                )?;
                map_server_query_result(collect_physical_member_names(
                    batches,
                    &table_name,
                    &members,
                ))
            }
        }
    }

    async fn filtered_metric_names(
        &self,
        schema: &str,
        name_matchers: &[Matcher],
        ordinary_matchers: &[Matcher],
        start: Option<SystemTime>,
        end: Option<SystemTime>,
        ctx: &QueryContextRef,
    ) -> server_error::Result<BTreeSet<String>> {
        let candidates = self
            .metadata_candidate_tables(
                &MetadataPurpose::Series,
                ordinary_matchers,
                schema,
                name_matchers,
                ctx,
            )
            .await?;
        let mut names = BTreeSet::new();
        for candidate in candidates {
            names.extend(
                self.collect_series_names(candidate, ordinary_matchers, start, end, ctx)
                    .await?,
            );
        }
        Ok(names)
    }

    async fn handle_special_label_values(
        &self,
        label_name: &str,
        selectors: Vec<MetadataSelector>,
        time: MetadataQueryTime,
        ctx: &QueryContextRef,
    ) -> server_error::Result<MetadataQueryResult> {
        let start = time.start;
        let end = time.end;
        let mut result = MetadataQueryResult::default();
        if label_name == METRIC_NAME_LABEL {
            let mut names = BTreeSet::new();
            for selector in selectors {
                let MetadataSelector {
                    schema,
                    name_matchers,
                    matchers,
                    exact_metric,
                    ..
                } = selector;
                let Some(name_matchers) =
                    metric_name_selector_matchers(&name_matchers, exact_metric.as_deref())
                else {
                    continue;
                };
                let ordinary_matchers = ordinary_label_matchers(matchers);
                if ordinary_matchers.is_empty() {
                    self.collect_narthex_names(&schema, &name_matchers, ctx, &mut names)
                        .await?;
                } else {
                    names.extend(
                        self.filtered_metric_names(
                            &schema,
                            &name_matchers,
                            &ordinary_matchers,
                            start,
                            end,
                            ctx,
                        )
                        .await?,
                    );
                }
            }
            result.values = names.into_iter().collect();
        } else if label_name == FIELD_NAME_LABEL {
            let mut fields = BTreeSet::new();
            for selector in selectors {
                let MetadataSelector {
                    schema,
                    name_matchers,
                    matchers,
                    exact_metric,
                    ..
                } = selector;
                let Some(name_matchers) =
                    metric_name_selector_matchers(&name_matchers, exact_metric.as_deref())
                else {
                    continue;
                };
                let ordinary_matchers = ordinary_label_matchers(matchers);
                if ordinary_matchers.is_empty() {
                    self.collect_narthex_fields(&schema, &name_matchers, None, ctx, &mut fields)
                        .await?;
                } else {
                    let matched_names = self
                        .filtered_metric_names(
                            &schema,
                            &name_matchers,
                            &ordinary_matchers,
                            start,
                            end,
                            ctx,
                        )
                        .await?;
                    if !matched_names.is_empty() {
                        self.collect_narthex_fields(
                            &schema,
                            &name_matchers,
                            Some(&matched_names),
                            ctx,
                            &mut fields,
                        )
                        .await?;
                    }
                }
            }
            result.values = fields.into_iter().collect();
        } else if is_database_selection_label(label_name) {
            let candidate_schemas = map_server_query_result(
                self.catalog_manager
                    .schema_names(ctx.current_catalog(), Some(ctx))
                    .await
                    .context(CatalogSnafu),
            )?;
            let candidate_schemas =
                permission::filter_metadata_schema_names(self, candidate_schemas, ctx).await?;
            let mut schemas = BTreeSet::new();
            for selector in selectors {
                let MetadataSelector {
                    schema: selector_schema,
                    name_matchers,
                    matchers,
                    exact_metric,
                    ..
                } = selector;
                let Some(name_matchers) =
                    metric_name_selector_matchers(&name_matchers, exact_metric.as_deref())
                else {
                    continue;
                };
                let explicit_schema = matchers
                    .iter()
                    .any(|matcher| is_promql_schema_matcher(&matcher.name));
                let ordinary_matchers = ordinary_label_matchers(matchers);
                for schema in &candidate_schemas {
                    if explicit_schema && schema != &selector_schema {
                        continue;
                    }
                    let has_metrics = if ordinary_matchers.is_empty() {
                        !self
                            .metadata_narthex_table_groups(schema, &name_matchers, ctx)
                            .await?
                            .is_empty()
                    } else {
                        !self
                            .filtered_metric_names(
                                schema,
                                &name_matchers,
                                &ordinary_matchers,
                                start,
                                end,
                                ctx,
                            )
                            .await?
                            .is_empty()
                    };
                    if has_metrics {
                        schemas.insert(schema.clone());
                    }
                }
            }
            result.values = schemas.into_iter().collect();
        }
        Ok(result)
    }

    async fn collect_narthex_names(
        &self,
        schema: &str,
        name_matchers: &[Matcher],
        ctx: &QueryContextRef,
        names: &mut BTreeSet<String>,
    ) -> server_error::Result<()> {
        for tables in self
            .metadata_narthex_table_groups(schema, name_matchers, ctx)
            .await?
            .into_values()
        {
            names.extend(
                tables
                    .into_iter()
                    .map(|table| table.table_info().name.clone()),
            );
        }
        Ok(())
    }

    async fn collect_narthex_fields(
        &self,
        schema: &str,
        name_matchers: &[Matcher],
        filtered_names: Option<&BTreeSet<String>>,
        ctx: &QueryContextRef,
        fields: &mut BTreeSet<String>,
    ) -> server_error::Result<()> {
        for tables in self
            .metadata_narthex_table_groups(schema, name_matchers, ctx)
            .await?
            .into_values()
        {
            for table in tables {
                if filtered_names.is_some_and(|names| !names.contains(&table.table_info().name)) {
                    continue;
                }
                fields.extend(table.field_columns().map(|column| column.name));
            }
        }
        Ok(())
    }

    fn table_scan_plan(&self, table: &TableRef) -> Result<LogicalPlan> {
        let dataframe = self
            .query_engine
            .read_table(table.clone())
            .with_context(|_| ReadTableSnafu {
                table_name: table.table_info().full_table_name(),
            })?;
        Ok(dataframe.into_unoptimized_plan())
    }

    fn distinct_scan_input(
        &self,
        table: &TableRef,
        matchers: Vec<Matcher>,
    ) -> Result<(LogicalPlan, Vec<Expr>)> {
        let scan_plan = self.table_scan_plan(table)?;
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
    /// within the inclusive time range.
    ///
    /// Callers look the table up and decode the batches; the plan between is the
    /// same whether the projected column is a label or `__table_id`.
    async fn scan_distinct_column(
        &self,
        table: TableRef,
        matchers: Vec<Matcher>,
        column: String,
        start: SystemTime,
        end: SystemTime,
        ctx: &QueryContextRef,
    ) -> Result<Vec<RecordBatch>> {
        let (scan_plan, conditions) = self.distinct_scan_input(&table, matchers)?;
        let logical_plan = promql::label_values::rewrite_label_values_query(
            table, scan_plan, conditions, column, start, end,
        )
        .context(PrometheusLabelValuesQueryPlanSnafu)?;
        self.execute_distinct_query(logical_plan, ctx).await
    }

    /// Scans `table` for the distinct values of `column` that match `matchers`
    /// within the optional inclusive time range.
    ///
    /// Callers look the table up and decode the batches; the plan between is the
    /// same whether the projected column is a label or `__table_id`.
    async fn scan_distinct_column_with_bounds(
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

    /// Scans `physical` for the distinct `__table_id` and `columns` tuples that
    /// match the members' tag matchers within the optional inclusive time range.
    #[allow(clippy::too_many_arguments)]
    async fn scan_physical_metric_metadata(
        &self,
        physical: TableRef,
        members: &[PhysicalMetricMember],
        tag_matchers: Vec<Matcher>,
        columns: &[String],
        start: Option<SystemTime>,
        end: Option<SystemTime>,
        ctx: &QueryContextRef,
    ) -> Result<Vec<RecordBatch>> {
        if members.is_empty() {
            return Ok(Vec::new());
        }
        let scan_plan = self.table_scan_plan(&physical)?;
        let Some(conditions) =
            physical_metric_conditions(members, tag_matchers, scan_plan.schema())
                .context(PrometheusLabelValuesQueryPlanSnafu)?
        else {
            return Ok(Vec::new());
        };
        let mut columns = columns.to_vec();
        columns.insert(0, DATA_SCHEMA_TABLE_ID_COLUMN_NAME.to_string());
        let logical_plan = promql::label_values::rewrite_series_labels_query(
            physical, scan_plan, conditions, columns, start, end,
        )
        .context(PrometheusLabelValuesQueryPlanSnafu)?;
        self.execute_distinct_query(logical_plan, ctx).await
    }

    async fn scan_logical_label_names(
        &self,
        table: TableRef,
        tag_names: Vec<String>,
        matchers: Vec<Matcher>,
        start: Option<SystemTime>,
        end: Option<SystemTime>,
        ctx: &QueryContextRef,
    ) -> Result<Vec<RecordBatch>> {
        let label_presences = tag_names
            .into_iter()
            .map(|name| promql::label_values::LabelPresence {
                name,
                row_filter: None,
            })
            .collect();
        let (scan_plan, conditions) = self.distinct_scan_input(&table, matchers)?;
        let logical_plan = promql::label_values::rewrite_label_names_query(
            table,
            scan_plan,
            conditions,
            label_presences,
            None,
            start,
            end,
        )
        .context(PrometheusLabelValuesQueryPlanSnafu)?;
        self.execute_distinct_query(logical_plan, ctx).await
    }

    async fn scan_physical_label_names(
        &self,
        physical: TableRef,
        members: &[PhysicalMetricMember],
        tag_matchers: Vec<Matcher>,
        start: Option<SystemTime>,
        end: Option<SystemTime>,
        ctx: &QueryContextRef,
    ) -> Result<Vec<RecordBatch>> {
        if members.is_empty() {
            return Ok(Vec::new());
        }
        let scan_plan = self.table_scan_plan(&physical)?;
        let Some(conditions) =
            physical_metric_conditions(members, tag_matchers, scan_plan.schema())
                .context(PrometheusLabelValuesQueryPlanSnafu)?
        else {
            return Ok(Vec::new());
        };
        let logical_plan = promql::label_values::rewrite_label_names_query(
            physical,
            scan_plan,
            conditions,
            physical_label_presences(members),
            Some(DATA_SCHEMA_TABLE_ID_COLUMN_NAME),
            start,
            end,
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
                start,
                end,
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

    #[allow(clippy::too_many_arguments)]
    async fn scan_label_values(
        &self,
        table: &TableRef,
        label_name: &str,
        matchers: &[Matcher],
        start: Option<SystemTime>,
        end: Option<SystemTime>,
        ctx: &QueryContextRef,
    ) -> Result<Vec<String>> {
        let Some((_, matchers)) =
            logical_metric_label_scan(table, Some(label_name), matchers.to_vec())
        else {
            return Ok(Vec::new());
        };
        let batches = self
            .scan_distinct_column_with_bounds(
                table.clone(),
                matchers,
                label_name.to_string(),
                start,
                end,
                ctx,
            )
            .await?;

        Ok(collect_nonempty_label_values(batches))
    }

    /// Handles label values query request, returns the values.
    #[tracing::instrument(skip_all)]
    pub(crate) async fn handle_query_label_values(
        &self,
        target: PermissionTableTarget,
        label_name: String,
        matchers: Vec<Matcher>,
        start: SystemTime,
        end: SystemTime,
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

        // Check label column existence before building the query plan so a missing label can be
        // reported as `TableColumnNotFound` and handled like Prometheus expects.
        if table.schema().column_schema_by_name(&label_name).is_none() {
            return table::error::ColumnNotExistsSnafu {
                column_name: label_name,
                table_name: full_table_name,
            }
            .fail()
            .context(TableSnafu);
        }

        let batches = self
            .scan_distinct_column(table, matchers, label_name, start, end, ctx)
            .await?;

        let mut results = Vec::with_capacity(batches.iter().map(|b| b.num_rows()).sum());
        for batch in batches {
            batch
                .iter_column_as_string(0)
                .flatten()
                .for_each(|x| results.push(x))
        }

        Ok(results)
    }
}

fn metric_name_selector_matchers(
    name_matchers: &[Matcher],
    exact_metric: Option<&str>,
) -> Option<Vec<Matcher>> {
    match exact_metric {
        Some(metric) if !metric_name_matches(metric, name_matchers) => None,
        Some(metric) => Some(vec![Matcher::new(
            MatchOp::Equal,
            METRIC_NAME_LABEL,
            metric,
        )]),
        None => Some(name_matchers.to_vec()),
    }
}

fn is_ordinary_label_matcher(matcher: &Matcher) -> bool {
    matcher.name != METRIC_NAME_LABEL
        && matcher.name != FIELD_NAME_LABEL
        && !is_promql_schema_matcher(&matcher.name)
}

fn ordinary_label_matchers(matchers: Vec<Matcher>) -> Vec<Matcher> {
    matchers
        .into_iter()
        .filter(is_ordinary_label_matcher)
        .collect()
}

fn map_server_query_result<T>(result: Result<T>) -> server_error::Result<T> {
    result.map_err(BoxedError::new).context(ExecuteQuerySnafu)
}

fn physical_label_presences(
    members: &[PhysicalMetricMember],
) -> Vec<promql::label_values::LabelPresence> {
    physical_metric_required_tags(members)
        .into_iter()
        .map(|name| {
            let member_ids = members
                .iter()
                .filter(|member| member.tag_names.iter().any(|tag| tag == &name))
                .map(|member| member.table_id)
                .collect::<Vec<_>>();
            let row_filter = (member_ids.len() != members.len()).then(|| {
                datafusion_expr::col(DATA_SCHEMA_TABLE_ID_COLUMN_NAME).in_list(
                    member_ids
                        .into_iter()
                        .map(datafusion_expr::lit)
                        .collect::<Vec<_>>(),
                    false,
                )
            });
            promql::label_values::LabelPresence { name, row_filter }
        })
        .collect()
}

fn collect_present_label_names(batches: Vec<RecordBatch>, table_name: &str) -> Result<Vec<String>> {
    let mut names = BTreeSet::new();
    for batch in batches {
        for (index, field) in batch.df_record_batch().schema().fields().iter().enumerate() {
            let column = batch.column(index);
            let counts = column
                .as_any()
                .downcast_ref::<Int64Array>()
                .with_context(|| UnexpectedColumnTypeSnafu {
                    table_name: table_name.to_string(),
                    column: field.name().clone(),
                    data_type: column.data_type().to_string(),
                })?;
            if counts.iter().flatten().any(|count| count > 0) {
                names.insert(field.name().clone());
            }
        }
    }
    Ok(names.into_iter().collect())
}

fn collect_nonempty_label_values(batches: Vec<RecordBatch>) -> Vec<String> {
    let mut values = Vec::new();
    for batch in batches {
        batch
            .iter_column_as_string(0)
            .flatten()
            .filter(|value| !value.is_empty())
            .for_each(|value| values.push(value));
    }
    values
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

fn physical_metric_conditions(
    members: &[PhysicalMetricMember],
    tag_matchers: Vec<Matcher>,
    schema: &DFSchemaRef,
) -> query::promql::error::Result<Option<Vec<Expr>>> {
    if members.is_empty() {
        return Ok(None);
    }
    let table_id = || datafusion_expr::col(DATA_SCHEMA_TABLE_ID_COLUMN_NAME);
    let mut conditions = vec![
        table_id().in_list(
            members
                .iter()
                .map(|member| datafusion_expr::lit(member.table_id))
                .collect::<Vec<_>>(),
            false,
        ),
    ];
    let matcher_exprs = PromPlanner::matchers_to_expr(Matchers::new(tag_matchers), schema)?;
    if let Some(condition) = datafusion_expr::utils::conjunction(matcher_exprs) {
        conditions.push(condition);
    }
    Ok(Some(conditions))
}

fn physical_table_id_column<'a>(
    batch: &'a RecordBatch,
    table_name: &str,
) -> Result<&'a UInt32Array> {
    let column = batch.column(0);
    column
        .as_any()
        .downcast_ref::<UInt32Array>()
        .with_context(|| UnexpectedColumnTypeSnafu {
            table_name: table_name.to_string(),
            column: DATA_SCHEMA_TABLE_ID_COLUMN_NAME,
            data_type: column.data_type().to_string(),
        })
}

fn collect_physical_series_labels(
    batches: Vec<RecordBatch>,
    table_name: &str,
    members: &[PhysicalMetricMember],
    tag_columns: &[String],
) -> Result<Vec<(String, BTreeMap<String, String>)>> {
    let allowed = members
        .iter()
        .map(|member| (member.table_id, member))
        .collect::<BTreeMap<_, _>>();
    let mut rows = BTreeSet::new();
    for batch in batches {
        let ids = physical_table_id_column(&batch, table_name)?;
        let value_columns = tag_columns
            .iter()
            .enumerate()
            .map(|(index, _)| batch.iter_column_as_string(index + 1).collect::<Vec<_>>())
            .collect::<Vec<_>>();
        for row in 0..batch.num_rows() {
            let Some(id) = ids.is_valid(row).then(|| ids.value(row)) else {
                continue;
            };
            let Some(member) = allowed.get(&id) else {
                continue;
            };
            let mut labels = BTreeMap::new();
            for tag in &member.tag_names {
                let Some(index) = tag_columns.iter().position(|column| column == tag) else {
                    continue;
                };
                if let Some(Some(value)) =
                    value_columns.get(index).and_then(|values| values.get(row))
                    && !value.is_empty()
                {
                    labels.insert(tag.clone(), value.clone());
                }
            }
            rows.insert((member.table.table_info().name.clone(), labels));
        }
    }
    Ok(rows.into_iter().collect())
}

fn collect_physical_label_values(
    batches: Vec<RecordBatch>,
    table_name: &str,
    members: &[PhysicalMetricMember],
) -> Result<Vec<String>> {
    let allowed = members
        .iter()
        .map(|member| member.table_id)
        .collect::<HashSet<_>>();
    let mut values = Vec::new();
    for batch in batches {
        let ids = physical_table_id_column(&batch, table_name)?;
        let label_values = batch.iter_column_as_string(1).collect::<Vec<_>>();
        for row in 0..batch.num_rows() {
            let Some(id) = ids.is_valid(row).then(|| ids.value(row)) else {
                continue;
            };
            if !allowed.contains(&id) {
                continue;
            }
            if let Some(Some(value)) = label_values.get(row)
                && !value.is_empty()
            {
                values.push(value.clone());
            }
        }
    }
    Ok(values)
}

fn collect_physical_member_names(
    batches: Vec<RecordBatch>,
    table_name: &str,
    members: &[PhysicalMetricMember],
) -> Result<Vec<String>> {
    let allowed = members
        .iter()
        .map(|member| (member.table_id, member))
        .collect::<BTreeMap<_, _>>();
    let mut names = BTreeSet::new();
    for batch in batches {
        let ids = physical_table_id_column(&batch, table_name)?;
        for id in ids.iter().flatten() {
            if let Some(member) = allowed.get(&id) {
                names.insert(member.table.table_info().name.clone());
            }
        }
    }
    Ok(names.into_iter().collect())
}

fn append_label_values(
    result: &mut MetadataQueryResult,
    values: Result<Vec<String>>,
) -> server_error::Result<()> {
    match values {
        Ok(values) => {
            result.values.extend(values);
            Ok(())
        }
        Err(error)
            if error.status_code() == StatusCode::TableNotFound
                || error.status_code() == StatusCode::TableColumnNotFound =>
        {
            Ok(())
        }
        Err(error) => Err(BoxedError::new(error)).context(ExecuteQuerySnafu),
    }
}

#[cfg(test)]
mod tests {
    use datafusion::arrow::array::Int64Array;
    use datafusion::datasource::provider_as_source;
    use datafusion::prelude::{SessionConfig, SessionContext};
    use datafusion_expr::{LogicalPlanBuilder, Sort, col, lit};
    use datatypes::prelude::ConcreteDataType;
    use datatypes::schema::{ColumnSchema, Schema};
    use datatypes::vectors::{StringVector, UInt32Vector, VectorRef};
    use promql_parser::label::{METRIC_NAME, MatchOp};
    use servers_api::prom_store::FIELD_NAME_LABEL;
    use store_api::metric_engine_consts::{
        DATA_SCHEMA_TSID_COLUMN_NAME, LOGICAL_TABLE_METADATA_KEY, METRIC_ENGINE_NAME,
        PHYSICAL_TABLE_METADATA_KEY,
    };
    use store_api::mito_engine_options::SST_FORMAT_KEY;
    use table::metadata::{TableInfoBuilder, TableMetaBuilder};
    use table::requests::TableOptions;
    use table::table::adapter::DfTableProviderAdapter;
    use table::test_util::EmptyTable;

    use super::discovery::{
        is_narthex_physical_info, metric_tag_matchers, physical_metric_members,
        physical_metric_required_tags, physical_metric_scan_supports,
    };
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

    fn metric_table_with_format(physical: bool, sst_format: Option<&str>) -> TableRef {
        test_metric_table(
            "cpu_usage",
            0,
            &["host", "zone"],
            Some("host"),
            physical,
            sst_format,
        )
    }

    fn scan_plan(table: &TableRef) -> LogicalPlan {
        let source = provider_as_source(Arc::new(DfTableProviderAdapter::new(table.clone())));
        LogicalPlanBuilder::scan("cpu_usage", source, None)
            .unwrap()
            .build()
            .unwrap()
    }

    fn test_metric_table(
        name: &str,
        table_id: TableId,
        tag_names: &[&str],
        nonnullable_tag: Option<&str>,
        physical: bool,
        sst_format: Option<&str>,
    ) -> TableRef {
        let mut columns = tag_names
            .iter()
            .map(|name| {
                ColumnSchema::new(
                    *name,
                    ConcreteDataType::string_datatype(),
                    nonnullable_tag != Some(*name),
                )
            })
            .collect::<Vec<_>>();
        columns.push(
            ColumnSchema::new(
                "greptime_timestamp",
                ConcreteDataType::timestamp_millisecond_datatype(),
                false,
            )
            .with_time_index(true),
        );
        let value_index = columns.len();
        columns.push(ColumnSchema::new(
            "value",
            ConcreteDataType::float64_datatype(),
            true,
        ));
        let table_id_index = columns.len();
        columns.push(ColumnSchema::new(
            DATA_SCHEMA_TABLE_ID_COLUMN_NAME,
            ConcreteDataType::uint32_datatype(),
            false,
        ));
        let tsid_index = columns.len();
        columns.push(ColumnSchema::new(
            DATA_SCHEMA_TSID_COLUMN_NAME,
            ConcreteDataType::uint64_datatype(),
            false,
        ));
        let metric_name_index = columns.len();
        columns.push(ColumnSchema::new(
            METRIC_NAME,
            ConcreteDataType::string_datatype(),
            true,
        ));
        let mut primary_key_indices = (0..tag_names.len()).collect::<Vec<_>>();
        primary_key_indices.extend([table_id_index, tsid_index, metric_name_index]);
        let schema = Arc::new(Schema::new(columns));
        let mut options = TableOptions::default();
        options.extra_options.insert(
            if physical {
                PHYSICAL_TABLE_METADATA_KEY
            } else {
                LOGICAL_TABLE_METADATA_KEY
            }
            .to_string(),
            if physical {
                String::new()
            } else {
                "physical_metric".to_string()
            },
        );
        if let Some(sst_format) = sst_format {
            options
                .extra_options
                .insert(SST_FORMAT_KEY.to_string(), sst_format.to_string());
        }
        let meta = TableMetaBuilder::empty()
            .schema(schema)
            .primary_key_indices(primary_key_indices)
            .value_indices(vec![value_index])
            .engine(METRIC_ENGINE_NAME.to_string())
            .next_column_id((metric_name_index + 1) as u32)
            .options(options)
            .build()
            .unwrap();
        let info = TableInfoBuilder::default()
            .name(name)
            .table_id(table_id)
            .meta(meta)
            .build()
            .unwrap();
        EmptyTable::from_table_info(&info)
    }

    fn logical_metric_table(name: &str, table_id: TableId, tag_names: &[&str]) -> TableRef {
        test_metric_table(name, table_id, tag_names, None, false, None)
    }

    fn physical_metric_table(table_id: TableId, tag_names: &[&str]) -> TableRef {
        test_metric_table(
            "physical_metric",
            table_id,
            tag_names,
            None,
            true,
            Some("narthex"),
        )
    }

    fn physical_conditions(
        physical: &TableRef,
        members: &[PhysicalMetricMember],
        matchers: &[Matcher],
    ) -> Option<Vec<Expr>> {
        let tag_matchers =
            metric_tag_matchers(&physical_metric_required_tags(members), matchers.to_vec())?;
        physical_metric_conditions(members, tag_matchers, scan_plan(physical).schema()).unwrap()
    }

    #[test]
    fn narthex_physical_table_requires_narthex_format() {
        assert!(is_narthex_physical_info(
            &metric_table_with_format(true, Some("narthex")).table_info()
        ));
        for table in [
            metric_table_with_format(true, Some("flat")),
            metric_table_with_format(true, None),
            metric_table_with_format(false, Some("narthex")),
        ] {
            assert!(!is_narthex_physical_info(&table.table_info()));
        }
    }

    #[test]
    fn discovered_label_projection_rejects_non_tags() {
        let table = metric_table_with_format(false, None);
        for label in [
            "value",
            "greptime_timestamp",
            DATA_SCHEMA_TABLE_ID_COLUMN_NAME,
            DATA_SCHEMA_TSID_COLUMN_NAME,
            METRIC_NAME,
            "__schema__",
            "__field__",
            "x_greptime_database",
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
            logical_metric_label_scan(&metric_table_with_format(true, None), Some("host"), vec![])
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
        let table = metric_table_with_format(false, None);
        for label in [
            "value",
            "greptime_timestamp",
            DATA_SCHEMA_TABLE_ID_COLUMN_NAME,
            DATA_SCHEMA_TSID_COLUMN_NAME,
            METRIC_NAME,
            "x_greptime_database",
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
            Matcher::new(MatchOp::Equal, "x_greptime_database", ""),
        ];
        let (_, matchers) = logical_metric_label_scan(&table, Some("host"), matchers).unwrap();
        assert_eq!(matchers, vec![Matcher::new(MatchOp::Equal, "host", "a")]);
    }

    #[test]
    fn series_label_scan_matches_tags_and_missing_labels() {
        let table = metric_table_with_format(false, None);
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
        assert!(
            logical_metric_label_scan(&metric_table_with_format(true, None), None, vec![])
                .is_none()
        );
    }

    #[test]
    fn discovered_label_plan_only_reads_tags() {
        let table = metric_table_with_format(false, None);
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

    #[test]
    fn physical_members_filter_per_logical_tag_schema() {
        let requests = logical_metric_table("requests", 2, &["host", "zone"]);
        let errors = logical_metric_table("errors", 3, &["host"]);
        let tables = vec![requests, errors];

        let members = physical_metric_members(
            &tables,
            None,
            &[Matcher::new(MatchOp::Equal, "zone", "east")],
        );
        assert_eq!(members.len(), 1);
        assert_eq!(members[0].table_id, 2);
        assert_eq!(
            members[0].tag_names,
            vec!["host".to_string(), "zone".to_string()]
        );

        let members =
            physical_metric_members(&tables, None, &[Matcher::new(MatchOp::Equal, "zone", "")]);
        assert_eq!(members.len(), 2);
        assert_eq!(members[0].table_id, 2);
        assert_eq!(members[1].table_id, 3);
        assert_eq!(members[1].tag_names, vec!["host".to_string()]);
        assert_eq!(
            physical_metric_required_tags(&members),
            vec!["host".to_string(), "zone".to_string()]
        );

        let label_members = physical_metric_members(&tables, Some("zone"), &[]);
        assert_eq!(label_members.len(), 1);
        assert_eq!(label_members[0].table_id, 2);
    }

    #[test]
    fn physical_conditions_restrict_eligible_ids_and_share_tag_matchers() {
        let physical = physical_metric_table(1, &["host", "zone"]);
        let cases = [
            (
                vec![
                    logical_metric_table("requests", 2, &["host", "zone"]),
                    logical_metric_table("errors", 3, &["host"]),
                ],
                vec![2u32, 3],
                vec![
                    Matcher::new(MatchOp::Equal, "host", "api"),
                    Matcher::new(MatchOp::Equal, "zone", ""),
                ],
            ),
            (
                (0..129u32)
                    .map(|index| {
                        logical_metric_table(
                            &format!("metric_{index}"),
                            index + 2,
                            &["host", "zone"],
                        )
                    })
                    .collect::<Vec<_>>(),
                (2u32..=130).collect::<Vec<_>>(),
                vec![
                    Matcher::new(MatchOp::Equal, "host", "api"),
                    Matcher::new(MatchOp::Equal, "zone", "east"),
                ],
            ),
        ];
        for (tables, expected_ids, matchers) in cases {
            let members = physical_metric_members(&tables, None, &matchers);
            assert_eq!(members.len(), expected_ids.len());
            let conditions = physical_conditions(&physical, &members, &matchers)
                .expect("expected physical conditions");
            assert_eq!(conditions.len(), 2);

            let Expr::InList(in_list) = &conditions[0] else {
                panic!("expected table id IN list, got {:?}", conditions[0]);
            };
            assert!(!in_list.negated);
            assert!(matches!(
                in_list.expr.as_ref(),
                Expr::Column(column) if column.name == DATA_SCHEMA_TABLE_ID_COLUMN_NAME
            ));
            let ids = in_list
                .list
                .iter()
                .map(|expr| match expr {
                    Expr::Literal(datafusion::common::ScalarValue::UInt32(Some(id)), _) => *id,
                    other => panic!("expected UInt32 literal, got {other:?}"),
                })
                .collect::<Vec<_>>();
            assert_eq!(ids, expected_ids);

            let shared = &conditions[1];
            assert!(
                !shared
                    .to_string()
                    .contains(DATA_SCHEMA_TABLE_ID_COLUMN_NAME),
                "{shared}"
            );
            let terms = datafusion_expr::utils::split_conjunction(shared);
            assert_eq!(terms.len(), 2);
            assert!(!matches!(
                shared,
                Expr::BinaryExpr(binary) if binary.op == datafusion_expr::Operator::Or
            ));
            assert!(terms.iter().any(|term| term.to_string().contains("host")));
            assert!(terms.iter().any(|term| term.to_string().contains("zone")));
        }
    }

    #[test]
    fn physical_shared_conditions_match_missing_negative_and_positive_tags() {
        let physical = physical_metric_table(1, &["host", "zone"]);
        let requests = logical_metric_table("requests", 2, &["host", "zone"]);
        let errors = logical_metric_table("errors", 3, &["host"]);
        let latency = logical_metric_table("latency", 4, &["host", "zone"]);
        let matchers = vec![
            Matcher::new(MatchOp::Equal, "host", "api"),
            Matcher::new(MatchOp::NotEqual, "zone", "east"),
        ];
        let members =
            physical_metric_members(&[requests, errors, latency], Some("host"), &matchers);
        assert_eq!(
            members
                .iter()
                .map(|member| member.table_id)
                .collect::<Vec<_>>(),
            vec![2, 3, 4]
        );

        let conditions = physical_conditions(&physical, &members, &matchers)
            .expect("expected physical conditions");
        let terms = datafusion_expr::utils::split_conjunction(&conditions[1]);
        assert_eq!(terms.len(), 2);

        let host = terms
            .iter()
            .copied()
            .find(|term| term.to_string().contains("host"))
            .expect("host condition");
        assert!(matches!(
            host,
            Expr::BinaryExpr(binary) if binary.op == datafusion_expr::Operator::Eq
        ));
        let zone = terms
            .iter()
            .copied()
            .find(|term| term.to_string().contains("zone"))
            .expect("zone condition");
        let Expr::BinaryExpr(binary) = zone else {
            panic!("expected missing-aware zone condition, got {zone:?}");
        };
        assert_eq!(binary.op, datafusion_expr::Operator::Or);
        assert!(matches!(binary.left.as_ref(), Expr::IsNull(_)));
        assert!(matches!(
            binary.right.as_ref(),
            Expr::BinaryExpr(inner) if inner.op == datafusion_expr::Operator::NotEq
        ));
    }

    #[test]
    fn physical_shared_conditions_ignore_non_tag_matchers_and_non_member_inputs() {
        let physical = physical_metric_table(1, &["host", "zone"]);
        let requests = logical_metric_table("requests", 2, &["host", "zone"]);
        let errors = logical_metric_table("errors", 3, &["host"]);
        let tables = vec![requests, errors, physical.clone()];
        let matchers = vec![
            Matcher::new(MatchOp::Equal, FIELD_NAME_LABEL, "value"),
            Matcher::new(MatchOp::Equal, "__database__", "public"),
            Matcher::new(MatchOp::NotEqual, "value", "42"),
            Matcher::new(MatchOp::NotEqual, "greptime_timestamp", "42"),
            Matcher::new(MatchOp::NotEqual, DATA_SCHEMA_TABLE_ID_COLUMN_NAME, "42"),
        ];
        let members = physical_metric_members(&tables, None, &matchers);
        assert_eq!(
            members
                .iter()
                .map(|member| member.table_id)
                .collect::<Vec<_>>(),
            vec![2, 3]
        );

        let conditions = physical_conditions(&physical, &members, &matchers)
            .expect("expected physical conditions");
        assert_eq!(conditions.len(), 1);
        let Expr::InList(in_list) = &conditions[0] else {
            panic!("expected table id IN list, got {:?}", conditions[0]);
        };
        let ids = in_list
            .list
            .iter()
            .map(|expr| match expr {
                Expr::Literal(datafusion::common::ScalarValue::UInt32(Some(id)), _) => *id,
                other => panic!("expected UInt32 literal, got {other:?}"),
            })
            .collect::<Vec<_>>();
        assert_eq!(ids, vec![2, 3]);

        let rejecting = vec![
            Matcher::new(MatchOp::Equal, "value", "42"),
            Matcher::new(MatchOp::Equal, METRIC_NAME, "cpu"),
            Matcher::new(MatchOp::Equal, "greptime_timestamp", "42"),
            Matcher::new(MatchOp::Equal, DATA_SCHEMA_TABLE_ID_COLUMN_NAME, "2"),
        ];
        let members = physical_metric_members(&tables, None, &rejecting);
        assert!(members.is_empty());
        assert!(physical_conditions(&physical, &members, &rejecting).is_none());
        assert!(
            physical_metric_conditions(&members, Vec::new(), scan_plan(&physical).schema())
                .unwrap()
                .is_none()
        );
    }

    #[test]
    fn physical_scan_compatibility_requires_nullable_string_tag_columns() {
        let physical = physical_metric_table(1, &["host", "zone"]);
        let requests = logical_metric_table("requests", 2, &["host", "zone"]);
        let members = physical_metric_members(&[requests], None, &[]);
        let required_tags = physical_metric_required_tags(&members);
        assert_eq!(required_tags, vec!["host".to_string(), "zone".to_string()]);
        assert!(physical_metric_scan_supports(&physical, &required_tags));
        assert!(!physical_metric_scan_supports(
            &physical,
            &["value".to_string()]
        ));

        let nonnullable = metric_table_with_format(true, None);
        assert!(!physical_metric_scan_supports(&nonnullable, &required_tags));

        let extended = logical_metric_table("extended", 2, &["host", "zone", "missing"]);
        let extended_members = physical_metric_members(&[extended], None, &[]);
        assert!(!physical_metric_scan_supports(
            &physical,
            &physical_metric_required_tags(&extended_members)
        ));
    }

    #[test]
    fn physical_series_labels_use_matching_logical_schemas() {
        let requests = logical_metric_table("requests", 2, &["host", "zone"]);
        let errors = logical_metric_table("errors", 3, &["host"]);
        let members = physical_metric_members(&[requests, errors], None, &[]);
        assert_eq!(members.len(), 2);

        let schema = Arc::new(Schema::new(vec![
            ColumnSchema::new(
                DATA_SCHEMA_TABLE_ID_COLUMN_NAME,
                ConcreteDataType::uint32_datatype(),
                false,
            ),
            ColumnSchema::new("host", ConcreteDataType::string_datatype(), true),
            ColumnSchema::new("zone", ConcreteDataType::string_datatype(), true),
        ]));
        let batch = RecordBatch::new(
            schema,
            vec![
                Arc::new(UInt32Vector::from_slice([2u32, 2, 3, 4, 2])) as VectorRef,
                Arc::new(StringVector::from(vec![
                    Some("api"),
                    Some(""),
                    Some("api"),
                    Some("api"),
                    Some("api"),
                ])) as VectorRef,
                Arc::new(StringVector::from(vec![
                    Some("east"),
                    None,
                    Some("east"),
                    Some("west"),
                    Some(""),
                ])) as VectorRef,
            ],
        )
        .unwrap();
        let rows = collect_physical_series_labels(
            vec![batch],
            "physical_metric",
            &members,
            &["host".to_string(), "zone".to_string()],
        )
        .unwrap();
        assert_eq!(
            rows,
            vec![
                (
                    "errors".to_string(),
                    BTreeMap::from([("host".to_string(), "api".to_string())])
                ),
                ("requests".to_string(), BTreeMap::new()),
                (
                    "requests".to_string(),
                    BTreeMap::from([("host".to_string(), "api".to_string())])
                ),
                (
                    "requests".to_string(),
                    BTreeMap::from([
                        ("host".to_string(), "api".to_string()),
                        ("zone".to_string(), "east".to_string()),
                    ])
                ),
            ]
        );
    }

    #[test]
    fn physical_label_values_skip_unknown_table_ids_nulls_and_empty() {
        let requests = logical_metric_table("requests", 2, &["host", "zone"]);
        let errors = logical_metric_table("errors", 3, &["host"]);
        let members = physical_metric_members(&[requests, errors], Some("host"), &[]);
        assert_eq!(members.len(), 2);

        let schema = Arc::new(Schema::new(vec![
            ColumnSchema::new(
                DATA_SCHEMA_TABLE_ID_COLUMN_NAME,
                ConcreteDataType::uint32_datatype(),
                false,
            ),
            ColumnSchema::new("host", ConcreteDataType::string_datatype(), true),
        ]));
        let batch = RecordBatch::new(
            schema,
            vec![
                Arc::new(UInt32Vector::from_slice([2u32, 3, 3, 4, 2])) as VectorRef,
                Arc::new(StringVector::from(vec![
                    Some("api"),
                    Some("api"),
                    None,
                    Some("other"),
                    Some(""),
                ])) as VectorRef,
            ],
        )
        .unwrap();
        let values =
            collect_physical_label_values(vec![batch], "physical_metric", &members).unwrap();
        assert_eq!(values, vec!["api", "api"]);
    }

    #[test]
    fn logical_label_values_omit_empty_and_missing() {
        let schema = Arc::new(Schema::new(vec![ColumnSchema::new(
            "host",
            ConcreteDataType::string_datatype(),
            true,
        )]));
        let batch = RecordBatch::new(
            schema,
            vec![Arc::new(StringVector::from(vec![
                Some("api"),
                Some(""),
                None,
                Some("web"),
            ])) as VectorRef],
        )
        .unwrap();
        assert_eq!(
            collect_nonempty_label_values(vec![batch]),
            vec!["api", "web"]
        );
    }

    #[test]
    fn presence_counts_emit_only_nonempty_labels() {
        let schema = Arc::new(Schema::new(vec![
            ColumnSchema::new("host", ConcreteDataType::int64_datatype(), true),
            ColumnSchema::new("zone", ConcreteDataType::int64_datatype(), true),
            ColumnSchema::new(METRIC_NAME, ConcreteDataType::int64_datatype(), true),
        ]));
        let batch = RecordBatch::new(
            schema,
            vec![
                Arc::new(datatypes::vectors::Int64Vector::from(vec![
                    Some(1i64),
                    None,
                ])) as VectorRef,
                Arc::new(datatypes::vectors::Int64Vector::from(vec![
                    Some(0i64),
                    None,
                ])) as VectorRef,
                Arc::new(datatypes::vectors::Int64Vector::from(vec![
                    Some(1i64),
                    Some(0i64),
                ])) as VectorRef,
            ],
        )
        .unwrap();
        assert_eq!(
            collect_present_label_names(vec![batch], "metric").unwrap(),
            vec![METRIC_NAME.to_string(), "host".to_string()]
        );

        let zero_tag_schema = Arc::new(Schema::new(vec![ColumnSchema::new(
            METRIC_NAME,
            ConcreteDataType::int64_datatype(),
            false,
        )]));
        let absent = RecordBatch::new(
            zero_tag_schema.clone(),
            vec![Arc::new(datatypes::vectors::Int64Vector::from_vec(vec![0])) as VectorRef],
        )
        .unwrap();
        assert!(
            collect_present_label_names(vec![absent], "metric")
                .unwrap()
                .is_empty()
        );
        let present = RecordBatch::new(
            zero_tag_schema,
            vec![Arc::new(datatypes::vectors::Int64Vector::from_vec(vec![1])) as VectorRef],
        )
        .unwrap();
        assert_eq!(
            collect_present_label_names(vec![present], "metric").unwrap(),
            vec![METRIC_NAME.to_string()]
        );
    }

    #[test]
    fn physical_label_presences_restrict_by_logical_member_schema() {
        let requests = logical_metric_table("requests", 2, &["host", "zone"]);
        let errors = logical_metric_table("errors", 3, &["host"]);
        let members = physical_metric_members(&[requests, errors], None, &[]);
        let presences = physical_label_presences(&members);
        assert_eq!(
            presences
                .iter()
                .map(|p| p.name.as_str())
                .collect::<Vec<_>>(),
            vec!["host", "zone"]
        );
        assert!(presences[0].row_filter.is_none());

        let filter = presences[1]
            .row_filter
            .as_ref()
            .expect("zone only belongs to one member");
        let Expr::InList(in_list) = filter else {
            panic!("expected table id list, got {filter:?}");
        };
        assert!(!in_list.negated);
        assert!(matches!(
            in_list.expr.as_ref(),
            Expr::Column(column) if column.name == DATA_SCHEMA_TABLE_ID_COLUMN_NAME
        ));
        assert_eq!(in_list.list, vec![lit(2u32)]);

        let zero_members = physical_metric_members(&[], None, &[]);
        assert!(physical_label_presences(&zero_members).is_empty());
    }
}
