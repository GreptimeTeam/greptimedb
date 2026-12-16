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
use common_error::ext::{BoxedError, ErrorExt};
use common_error::status_code::StatusCode;
use common_meta::key::table_route::TableRouteValue;
use common_recordbatch::{RecordBatch, util};
use common_telemetry::tracing;
use datafusion::common::DFSchemaRef;
use datafusion_expr::{Expr, LogicalPlan};
use datatypes::arrow::array::{Array, UInt32Array};
use futures::StreamExt;
use promql_parser::label::{METRIC_NAME, MatchOp, Matcher, Matchers};
use query::promql;
use query::promql::planner::PromPlanner;
use servers::error::{
    self as server_error, ExecuteQuerySnafu, InvalidQuerySnafu, UnexpectedResultSnafu,
};
use servers::prom_store::{FIELD_NAME_LABEL, METRIC_NAME_LABEL, is_database_selection_label};
use servers::prometheus;
use servers::prometheus_handler::{
    MetadataPurpose, MetadataQueryResult, MetadataQueryTime, MetadataSelector, ParsedPromQuery,
    PrometheusHandler, execute_legacy_metadata_queries, expand_metric_name_queries,
    metric_name_matches,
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
use table::metadata::TableInfo;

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

enum MetadataScanCandidate {
    Logical {
        table: TableRef,
        is_narthex: bool,
    },
    Physical {
        physical: TableRef,
        members: Vec<PhysicalMetricMember>,
        columns: Vec<String>,
    },
}

struct PhysicalMetricMember {
    table: TableRef,
    table_id: TableId,
    tag_names: Vec<String>,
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

    #[tracing::instrument(skip_all)]
    pub(crate) async fn handle_query_metadata(
        &self,
        purpose: MetadataPurpose,
        selectors: Vec<MetadataSelector>,
        time: MetadataQueryTime,
        ctx: &QueryContextRef,
    ) -> server_error::Result<MetadataQueryResult> {
        PrometheusHandler::check_query_permission(self, &[], ctx).await?;
        let start = time.start;
        let end = time.end;
        let mut targets = Vec::new();
        for selector in &selectors {
            let Some(metric) = &selector.exact_metric else {
                continue;
            };
            let target = PermissionTableTarget::new(
                ctx.current_catalog(),
                selector.schema.as_str(),
                metric.as_str(),
            );
            if !targets.contains(&target) {
                targets.push(target);
            }
        }
        if !targets.is_empty() {
            PrometheusHandler::check_query_target_permission(
                self,
                PermissionTableTargets::resolved(targets),
                ctx,
            )
            .await?;
        }

        let mut result = MetadataQueryResult::default();
        let mut legacy_queries = Vec::new();
        for selector in selectors {
            let plain = selector.is_plain();
            let MetadataSelector {
                query,
                schema,
                name_matchers,
                matchers,
                exact_metric,
                vector_selector,
            } = selector;
            let mut candidates = Vec::new();
            if let Some(metric) = exact_metric {
                if matches!(&purpose, MetadataPurpose::LabelValues(_))
                    && !metric_name_matches(&metric, &name_matchers)
                {
                    continue;
                }
                let table = map_server_query_result(
                    self.catalog_manager
                        .table(ctx.current_catalog(), &schema, &metric, Some(ctx))
                        .await
                        .context(CatalogSnafu),
                )?;
                let is_narthex = match table.as_ref() {
                    Some(table) if is_logical_metric_table(table) => self
                        .logical_tables_are_narthex(std::slice::from_ref(table))
                        .await?
                        .into_iter()
                        .next()
                        .unwrap_or(false),
                    _ => false,
                };
                if !plain {
                    if is_narthex || matches!(&purpose, MetadataPurpose::LabelValues(_)) {
                        return InvalidQuerySnafu {
                            reason: "unsupported selector shape".to_string(),
                        }
                        .fail();
                    }
                    legacy_queries.extend(legacy_prom_queries(&purpose, &time, query, None, ctx)?);
                    continue;
                }
                match table {
                    Some(table) if is_narthex => candidates.push(MetadataScanCandidate::Logical {
                        table,
                        is_narthex: true,
                    }),
                    Some(table) if matches!(&purpose, MetadataPurpose::LabelValues(_)) => {
                        candidates.push(MetadataScanCandidate::Logical {
                            table,
                            is_narthex: false,
                        });
                    }
                    _ => {
                        if matches!(&purpose, MetadataPurpose::Labels | MetadataPurpose::Series) {
                            legacy_queries
                                .extend(legacy_prom_queries(&purpose, &time, query, None, ctx)?);
                        }
                        continue;
                    }
                }
            } else {
                if !plain {
                    let expandable = matches!(&purpose, MetadataPurpose::Series)
                        && name_matchers.len() == 1
                        && name_matchers[0].op != MatchOp::Equal
                        && !name_matchers[0].is_match("")
                        && vector_selector.as_ref().is_some_and(|selector| {
                            selector.name.is_none()
                                && selector.matchers.or_matchers.is_empty()
                                && !selector
                                    .matchers
                                    .matchers
                                    .iter()
                                    .any(|matcher| matcher.name == FIELD_NAME_LABEL)
                        });
                    if !expandable {
                        return InvalidQuerySnafu {
                            reason: "unsupported selector shape".to_string(),
                        }
                        .fail();
                    }
                }
                let (narthex_candidates, legacy_names) = self
                    .metadata_candidate_tables(&purpose, &matchers, &schema, &name_matchers, ctx)
                    .await?;
                if !plain {
                    if !narthex_candidates.is_empty() {
                        return InvalidQuerySnafu {
                            reason: "unsupported selector shape".to_string(),
                        }
                        .fail();
                    }
                    if !legacy_names.is_empty() {
                        legacy_queries.extend(legacy_prom_queries(
                            &purpose,
                            &time,
                            query,
                            Some(legacy_names),
                            ctx,
                        )?);
                    }
                    continue;
                }
                if matches!(&purpose, MetadataPurpose::Series)
                    && !name_matchers.is_empty()
                    && !legacy_names.is_empty()
                {
                    legacy_queries.extend(legacy_prom_queries(
                        &purpose,
                        &time,
                        query,
                        Some(legacy_names),
                        ctx,
                    )?);
                }
                candidates.extend(narthex_candidates);
            }

            for candidate in candidates {
                match candidate {
                    MetadataScanCandidate::Logical { table, is_narthex } => match &purpose {
                        MetadataPurpose::Labels | MetadataPurpose::Series => {
                            let Some((tag_names, table_matchers)) =
                                logical_metric_label_scan(&table, None, matchers.clone())
                            else {
                                continue;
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
                            let rows = collect_series_label_rows(batches, &tag_names);
                            let metric = table.table_info().name.clone();
                            record_series_rows(
                                &purpose,
                                rows.into_iter()
                                    .map(|labels| (metric.clone(), labels))
                                    .collect(),
                                &mut result,
                            );
                        }
                        MetadataPurpose::LabelValues(label_name) => {
                            let values = self
                                .scan_label_values(
                                    &table,
                                    is_narthex,
                                    label_name,
                                    matchers.clone(),
                                    start,
                                    end,
                                    ctx,
                                )
                                .await;
                            append_label_values(&mut result, values)?;
                        }
                    },
                    MetadataScanCandidate::Physical {
                        physical,
                        members,
                        columns,
                    } => match &purpose {
                        MetadataPurpose::Labels | MetadataPurpose::Series => {
                            let table_name = physical.table_info().full_table_name();
                            let batches = map_server_query_result(
                                self.scan_physical_metric_metadata(
                                    physical,
                                    &members,
                                    &matchers,
                                    columns.clone(),
                                    start,
                                    end,
                                    ctx,
                                )
                                .await,
                            )?;
                            let rows = map_server_query_result(collect_physical_series_labels(
                                batches,
                                &table_name,
                                &members,
                                &columns,
                            ))?;
                            record_series_rows(&purpose, rows, &mut result);
                        }
                        MetadataPurpose::LabelValues(_) => {
                            let table_name = physical.table_info().full_table_name();
                            let values = self
                                .scan_physical_metric_metadata(
                                    physical, &members, &matchers, columns, start, end, ctx,
                                )
                                .await
                                .and_then(|batches| {
                                    collect_physical_label_values(batches, &table_name, &members)
                                });
                            append_label_values(&mut result, values)?;
                        }
                    },
                }
            }
        }
        execute_legacy_metadata_queries(self, &purpose, &mut result, legacy_queries, ctx).await?;
        Ok(result)
    }

    async fn metadata_candidate_tables(
        &self,
        purpose: &MetadataPurpose,
        matchers: &[Matcher],
        schema: &str,
        name_matchers: &[Matcher],
        ctx: &QueryContextRef,
    ) -> server_error::Result<(Vec<MetadataScanCandidate>, Vec<String>)> {
        let mut stream = self
            .catalog_manager
            .tables(ctx.current_catalog(), schema, Some(ctx));
        let mut tables = Vec::new();
        while let Some(table) = stream.next().await {
            tables.push(map_server_query_result(table.context(CatalogSnafu))?);
        }
        let candidates = tables
            .into_iter()
            .filter(|table| {
                !table.table_info().is_physical_table()
                    && table.table_info().name != METRICS_EXEMPLARS_TABLE
                    && metric_name_matches(&table.table_info().name, name_matchers)
            })
            .collect::<Vec<_>>();
        let names = candidates
            .iter()
            .map(|table| table.table_info().name.clone())
            .collect::<Vec<_>>();
        let allowed = PrometheusHandler::filter_metadata_metric_names(self, names, schema, ctx)
            .await?
            .into_iter()
            .collect::<HashSet<_>>();
        let logical = candidates
            .into_iter()
            .filter(|table| {
                allowed.contains(&table.table_info().name) && is_logical_metric_table(table)
            })
            .collect::<Vec<_>>();
        let ownership = self.logical_tables_physical_owners(&logical).await?;
        let mut groups = BTreeMap::<TableId, Vec<TableRef>>::new();
        let mut legacy_names = Vec::new();
        for (table, (physical_id, is_narthex)) in logical.into_iter().zip(ownership) {
            if is_narthex {
                groups.entry(physical_id).or_default().push(table);
            } else {
                legacy_names.push(table.table_info().name.clone());
            }
        }
        let physical_ids = groups
            .iter()
            .filter(|(_, tables)| tables.len() > 1)
            .map(|(id, _)| *id)
            .collect::<Vec<_>>();
        let physical_tables = if physical_ids.is_empty() {
            Vec::new()
        } else {
            map_server_query_result(
                self.catalog_manager
                    .tables_by_ids(ctx.current_catalog(), schema, &physical_ids)
                    .await
                    .context(CatalogSnafu),
            )?
        };
        let physical_tables = physical_tables
            .into_iter()
            .map(|table| (table.table_info().table_id(), table))
            .collect::<BTreeMap<_, _>>();
        let label_name = match purpose {
            MetadataPurpose::LabelValues(label_name) => Some(label_name.as_str()),
            _ => None,
        };
        let mut candidates = Vec::new();
        for (physical_id, tables) in groups {
            let physical = if tables.len() < 2 {
                None
            } else {
                physical_tables
                    .get(&physical_id)
                    .filter(|physical| is_narthex_physical_info(physical.table_info().as_ref()))
            };
            if let Some(physical) = physical {
                let members = physical_metric_members(&tables, label_name, matchers);
                let columns = match label_name {
                    Some(label_name) => vec![label_name.to_string()],
                    None => physical_metric_required_tags(&members),
                };
                if members.len() > 1 && physical_metric_scan_supports(physical, &members, &columns)
                {
                    candidates.push(MetadataScanCandidate::Physical {
                        physical: physical.clone(),
                        members,
                        columns,
                    });
                    continue;
                }
            }
            candidates.extend(
                tables
                    .into_iter()
                    .map(|table| MetadataScanCandidate::Logical {
                        table,
                        is_narthex: true,
                    }),
            );
        }
        Ok((candidates, legacy_names))
    }

    async fn logical_tables_are_narthex(
        &self,
        tables: &[TableRef],
    ) -> server_error::Result<Vec<bool>> {
        Ok(self
            .logical_tables_physical_owners(tables)
            .await?
            .into_iter()
            .map(|(_, is_narthex)| is_narthex)
            .collect())
    }

    async fn logical_tables_physical_owners(
        &self,
        tables: &[TableRef],
    ) -> server_error::Result<Vec<(TableId, bool)>> {
        if tables.is_empty() {
            return Ok(Vec::new());
        }
        let mut ids = Vec::new();
        for table in tables {
            ids.push(table.table_info().table_id());
        }
        let routes = self
            .table_metadata_manager()
            .table_route_manager()
            .table_route_storage()
            .batch_get(&ids)
            .await
            .map_err(BoxedError::new)
            .context(ExecuteQuerySnafu)?;
        let mut physical_ids = Vec::new();
        let mut owners = Vec::new();
        for (table, route) in tables.iter().zip(routes) {
            let Some(TableRouteValue::Logical(route)) = route else {
                let id = table.table_info().table_id();
                return UnexpectedResultSnafu {
                    reason: format!("missing route for {id}"),
                }
                .fail();
            };
            let physical_id = route.physical_table_id();
            if !physical_ids.contains(&physical_id) {
                physical_ids.push(physical_id);
            }
            owners.push(physical_id);
        }
        let infos = map_server_query_result(
            self.catalog_manager
                .table_infos_by_ids(&physical_ids)
                .await
                .context(CatalogSnafu),
        )?;
        let mut narthex = HashSet::new();
        for (id, info) in physical_ids.into_iter().zip(infos) {
            let Some(info) = info else {
                return UnexpectedResultSnafu {
                    reason: format!("missing table {id}"),
                }
                .fail();
            };
            if is_narthex_physical_info(&info) {
                narthex.insert(id);
            }
        }
        Ok(owners
            .into_iter()
            .map(|id| (id, narthex.contains(&id)))
            .collect())
    }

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

    /// Scans `physical` for the distinct `__table_id` and `columns` tuples that
    /// match the members' tag matchers within the optional inclusive time range.
    async fn scan_physical_metric_metadata(
        &self,
        physical: TableRef,
        members: &[PhysicalMetricMember],
        matchers: &[Matcher],
        mut columns: Vec<String>,
        start: Option<SystemTime>,
        end: Option<SystemTime>,
        ctx: &QueryContextRef,
    ) -> Result<Vec<RecordBatch>> {
        if members.is_empty() {
            return Ok(Vec::new());
        }
        let scan_plan = self.table_scan_plan(&physical)?;
        let Some(conditions) =
            physical_metric_conditions(members, matchers.to_vec(), scan_plan.schema())
                .context(PrometheusLabelValuesQueryPlanSnafu)?
        else {
            return Ok(Vec::new());
        };
        columns.insert(0, DATA_SCHEMA_TABLE_ID_COLUMN_NAME.to_string());
        let logical_plan = promql::label_values::rewrite_series_labels_query(
            physical, scan_plan, conditions, columns, start, end,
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

    async fn scan_label_values(
        &self,
        table: &TableRef,
        is_narthex: bool,
        label_name: &str,
        matchers: Vec<Matcher>,
        start: Option<SystemTime>,
        end: Option<SystemTime>,
        ctx: &QueryContextRef,
    ) -> Result<Vec<String>> {
        let matchers = if is_narthex {
            let Some((_, matchers)) = logical_metric_label_scan(table, Some(label_name), matchers)
            else {
                return Ok(Vec::new());
            };
            matchers
        } else {
            if table.schema().column_schema_by_name(label_name).is_none() {
                return table::error::ColumnNotExistsSnafu {
                    column_name: label_name.to_string(),
                    table_name: table.table_info().full_table_name(),
                }
                .fail()
                .context(TableSnafu);
            }
            matchers
        };

        let batches = self
            .scan_distinct_column(
                table.clone(),
                matchers,
                label_name.to_string(),
                start,
                end,
                ctx,
            )
            .await?;

        let mut results = Vec::new();
        for batch in batches {
            batch
                .iter_column_as_string(0)
                .flatten()
                .for_each(|x| results.push(x))
        }

        Ok(results)
    }
}

fn legacy_prom_queries(
    purpose: &MetadataPurpose,
    time: &MetadataQueryTime,
    query: String,
    metric_names: Option<Vec<String>>,
    ctx: &QueryContextRef,
) -> server_error::Result<Vec<ParsedPromQuery>> {
    let query = ParsedPromQuery::parse(time.prom_query(query), ctx)?;
    match metric_names {
        Some(metric_names) if matches!(purpose, MetadataPurpose::Series) => {
            Ok(expand_metric_name_queries(&query, metric_names))
        }
        _ => Ok(vec![query]),
    }
}

fn map_server_query_result<T>(result: Result<T>) -> server_error::Result<T> {
    result.map_err(BoxedError::new).context(ExecuteQuerySnafu)
}

fn is_logical_metric_table(table: &TableRef) -> bool {
    let info = table.table_info();
    let options = &info.meta.options.extra_options;
    info.meta.engine == METRIC_ENGINE_NAME
        && !info.is_physical_table()
        && options.contains_key(LOGICAL_TABLE_METADATA_KEY)
}

fn is_narthex_physical_info(info: &TableInfo) -> bool {
    let options = &info.meta.options.extra_options;
    let narthex = matches!(options.get(SST_FORMAT_KEY), Some(format) if format == "narthex");
    info.meta.engine == METRIC_ENGINE_NAME && info.is_physical_table() && narthex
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

fn physical_metric_members(
    tables: &[TableRef],
    label_name: Option<&str>,
    matchers: &[Matcher],
) -> Vec<PhysicalMetricMember> {
    tables
        .iter()
        .filter_map(|table| {
            let (tag_names, _) = logical_metric_label_scan(table, label_name, matchers.to_vec())?;
            Some(PhysicalMetricMember {
                table: table.clone(),
                table_id: table.table_info().table_id(),
                tag_names,
            })
        })
        .collect()
}

fn physical_metric_required_tags(members: &[PhysicalMetricMember]) -> Vec<String> {
    let mut tags = Vec::new();
    for member in members {
        for tag in &member.tag_names {
            if !tags.contains(tag) {
                tags.push(tag.clone());
            }
        }
    }
    tags
}

fn physical_metric_scan_supports(
    physical: &TableRef,
    members: &[PhysicalMetricMember],
    columns: &[String],
) -> bool {
    let schema = physical.schema();
    let has_table_id = schema
        .column_schema_by_name(DATA_SCHEMA_TABLE_ID_COLUMN_NAME)
        .is_some_and(|column| {
            matches!(
                column.data_type,
                datatypes::prelude::ConcreteDataType::UInt32(_)
            )
        });
    let tag_column_supported = |name: &str| {
        schema
            .column_schema_by_name(name)
            .is_some_and(|column| column.is_nullable() && column.data_type.is_string())
    };
    has_table_id
        && schema.timestamp_column().is_some()
        && columns.iter().all(|column| tag_column_supported(column))
        && members
            .iter()
            .all(|member| member.tag_names.iter().all(|tag| tag_column_supported(tag)))
}

fn physical_metric_conditions(
    members: &[PhysicalMetricMember],
    matchers: Vec<Matcher>,
    schema: &DFSchemaRef,
) -> query::promql::error::Result<Option<Vec<Expr>>> {
    if members.is_empty() {
        return Ok(None);
    }
    let tag_names = physical_metric_required_tags(members);
    let Some(matchers) = metric_tag_matchers(&tag_names, matchers) else {
        return Ok(None);
    };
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
    let matcher_exprs = PromPlanner::matchers_to_expr(Matchers::new(matchers), schema)?;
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
            if let Some(Some(value)) = label_values.get(row) {
                values.push(value.clone());
            }
        }
    }
    Ok(values)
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

fn record_series_rows(
    purpose: &MetadataPurpose,
    rows: Vec<(String, BTreeMap<String, String>)>,
    result: &mut MetadataQueryResult,
) {
    if matches!(purpose, MetadataPurpose::Labels) {
        if rows.is_empty() {
            return;
        }
        result.values.push(METRIC_NAME_LABEL.to_string());
        for (_, labels) in rows {
            result.values.extend(labels.into_keys());
        }
    } else {
        result.series.extend(rows);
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

    fn test_metric_table(
        name: &str,
        table_id: TableId,
        tag_names: &[&str],
        physical: bool,
    ) -> TableRef {
        let mut columns = tag_names
            .iter()
            .map(|name| ColumnSchema::new(*name, ConcreteDataType::string_datatype(), true))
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
        let mut primary_key_indices = (0..tag_names.len()).collect::<Vec<_>>();
        primary_key_indices.extend([table_id_index, tsid_index]);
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
        if physical {
            options
                .extra_options
                .insert(SST_FORMAT_KEY.to_string(), "narthex".to_string());
        }
        let meta = TableMetaBuilder::empty()
            .schema(schema)
            .primary_key_indices(primary_key_indices)
            .value_indices(vec![value_index])
            .engine(METRIC_ENGINE_NAME.to_string())
            .next_column_id((tsid_index + 1) as u32)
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
        test_metric_table(name, table_id, tag_names, false)
    }

    fn physical_metric_table(table_id: TableId, tag_names: &[&str]) -> TableRef {
        test_metric_table("physical_metric", table_id, tag_names, true)
    }

    fn split_or_terms(expr: &Expr) -> Vec<&Expr> {
        match expr {
            Expr::BinaryExpr(binary) if binary.op == datafusion_expr::Operator::Or => {
                let mut terms = split_or_terms(binary.left.as_ref());
                terms.extend(split_or_terms(binary.right.as_ref()));
                terms
            }
            expr => vec![expr],
        }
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
        let requests = logical_metric_table("requests", 2, &["host", "zone"]);
        let errors = logical_metric_table("errors", 3, &["host"]);
        let matchers = vec![
            Matcher::new(MatchOp::Equal, "host", "api"),
            Matcher::new(MatchOp::Equal, "zone", ""),
        ];
        let members = physical_metric_members(&[requests, errors], None, &matchers);
        assert_eq!(members.len(), 2);
        let plan = scan_plan(&physical);
        let conditions = physical_metric_conditions(&members, matchers, plan.schema()).unwrap();
        let Some(conditions) = conditions else {
            panic!("expected physical conditions");
        };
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
        assert_eq!(ids, vec![2, 3]);

        let shared = &conditions[1];
        assert!(
            !shared
                .to_string()
                .contains(DATA_SCHEMA_TABLE_ID_COLUMN_NAME),
            "{shared}"
        );
        assert_eq!(datafusion_expr::utils::split_conjunction(shared).len(), 2);
        assert_eq!(split_or_terms(shared).len(), 1);
    }

    #[test]
    fn physical_conditions_keep_large_member_set_in_one_id_list_and_shared_condition() {
        let physical = physical_metric_table(1, &["host", "zone"]);
        let tables = (0..129u32)
            .map(|index| {
                logical_metric_table(&format!("metric_{index}"), index + 2, &["host", "zone"])
            })
            .collect::<Vec<_>>();
        let matchers = vec![
            Matcher::new(MatchOp::Equal, "host", "api"),
            Matcher::new(MatchOp::Equal, "zone", "east"),
        ];
        let members = physical_metric_members(&tables, None, &matchers);
        assert_eq!(members.len(), 129);

        let plan = scan_plan(&physical);
        let conditions = physical_metric_conditions(&members, matchers, plan.schema())
            .unwrap()
            .expect("expected physical conditions");
        assert_eq!(conditions.len(), 2);

        let Expr::InList(in_list) = &conditions[0] else {
            panic!("expected table id IN list, got {:?}", conditions[0]);
        };
        assert!(!in_list.negated);
        let ids = in_list
            .list
            .iter()
            .map(|expr| match expr {
                Expr::Literal(datafusion::common::ScalarValue::UInt32(Some(id)), _) => *id,
                other => panic!("expected UInt32 literal, got {other:?}"),
            })
            .collect::<Vec<_>>();
        assert_eq!(ids, (2u32..=130).collect::<Vec<_>>());

        let shared = &conditions[1];
        assert!(
            !shared
                .to_string()
                .contains(DATA_SCHEMA_TABLE_ID_COLUMN_NAME),
            "{shared}"
        );
        assert_eq!(split_or_terms(shared).len(), 1);
        let terms = datafusion_expr::utils::split_conjunction(shared);
        assert_eq!(terms.len(), 2);
        assert!(terms.iter().any(|term| term.to_string().contains("host")));
        assert!(terms.iter().any(|term| term.to_string().contains("zone")));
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

        let plan = scan_plan(&physical);
        let conditions = physical_metric_conditions(&members, matchers, plan.schema())
            .unwrap()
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
    fn physical_shared_conditions_ignore_non_tag_matchers_and_unauthorized_ids() {
        let physical = physical_metric_table(1, &["host", "zone"]);
        let requests = logical_metric_table("requests", 2, &["host", "zone"]);
        let errors = logical_metric_table("errors", 3, &["host"]);
        let unauthorized = logical_metric_table("secret", 5, &["host", "zone"]);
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
        assert!(
            !members
                .iter()
                .any(|member| member.table_id == unauthorized.table_info().table_id())
        );

        let plan = scan_plan(&physical);
        let conditions = physical_metric_conditions(&members, matchers, plan.schema())
            .unwrap()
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
        assert!(
            physical_metric_conditions(&members, rejecting, plan.schema())
                .unwrap()
                .is_none()
        );
    }

    #[test]
    fn physical_scan_compatibility_requires_nullable_string_tag_columns() {
        let physical = physical_metric_table(1, &["host", "zone"]);
        let requests = logical_metric_table("requests", 2, &["host", "zone"]);
        let members = physical_metric_members(&[requests.clone()], None, &[]);
        assert!(physical_metric_scan_supports(
            &physical,
            &members,
            &["host".to_string(), "zone".to_string()]
        ));
        assert!(!physical_metric_scan_supports(
            &physical,
            &members,
            &["missing".to_string()]
        ));

        let nonnullable = metric_table_with_schema(true);
        assert!(!physical_metric_scan_supports(
            &nonnullable,
            &members,
            &["host".to_string(), "zone".to_string()]
        ));

        let wrong_type = vec![PhysicalMetricMember {
            table: requests,
            table_id: 2,
            tag_names: vec!["value".to_string()],
        }];
        assert!(!physical_metric_scan_supports(
            &physical,
            &wrong_type,
            &["value".to_string()]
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
    fn physical_label_values_skip_unknown_table_ids_and_nulls() {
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
        assert_eq!(values, vec!["api", "api", ""]);
    }
}
