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

use std::collections::{BTreeMap, HashSet};

use catalog::information_schema::TABLES;
use common_catalog::consts::{INFORMATION_SCHEMA_NAME, METRICS_EXEMPLARS_TABLE};
use common_error::ext::BoxedError;
use common_meta::key::table_route::TableRouteValue;
use futures::StreamExt;
use promql_parser::label::Matcher;
use servers::error::{
    self as server_error, ExecuteQuerySnafu, InvalidQuerySnafu, UnexpectedResultSnafu,
};
use servers::prom_store::{FIELD_NAME_LABEL, is_database_selection_label};
use servers::prometheus_handler::{MetadataPurpose, metric_name_matches};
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

use crate::error::{CatalogSnafu, Result, TableNotFoundSnafu};
use crate::instance::Instance;

pub(super) enum MetadataScanCandidate {
    Logical {
        table: TableRef,
        is_narthex: bool,
    },
    Physical {
        physical: TableRef,
        members: Vec<PhysicalMetricMember>,
        columns: Vec<String>,
        tag_matchers: Vec<Matcher>,
    },
}

pub(super) struct PhysicalMetricMember {
    pub(super) table: TableRef,
    pub(super) table_id: TableId,
    pub(super) tag_names: Vec<String>,
}

pub(super) enum ExactMetricResolution {
    Legacy,
    Candidate(MetadataScanCandidate),
}

impl Instance {
    pub(super) async fn resolve_exact_metric(
        &self,
        purpose: &MetadataPurpose,
        metric: &str,
        schema: &str,
        name_matchers: &[Matcher],
        plain: bool,
        ctx: &QueryContextRef,
    ) -> server_error::Result<Option<ExactMetricResolution>> {
        if matches!(purpose, MetadataPurpose::LabelValues(_))
            && !metric_name_matches(metric, name_matchers)
        {
            return Ok(None);
        }
        let table = super::map_server_query_result(
            self.catalog_manager
                .table(ctx.current_catalog(), schema, metric, Some(ctx))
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
            if is_narthex || matches!(purpose, MetadataPurpose::LabelValues(_)) {
                return InvalidQuerySnafu {
                    reason: "unsupported selector shape".to_string(),
                }
                .fail();
            }
            return Ok(Some(ExactMetricResolution::Legacy));
        }
        match table {
            Some(table) if is_narthex => {
                if !metric_name_matches(metric, name_matchers) {
                    return Ok(None);
                }
                Ok(Some(ExactMetricResolution::Candidate(
                    MetadataScanCandidate::Logical {
                        table,
                        is_narthex: true,
                    },
                )))
            }
            Some(table) if matches!(purpose, MetadataPurpose::LabelValues(_)) => Ok(Some(
                ExactMetricResolution::Candidate(MetadataScanCandidate::Logical {
                    table,
                    is_narthex: false,
                }),
            )),
            _ => {
                if matches!(purpose, MetadataPurpose::Labels | MetadataPurpose::Series) {
                    Ok(Some(ExactMetricResolution::Legacy))
                } else {
                    Ok(None)
                }
            }
        }
    }

    pub(super) async fn metadata_candidate_tables(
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
            tables.push(super::map_server_query_result(table.context(CatalogSnafu))?);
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
        let allowed = super::permission::filter_metadata_metric_names(self, names, schema, ctx)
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
            super::map_server_query_result(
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
                let required_tags = physical_metric_required_tags(&members);
                let columns = match label_name {
                    Some(label_name) => vec![label_name.to_string()],
                    None => required_tags.clone(),
                };
                if members.len() > 1
                    && physical_metric_scan_supports(physical, &required_tags)
                    && let Some(tag_matchers) =
                        metric_tag_matchers(&required_tags, matchers.to_vec())
                {
                    candidates.push(MetadataScanCandidate::Physical {
                        physical: physical.clone(),
                        members,
                        columns,
                        tag_matchers,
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

    pub(super) async fn metric_names_table(&self, ctx: &QueryContextRef) -> Result<TableRef> {
        self.catalog_manager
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
            })
    }

    pub(super) async fn physical_metric_tables(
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

    pub(super) async fn metric_names_by_table_ids(
        &self,
        catalog: &str,
        schema: &str,
        table_ids: &[TableId],
    ) -> Result<Vec<String>> {
        let tables = self
            .catalog_manager
            .tables_by_ids(catalog, schema, table_ids)
            .await
            .context(CatalogSnafu)?;
        Ok(tables
            .into_iter()
            .map(|table| table.table_info().name.clone())
            .collect())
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
        let infos = super::map_server_query_result(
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
}

pub(super) fn is_logical_metric_table(table: &TableRef) -> bool {
    let info = table.table_info();
    let options = &info.meta.options.extra_options;
    info.meta.engine == METRIC_ENGINE_NAME
        && !info.is_physical_table()
        && options.contains_key(LOGICAL_TABLE_METADATA_KEY)
}

pub(super) fn is_narthex_physical_info(info: &TableInfo) -> bool {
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
    name == promql_parser::label::METRIC_NAME || is_selection_matcher(name)
}

/// Returns the real row key tags of a logical metric table.
pub(super) fn metric_tag_names(table: &TableRef) -> Vec<String> {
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

/// Returns whether `matchers` can match a table that carries `tag_names` alone.
///
/// A matcher on a missing label reads the empty value, and selection matchers
/// never restrict tags.
fn metric_tags_accept_matchers(tag_names: &[String], matchers: &[Matcher]) -> bool {
    matchers.iter().all(|matcher| {
        is_selection_matcher(&matcher.name)
            || tag_names.contains(&matcher.name)
            || matcher.is_match("")
    })
}

/// Restricts `matchers` to real tags, applying missing-label semantics to the rest.
///
/// Returns `None` when a non-tag matcher rejects the empty string, which leaves
/// the table with no matching series.
pub(super) fn metric_tag_matchers(
    tag_names: &[String],
    matchers: Vec<Matcher>,
) -> Option<Vec<Matcher>> {
    if !metric_tags_accept_matchers(tag_names, &matchers) {
        return None;
    }
    Some(
        matchers
            .into_iter()
            .filter(|matcher| {
                !is_selection_matcher(&matcher.name) && tag_names.contains(&matcher.name)
            })
            .collect(),
    )
}

/// Resolves the row key tags of a logical metric table carrying `label_name`.
fn logical_metric_tags(table: &TableRef, label_name: Option<&str>) -> Option<Vec<String>> {
    if !is_logical_metric_table(table) {
        return None;
    }
    let tag_names = metric_tag_names(table);
    if label_name.is_some_and(|label| !tag_names.iter().any(|tag| tag == label)) {
        return None;
    }
    Some(tag_names)
}

/// Resolves the tags and tag-only matchers of a logical metric table.
///
/// Returns `None` when the table is not a logical metric table, when
/// `label_name` is not a tag, or when a matcher excludes the missing-label
/// value, so callers return no rows without reading non-tag columns.
pub(super) fn logical_metric_label_scan(
    table: &TableRef,
    label_name: Option<&str>,
    matchers: Vec<Matcher>,
) -> Option<(Vec<String>, Vec<Matcher>)> {
    let tag_names = logical_metric_tags(table, label_name)?;
    let matchers = metric_tag_matchers(&tag_names, matchers)?;
    Some((tag_names, matchers))
}

pub(super) fn physical_metric_members(
    tables: &[TableRef],
    label_name: Option<&str>,
    matchers: &[Matcher],
) -> Vec<PhysicalMetricMember> {
    tables
        .iter()
        .filter_map(|table| {
            let tag_names = logical_metric_tags(table, label_name)?;
            if !metric_tags_accept_matchers(&tag_names, matchers) {
                return None;
            }
            Some(PhysicalMetricMember {
                table: table.clone(),
                table_id: table.table_info().table_id(),
                tag_names,
            })
        })
        .collect()
}

pub(super) fn physical_metric_required_tags(members: &[PhysicalMetricMember]) -> Vec<String> {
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

pub(super) fn physical_metric_scan_supports(physical: &TableRef, required_tags: &[String]) -> bool {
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
        && required_tags.iter().all(|tag| tag_column_supported(tag))
}
