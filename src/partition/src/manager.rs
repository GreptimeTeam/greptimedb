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

use api::v1::Rows;
use common_meta::cache::{TableRoute, TableRouteCacheRef};
use common_meta::instruction::CacheIdent;
use common_meta::key::table_info::TableInfoManager;
use common_meta::key::table_route::{PhysicalTableRouteValue, TableRouteManager};
use common_meta::kv_backend::KvBackendRef;
use common_meta::peer::Peer;
use common_meta::rpc::router::{self, RegionRoute};
use mito_codec::tsid::TsidHash;
use snafu::{OptionExt, ResultExt};
use store_api::metric_engine_consts::{
    DATA_SCHEMA_TABLE_ID_COLUMN_NAME, LOGICAL_TABLE_METADATA_KEY,
    MEMTABLE_PARTITION_TREE_PRIMARY_KEY_ENCODING, METRIC_ENGINE_NAME, PRIMARY_KEY_ENCODING,
    is_metric_engine_internal_column,
};
use store_api::mito_engine_options::SST_FORMAT_KEY;
use store_api::storage::{RegionId, RegionNumber};
use table::metadata::{TableId, TableInfo};
use tokio::sync::OnceCell;

use crate::cache::{CachedPartitionInfo, MetricKey, PartitionInfoCacheRef, PhysicalPartitionInfo};
use crate::error::{FindLeaderSnafu, Result};
use crate::expr::PartitionExpr;
use crate::multi_dim::MultiDimPartitionRule;
use crate::partition::PartitionEvalContext;
use crate::splitter::RowSplitter;
use crate::{PartitionRuleRef, error};

pub type PartitionRuleManagerRef = Arc<PartitionRuleManager>;

/// PartitionRuleManager manages the table routes and partition rules.
/// It provides methods to find regions by:
/// - values (in case of insertion)
/// - filters (in case of select, deletion and update)
pub struct PartitionRuleManager {
    table_route_manager: TableRouteManager,
    table_info_manager: TableInfoManager,
    table_route_cache: TableRouteCacheRef,
    partition_info_cache: PartitionInfoCacheRef,
}

#[derive(Debug, Clone)]
pub struct PartitionInfo {
    pub id: RegionId,
    /// Parsed partition expression, shared with other views of the same route.
    pub partition_expr: Option<Arc<PartitionExpr>>,
}

#[derive(Debug, Clone)]
pub struct PartitionInfoWithVersion {
    pub id: RegionId,
    /// Parsed partition expression, shared with other views of the same route.
    pub partition_expr: Option<Arc<PartitionExpr>>,
    pub partition_expr_version: Option<u64>,
}

impl PartitionRuleManager {
    pub fn new(
        kv_backend: KvBackendRef,
        table_route_cache: TableRouteCacheRef,
        partition_info_cache: PartitionInfoCacheRef,
    ) -> Self {
        Self {
            table_info_manager: TableInfoManager::new(kv_backend.clone()),
            table_route_manager: TableRouteManager::new(kv_backend),
            table_route_cache,
            partition_info_cache,
        }
    }

    pub async fn find_physical_table_route(
        &self,
        table_id: TableId,
    ) -> Result<Arc<PhysicalTableRouteValue>> {
        Ok(self.find_physical_table_route_with_id(table_id).await?.1)
    }

    /// Evicts the physical route shared by a table and its logical tables.
    pub async fn invalidate_physical_route(&self, table_id: TableId) -> Result<()> {
        self.table_route_cache
            .invalidate(&[CacheIdent::TableId(table_id)])
            .await
            .context(error::TableRouteManagerSnafu)
    }

    /// Returns the resolved physical table id and its route.
    pub async fn find_physical_table_route_with_id(
        &self,
        table_id: TableId,
    ) -> Result<(TableId, Arc<PhysicalTableRouteValue>)> {
        match self
            .table_route_cache
            .get(table_id)
            .await
            .context(error::TableRouteManagerSnafu)?
            .context(error::TableRouteNotFoundSnafu { table_id })?
            .as_ref()
        {
            TableRoute::Physical(physical_table_route) => {
                Ok((table_id, physical_table_route.clone()))
            }
            TableRoute::Logical(logical_table_route) => {
                let physical_table_id = logical_table_route.physical_table_id();
                let physical_table_route = self
                    .table_route_cache
                    .get(physical_table_id)
                    .await
                    .context(error::TableRouteManagerSnafu)?
                    .context(error::TableRouteNotFoundSnafu {
                        table_id: physical_table_id,
                    })?;

                let physical_table_route = physical_table_route
                    .as_physical_table_route_ref()
                    .context(error::UnexpectedSnafu{
                        err_msg: format!(
                            "Expected the physical table route, but got logical table route, table: {physical_table_id}"
                        ),
                    })?;

                Ok((physical_table_id, physical_table_route.clone()))
            }
        }
    }

    pub async fn batch_find_region_routes(
        &self,
        table_ids: &[TableId],
    ) -> Result<HashMap<TableId, Vec<RegionRoute>>> {
        let table_routes = self
            .table_route_manager
            .batch_get_physical_table_routes(table_ids)
            .await
            .context(error::TableRouteManagerSnafu)?;

        let mut table_region_routes = HashMap::with_capacity(table_routes.len());

        for (table_id, table_route) in table_routes {
            let region_routes = table_route.region_routes;
            table_region_routes.insert(table_id, region_routes);
        }

        Ok(table_region_routes)
    }

    /// Loads cached routing metadata for callers that only inspect region IDs or partitions.
    /// Peer-address consumers use `batch_find_region_routes` to refresh node addresses.
    pub async fn batch_cached_physical_table_routes(
        &self,
        table_ids: &[TableId],
    ) -> Result<HashMap<TableId, Arc<PhysicalTableRouteValue>>> {
        TableRouteManager::resolve_physical_table_routes(table_ids, |ids| async move {
            self.table_route_cache.get_many(&ids).await
        })
        .await
        .context(error::TableRouteManagerSnafu)
    }

    /// Returns the physical partition info with version.
    pub async fn find_physical_partition_info(
        &self,
        table_id: TableId,
    ) -> Result<Arc<PhysicalPartitionInfo>> {
        Ok(self.physical_partition(table_id).await?.0)
    }

    pub async fn batch_find_table_partitions(
        &self,
        table_ids: &[TableId],
    ) -> Result<HashMap<TableId, Vec<PartitionInfo>>> {
        let routes = self.batch_cached_physical_table_routes(table_ids).await?;

        let mut results = HashMap::with_capacity(table_ids.len());

        for (table_id, route) in routes {
            results.insert(
                table_id,
                create_partitions_from_region_routes(table_id, &route.region_routes)?,
            );
        }

        Ok(results)
    }

    pub async fn find_table_partition_rule(
        &self,
        table_info: &TableInfo,
    ) -> Result<(PartitionRuleRef, HashMap<RegionNumber, Option<u64>>)> {
        let (rule, versions, _) = self.find_write_rule_inner(table_info, false).await?;
        Ok((rule, versions))
    }

    /// Returns the partition rule, per-region expression versions and physical key
    /// metadata from the same route. Only logical metric tables get key metadata.
    pub async fn find_write_rule(
        &self,
        table_info: &TableInfo,
    ) -> Result<(
        PartitionRuleRef,
        HashMap<RegionNumber, Option<u64>>,
        Option<Arc<MetricKey>>,
    )> {
        self.find_write_rule_inner(table_info, true).await
    }

    /// Find the leader of the region.
    pub async fn find_region_leader(&self, region_id: RegionId) -> Result<Peer> {
        let region_routes = &self
            .find_physical_table_route(region_id.table_id())
            .await?
            .region_routes;

        router::find_region_leader(region_routes, region_id.region_number()).context(
            FindLeaderSnafu {
                region_id,
                table_id: region_id.table_id(),
            },
        )
    }

    pub async fn split_rows(
        &self,
        table_info: &TableInfo,
        rows: Rows,
    ) -> Result<HashMap<RegionNumber, (Rows, Option<u64>)>> {
        let (partition_rule, partition_versions) =
            self.find_table_partition_rule(table_info).await?;

        let result = RowSplitter::new(partition_rule)
            .split(rows)?
            .into_iter()
            .map(|(region_number, rows)| {
                (
                    region_number,
                    (
                        rows,
                        partition_versions
                            .get(&region_number)
                            .copied()
                            .unwrap_or_default(),
                    ),
                )
            })
            .collect::<HashMap<_, _>>();

        Ok(result)
    }

    async fn physical_partition(
        &self,
        table_id: TableId,
    ) -> Result<(Arc<PhysicalPartitionInfo>, Arc<OnceCell<Arc<MetricKey>>>)> {
        let lookup = |table_id| async move {
            self.partition_info_cache
                .get(table_id)
                .await
                .context(error::GetPartitionInfoSnafu)?
                .context(error::TableRouteNotFoundSnafu { table_id })
        };
        let cached = match lookup(table_id).await? {
            CachedPartitionInfo::Logical(id) => lookup(id).await?,
            physical => physical,
        };
        match cached {
            CachedPartitionInfo::Physical(info, key_cell) => Ok((info, key_cell)),
            CachedPartitionInfo::Logical(id) => error::UnexpectedSnafu {
                err_msg: format!("Expected a physical partition route, got logical table {id}"),
            }
            .fail(),
        }
    }

    async fn find_write_rule_inner(
        &self,
        table_info: &TableInfo,
        encode_keys: bool,
    ) -> Result<(
        PartitionRuleRef,
        HashMap<RegionNumber, Option<u64>>,
        Option<Arc<MetricKey>>,
    )> {
        let (partition_info, key_cell) = self.physical_partition(table_info.table_id()).await?;
        let partition_versions = partition_info
            .partitions
            .iter()
            .map(|r| (r.id.region_number(), r.partition_expr_version))
            .collect::<HashMap<RegionNumber, Option<u64>>>();
        let (mut regions, exprs): (Vec<_>, Vec<_>) = partition_info
            .partitions
            .iter()
            .filter_map(|partition| {
                partition
                    .partition_expr
                    .as_ref()
                    .map(|expr| (partition.id.region_number(), (**expr).clone()))
            })
            .unzip();
        // Empty expressions belong to the default region. Keep it after the
        // explicit regions so expression indices still identify the right region.
        regions.extend(
            partition_info
                .partitions
                .iter()
                .filter(|partition| partition.partition_expr.is_none())
                .map(|partition| partition.id.region_number()),
        );
        let (partition_columns, eval_context) =
            Self::resolve_partition_columns_and_context(table_info, &exprs)?;
        let mut rule = MultiDimPartitionRule::try_new(partition_columns, regions, exprs, false)?
            .with_eval_context(eval_context);
        let mut metric_key = None;
        if matches!(eval_context, PartitionEvalContext::WithTableId { .. })
            && (encode_keys || rule.references_tsid())
        {
            let physical_id = partition_info
                .partitions
                .first()
                .context(error::TableRouteNotFoundSnafu {
                    table_id: table_info.table_id(),
                })?
                .id
                .table_id();
            let key = key_cell
                .get_or_try_init(|| async {
                    let physical = self
                        .table_info_manager
                        .get(physical_id)
                        .await
                        .context(error::GetPartitionInfoSnafu)?
                        .context(error::TableRouteNotFoundSnafu {
                            table_id: physical_id,
                        })?;
                    let info = &physical.table_info;
                    let options = &info.meta.options.extra_options;
                    let hash =
                        TsidHash::from_sst_format(options.get(SST_FORMAT_KEY).map(String::as_str));
                    let sparse = options
                        .get(PRIMARY_KEY_ENCODING)
                        .or_else(|| options.get(MEMTABLE_PARTITION_TREE_PRIMARY_KEY_ENCODING))
                        .is_none_or(|v| v.eq_ignore_ascii_case("sparse"));
                    let sparse_ids = if sparse && info.is_physical_table() {
                        info.name_to_ids()
                    } else {
                        None
                    };
                    Ok::<_, error::Error>(Arc::new(MetricKey { hash, sparse_ids }))
                })
                .await?;
            if rule.references_tsid() {
                rule.set_tsid_inputs(key.hash, table_info.meta.row_key_column_names());
            }
            metric_key = Some(key.clone());
        }
        Ok((Arc::new(rule), partition_versions, metric_key))
    }

    /// Resolves all expression inputs, including identity supplied outside the payload.
    fn resolve_partition_columns_and_context(
        table_info: &TableInfo,
        exprs: &[PartitionExpr],
    ) -> Result<(Vec<String>, PartitionEvalContext)> {
        let mut referenced = HashSet::new();
        for expr in exprs {
            expr.collect_column_names(&mut referenced);
        }
        let mut referenced: Vec<_> = referenced.into_iter().collect();
        // Keep rule snapshots deterministic despite collecting names in a HashSet.
        referenced.sort_unstable();

        if table_info.meta.engine != METRIC_ENGINE_NAME
            || !table_info
                .meta
                .options
                .extra_options
                .contains_key(LOGICAL_TABLE_METADATA_KEY)
        {
            let mut columns: Vec<_> = table_info.meta.partition_column_names().cloned().collect();
            for column in referenced {
                if !(table_info.meta.engine == METRIC_ENGINE_NAME
                    && column == DATA_SCHEMA_TABLE_ID_COLUMN_NAME)
                    && table_info
                        .meta
                        .schema
                        .column_schema_by_name(&column)
                        .is_none()
                {
                    return error::UndefinedColumnSnafu { column }.fail();
                }
                if !columns.contains(&column) {
                    columns.push(column);
                }
            }
            return Ok((columns, PartitionEvalContext::FromPayload));
        }

        // Catalog maps only physical partition columns present in the logical schema.
        // Routing supplies the table id and derives the TSID from the logical tags.
        for column in &referenced {
            if !is_metric_engine_internal_column(column)
                && table_info
                    .meta
                    .schema
                    .column_schema_by_name(column)
                    .is_none()
            {
                return error::UndefinedColumnSnafu { column }.fail();
            }
        }
        Ok((
            referenced,
            PartitionEvalContext::WithTableId {
                table_id: table_info.table_id(),
            },
        ))
    }
}

/// Creates partitions from region routes.
pub fn create_partitions_from_region_routes(
    table_id: TableId,
    region_routes: &[RegionRoute],
) -> Result<Vec<PartitionInfo>> {
    let mut partitions = Vec::with_capacity(region_routes.len());
    for r in region_routes {
        let partition_expr =
            PartitionExpr::from_json_str(&r.region.partition_expr())?.map(Arc::new);

        // The region routes belong to the physical table but are shared among all logical tables.
        // That it to say, the region id points to the physical table, so we need to use the actual
        // table id (which may be a logical table) to renew the region id.
        let id = RegionId::new(table_id, r.region.id.region_number());
        partitions.push(PartitionInfo { id, partition_expr });
    }

    Ok(partitions)
}
