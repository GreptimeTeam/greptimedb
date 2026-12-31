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

use common_base::hash::partition_expr_version;
use common_error::ext::BoxedError;
use common_meta::cache::{CacheContainer, Initializer, TableRoute, TableRouteCacheRef};
use common_meta::instruction::CacheIdent;
use common_meta::rpc::router::RegionRoute;
use mito_codec::tsid::TsidHash;
use moka::future::Cache;
use snafu::ResultExt;
use store_api::storage::{ColumnId, RegionId, TableId};
use tokio::sync::OnceCell;

use crate::expr::PartitionExpr;
use crate::manager::{PartitionInfo, PartitionInfoWithVersion};

#[derive(Debug, Clone)]
pub struct PhysicalPartitionInfo {
    /// Partitions that participate in write routing.
    ///
    /// Regions marked as `IgnoreAllWrites` are intentionally excluded.
    pub partitions: Vec<PartitionInfoWithVersion>,
    /// Read-side view used by distributed pruning.
    ///
    /// Includes regions marked as `IgnoreAllWrites`. `None` means the view is
    /// unavailable and readers must fall back to scanning all regions.
    pub read_partitions: Option<Vec<PartitionInfo>>,
    /// Version of the table route snapshot these partitions were parsed from.
    ///
    /// Readers may load the route and this cache independently. Comparing
    /// versions lets them detect a snapshot mismatch and fall back to scanning
    /// all regions instead of pruning with expressions for a different region set.
    pub route_version: u64,
}

/// Physical key metadata shared by logical writers for the lifetime of a route.
#[derive(Debug)]
pub struct MetricKey {
    /// Selected from the physical SST format to match the datanode's TSID encoding.
    pub hash: TsidHash,
    /// Dense or legacy tables without physical column IDs use the datanode encoder.
    pub sparse_ids: Option<HashMap<String, ColumnId>>,
}

#[derive(Debug, Clone)]
pub enum CachedPartitionInfo {
    Physical(Arc<PhysicalPartitionInfo>, Arc<OnceCell<Arc<MetricKey>>>),
    Logical(TableId),
}

pub type PartitionInfoCache = CacheContainer<TableId, CachedPartitionInfo, CacheIdent>;

pub type PartitionInfoCacheRef = Arc<PartitionInfoCache>;

/// Parses partition expressions once and returns the writable and read-side views.
///
/// Write routing skips retiring merge sources and overlapping split targets.
/// Read pruning keeps both because retiring sources can still contain data.
/// A malformed expression on an `IgnoreAllWrites` region must not
/// fail the write cache, so only the read view becomes unavailable and callers
/// conservatively fall back to all regions.
pub(crate) fn create_partition_info_from_region_routes(
    table_id: TableId,
    region_routes: &[RegionRoute],
) -> common_meta::error::Result<(Vec<PartitionInfoWithVersion>, Option<Vec<PartitionInfo>>)> {
    let mut writable = Vec::with_capacity(region_routes.len());
    let mut read = Some(Vec::with_capacity(region_routes.len()));

    for r in region_routes {
        let expr_json = r.region.partition_expr();
        let partition_expr = match PartitionExpr::from_json_str(expr_json.as_str()) {
            Ok(expr) => expr.map(Arc::new),
            Err(err) => {
                if r.is_ignore_all_writes() {
                    read = None;
                    continue;
                }
                return Err(BoxedError::new(err)).context(common_meta::error::ExternalSnafu);
            }
        };
        let id = RegionId::new(table_id, r.region.id.region_number());

        if let Some(read) = &mut read {
            read.push(PartitionInfo {
                id,
                partition_expr: partition_expr.as_ref().map(Arc::clone),
            });
        }

        // Ignore regions marked as reject-all-writes; they should not participate
        // in writable partition-cache construction.
        if r.is_ignore_all_writes() {
            continue;
        }

        let partition_expr_version = if expr_json.is_empty() {
            None
        } else {
            Some(partition_expr_version(Some(expr_json.as_str())))
        };
        writable.push(PartitionInfoWithVersion {
            id,
            partition_expr,
            partition_expr_version,
        });
    }

    Ok((writable, read))
}

fn init_factory(
    table_route_cache: TableRouteCacheRef,
) -> Initializer<TableId, CachedPartitionInfo> {
    Arc::new(move |table_id: &TableId| {
        let table_route_cache = table_route_cache.clone();
        Box::pin(async move {
            let Some(table_route) = table_route_cache.get(*table_id).await? else {
                return Ok(None);
            };

            let cached = match table_route.as_ref() {
                TableRoute::Physical(physical) => {
                    let (partitions, read_partitions) = create_partition_info_from_region_routes(
                        *table_id,
                        &physical.region_routes,
                    )?;

                    CachedPartitionInfo::Physical(
                        Arc::new(PhysicalPartitionInfo {
                            partitions,
                            read_partitions,
                            route_version: physical.version(),
                        }),
                        Default::default(),
                    )
                }
                TableRoute::Logical(logical) => {
                    let table_id = logical.physical_table_id();
                    CachedPartitionInfo::Logical(table_id)
                }
            };

            Ok(Some(cached))
        })
    })
}

pub fn new_partition_info_cache(
    name: String,
    cache: Cache<(usize, TableId), CachedPartitionInfo>,
    table_route_cache: TableRouteCacheRef,
) -> PartitionInfoCache {
    CacheContainer::new(
        name,
        cache,
        init_factory(table_route_cache),
        CacheIdent::table_id_key,
    )
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use common_base::hash::partition_expr_version;
    use common_meta::rpc::router::{Region, RegionRoute, WriteRoutePolicy};
    use store_api::storage::RegionId;

    use super::create_partition_info_from_region_routes;

    #[test]
    fn test_writable_partitions_exclude_reject_all_writes() {
        let table_id = 1024;
        let expr_json =
            r#"{"Expr":{"lhs":{"Column":"a"},"op":"GtEq","rhs":{"Value":{"UInt32":10}}}}"#;
        let region_routes = vec![
            RegionRoute {
                region: Region {
                    id: RegionId::new(table_id, 1),
                    partition_expr: expr_json.to_string(),
                    ..Default::default()
                },
                leader_peer: None,
                follower_peers: vec![],
                leader_state: None,
                leader_down_since: None,
                write_route_policy: Some(WriteRoutePolicy::IgnoreAllWrites),
                ..Default::default()
            },
            RegionRoute {
                region: Region {
                    id: RegionId::new(table_id, 2),
                    partition_expr: expr_json.to_string(),
                    ..Default::default()
                },
                ..Default::default()
            },
        ];

        let (partitions, _) =
            create_partition_info_from_region_routes(table_id, &region_routes).unwrap();
        assert_eq!(1, partitions.len());
        assert_eq!(RegionId::new(table_id, 2), partitions[0].id);
        assert_eq!(
            Some(partition_expr_version(Some(expr_json))),
            partitions[0].partition_expr_version
        );
    }

    #[test]
    fn test_read_partitions_include_ignore_all_writes() {
        let table_id = 1024;
        let expr_json =
            r#"{"Expr":{"lhs":{"Column":"a"},"op":"GtEq","rhs":{"Value":{"UInt32":10}}}}"#;
        let region_routes = vec![
            RegionRoute {
                region: Region {
                    id: RegionId::new(table_id, 1),
                    partition_expr: expr_json.to_string(),
                    ..Default::default()
                },
                write_route_policy: Some(WriteRoutePolicy::IgnoreAllWrites),
                ..Default::default()
            },
            RegionRoute {
                region: Region {
                    id: RegionId::new(table_id, 2),
                    partition_expr: expr_json.to_string(),
                    ..Default::default()
                },
                ..Default::default()
            },
        ];

        let (writable, read) =
            create_partition_info_from_region_routes(table_id, &region_routes).unwrap();
        assert_eq!(1, writable.len());
        assert_eq!(RegionId::new(table_id, 2), writable[0].id);

        let read = read.expect("read partitions should be available");
        assert_eq!(2, read.len());
        assert!(
            read.iter()
                .any(|part| part.id == RegionId::new(table_id, 1))
        );
        assert!(
            read.iter()
                .any(|part| part.id == RegionId::new(table_id, 2))
        );
        let read_region = read
            .iter()
            .find(|part| part.id == writable[0].id)
            .expect("writable region should also be in the read view");
        assert!(Arc::ptr_eq(
            writable[0]
                .partition_expr
                .as_ref()
                .expect("writable region should have an expression"),
            read_region
                .partition_expr
                .as_ref()
                .expect("read region should have an expression"),
        ));
    }

    #[test]
    fn test_malformed_ignore_all_writes_does_not_fail_writable_partitions() {
        let table_id = 1024;
        let expr_json =
            r#"{"Expr":{"lhs":{"Column":"a"},"op":"GtEq","rhs":{"Value":{"UInt32":10}}}}"#;
        let region_routes = vec![
            RegionRoute {
                region: Region {
                    id: RegionId::new(table_id, 1),
                    // A malformed expression on a reject-all-writes route must
                    // not break the write cache; the read view becomes unavailable.
                    partition_expr: "{not-json".to_string(),
                    ..Default::default()
                },
                write_route_policy: Some(WriteRoutePolicy::IgnoreAllWrites),
                ..Default::default()
            },
            RegionRoute {
                region: Region {
                    id: RegionId::new(table_id, 2),
                    partition_expr: expr_json.to_string(),
                    ..Default::default()
                },
                ..Default::default()
            },
        ];

        let (writable, read) =
            create_partition_info_from_region_routes(table_id, &region_routes).unwrap();
        assert_eq!(1, writable.len());
        assert_eq!(RegionId::new(table_id, 2), writable[0].id);
        assert!(read.is_none());
    }

    #[test]
    fn test_malformed_writable_route_still_fails() {
        let table_id = 1024;
        let region_routes = vec![RegionRoute {
            region: Region {
                id: RegionId::new(table_id, 1),
                partition_expr: "{not-json".to_string(),
                ..Default::default()
            },
            ..Default::default()
        }];

        assert!(create_partition_info_from_region_routes(table_id, &region_routes).is_err());
    }
}
