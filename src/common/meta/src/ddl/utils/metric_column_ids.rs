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

use api::v1::region::{RegionColumnDef, RegionRequest};
use backon::{ExponentialBuilder, Retryable};
use common_catalog::consts::METRIC_ENGINE;
use common_error::ext::{BoxedError, ErrorExt};
use common_error::status_code::StatusCode;
use common_procedure::Context;
use common_telemetry::{error, warn};
use futures::future::join_all;
use serde::{Deserialize, Serialize};
use snafu::{OptionExt, ResultExt, ensure};
use store_api::metadata::ColumnMetadata;
use store_api::metric_engine_consts::{
    ALTER_PHYSICAL_EXTENSION_KEY, is_metric_engine_internal_column,
};
use store_api::storage::consts::ReservedColumnId;
use store_api::storage::{ColumnId, RegionId, TableId};

use crate::DatanodeId;
use crate::ddl::DdlContext;
use crate::ddl::utils::region_metadata_lister::RegionMetadataLister;
use crate::ddl::utils::{
    MultipleResults, add_peer_context_if_needed, extract_column_metadatas, handle_multiple_results,
    sync_follower_regions,
};
use crate::error::{MetadataCorruptionSnafu, NoLeaderSnafu, Result};
use crate::key::table_info::TableInfoValue;
use crate::node_manager::NodeManagerRef;
use crate::peer::Peer;
use crate::poison_key::table_poison_key;
use crate::reconciliation::utils::{check_column_metadatas_consistent, next_user_column_id};
use crate::rpc::router::{RegionRoute, find_leaders};

/// Checkpointed physical column IDs for one logical DDL batch. Logical tables on
/// the same physical table share one column namespace.
#[derive(Debug, Default, Serialize, Deserialize)]
pub(crate) struct MetricColumnIds {
    ids: HashMap<String, ColumnId>,
    /// An empty list selects legacy allocation on the datanodes.
    pub(crate) leader_ids: Vec<DatanodeId>,
    /// Restoring a checkpoint cannot rule out a previously applied request.
    #[serde(skip)]
    first_dispatch: bool,
}

impl MetricColumnIds {
    /// Reuses catalog IDs and allocates each new column once across the batch.
    pub(crate) async fn prepare(
        nodes: &NodeManagerRef,
        physical: &TableInfoValue,
        routes: &[RegionRoute],
        names: Vec<&str>,
    ) -> Result<Self> {
        let table = &physical.table_info;
        let table_id = table.ident.table_id;
        check_routes(table_id, routes)?;
        let mut leaders = find_leaders(routes)
            .into_iter()
            .map(|p| p.id)
            .collect::<Vec<_>>();
        leaders.sort_unstable();
        let meta = &table.meta;
        let mut mapping = None;
        let mut next = meta.next_column_id;
        // A restarted leader can keep its ID but run an older binary. Only
        // consecutive IDs agree with legacy allocation from the physical schema.
        if leaders != physical.metric_column_id_leaders
            || meta.column_ids.len() != meta.schema.num_columns()
            || next > next_user_column_id(meta.column_ids.iter().copied())
        {
            let Some(actual) = Self::calibrate(nodes, physical, routes).await? else {
                return Ok(Self {
                    first_dispatch: true,
                    ..Default::default()
                });
            };
            next = next.max(next_user_column_id(actual.values().copied()));
            mapping = Some(actual);
        }
        let physical_id = |name: &str| match &mapping {
            Some(ids) => ids.get(name).copied(),
            None => meta
                .schema
                .column_index_by_name(name)
                .map(|i| meta.column_ids[i]),
        };
        let mut ids = HashMap::new();
        for name in names {
            if ids.contains_key(name) {
                continue;
            }
            let id = if let Some(id) = physical_id(name) {
                id
            } else {
                ensure!(
                    !ReservedColumnId::is_reserved(next),
                    MetadataCorruptionSnafu {
                        err_msg: format!("No free column IDs for table {table_id}")
                    }
                );
                let id = next;
                next += 1;
                id
            };
            ids.insert(name.to_owned(), id);
        }
        Ok(Self {
            ids,
            leader_ids: leaders,
            first_dispatch: true,
        })
    }

    /// Replaces a logical ordinal when all leaders support assigned IDs.
    pub(crate) fn assign(&self, def: &mut RegionColumnDef) -> Result<()> {
        if !self.leader_ids.is_empty() {
            def.column_id = def
                .column_def
                .as_ref()
                .and_then(|column| self.ids.get(&column.name).copied())
                .context(crate::error::MissingColumnIdsSnafu)?;
        }
        Ok(())
    }

    /// Guards the physical table only after all requests and routes are ready.
    pub(crate) async fn submit_region_requests(
        &mut self,
        ctx: &Context,
        ddl: &DdlContext,
        table_id: TableId,
        routes: &[RegionRoute],
        requests: Vec<(Peer, RegionRequest)>,
    ) -> Result<Vec<ColumnMetadata>> {
        self.check_leaders(&ddl.node_manager, table_id, routes)
            .await?;
        ctx.provider
            .try_put_poison(&table_poison_key(table_id), ctx.procedure_id)
            .await
            .context(crate::error::PutPoisonSnafu)?;
        let replies = join_all(requests.into_iter().map(|(peer, request)| async move {
            ddl.node_manager
                .datanode(&peer)
                .await
                .handle(request)
                .await
                .map_err(add_peer_context_if_needed(peer))
        }))
        .await;
        let rejected = std::mem::take(&mut self.first_dispatch)
            && replies.iter().all(|r| {
                r.as_ref().is_err_and(|e| {
                    matches!(
                        e.status_code(),
                        StatusCode::InvalidArguments | StatusCode::SchemaTypeMismatch
                    )
                })
            });
        let mut results = match handle_multiple_results(replies) {
            MultipleResults::Ok(results) => results,
            MultipleResults::AllNonRetryable(err) if rejected => {
                // Retry only the read-only check. A failed check must never
                // turn a rejected write into a retryable write.
                let check = || async {
                    let table = ddl
                        .table_metadata_manager
                        .table_info_manager()
                        .get(table_id)
                        .await?
                        .with_context(|| crate::error::TableInfoNotFoundSnafu {
                            table: table_id.to_string(),
                        })?;
                    Self::calibrate(&ddl.node_manager, &table, routes).await
                };
                let verified = check
                    .retry(ExponentialBuilder::default())
                    .when(|e| e.retry_hint().is_retryable())
                    .await;
                if let Err(e) = verified {
                    warn!(e; "Failed to verify rejected logical DDL for table {table_id}");
                    return Err(err);
                }
                return Err(BoxedError::new(err)).context(crate::error::AbortProcedureSnafu {
                    clean_poisons: true,
                });
            }
            MultipleResults::AllNonRetryable(err)
            | MultipleResults::PartialNonRetryable(err)
            | MultipleResults::AllRetryable(err)
            | MultipleResults::PartialRetryable(err) => return Err(err),
        };
        let columns = extract_column_metadatas(&mut results, ALTER_PHYSICAL_EXTENSION_KEY)?
            .unwrap_or_else(|| {
                warn!("No physical columns returned for table {table_id}");
                Vec::new()
            });
        self.validate(&columns)?;
        if let Err(e) = sync_follower_regions(ddl, table_id, &results, routes, METRIC_ENGINE).await
        {
            error!(e; "Failed to sync regions for physical table {table_id}");
        }
        Ok(columns)
    }

    /// Returns the verified physical mapping, or None for a mixed-version cluster.
    async fn calibrate(
        nodes: &NodeManagerRef,
        physical: &TableInfoValue,
        routes: &[RegionRoute],
    ) -> Result<Option<HashMap<String, ColumnId>>> {
        let table = &physical.table_info;
        let table_id = table.ident.table_id;
        // Older metric tables can have a complete but stale catalog even
        // when no poison remains. Check every leader before switching.
        let (regions, supported) = RegionMetadataLister::new(nodes.clone())
            .list_with_metric_column_id_support(table_id, routes)
            .await?;
        let mut expected = routes
            .iter()
            .map(|r| RegionId::new(table_id, r.region.id.region_number()))
            .collect::<HashSet<_>>();
        let regions = regions.into_iter().flatten().collect::<Vec<_>>();
        ensure!(
            regions.len() == routes.len()
                && regions.iter().all(|r| expected.remove(&r.region_id))
                && expected.is_empty(),
            MetadataCorruptionSnafu {
                err_msg: format!("Incomplete region metadata for physical table {table_id}")
            }
        );
        let columns = check_column_metadatas_consistent(&regions).with_context(|| {
                MetadataCorruptionSnafu {
                    err_msg: format!(
                        "Inconsistent physical regions for table {table_id}, reconcile before changing columns"
                    ),
                }
            })?;
        let actual = columns
            .into_iter()
            .map(|c| (c.column_schema.name, c.column_id))
            .collect::<HashMap<_, _>>();
        let schema = &table.meta.schema;
        ensure!(
            schema
                .column_schemas()
                .iter()
                .all(|c| actual.contains_key(&c.name))
                && actual
                    .keys()
                    .all(|n| schema.contains_column(n) || is_metric_engine_internal_column(n))
                && table
                    .name_to_ids()
                    .as_ref()
                    .is_none_or(|ids| ids.iter().all(|(name, id)| actual.get(name) == Some(id))),
            MetadataCorruptionSnafu {
                err_msg: format!(
                    "Physical table {table_id} differs from the catalog, reconcile before changing columns"
                )
            }
        );

        if !supported {
            // Old nodes assign consecutive IDs locally. They cannot honor
            // a gap reserved by a newer metasrv.
            ensure!(
                table.meta.next_column_id <= next_user_column_id(actual.values().copied()),
                MetadataCorruptionSnafu {
                    err_msg: format!(
                        "Upgrade datanodes before allocating columns for physical table {table_id}"
                    )
                }
            );
            return Ok(None);
        }
        Ok(Some(actual))
    }

    /// Rechecks capability on replay or a leader change without reallocating IDs.
    async fn check_leaders(
        &self,
        nodes: &NodeManagerRef,
        table_id: TableId,
        routes: &[RegionRoute],
    ) -> Result<()> {
        check_routes(table_id, routes)?;
        if !self.leader_ids.is_empty()
            && (!self.first_dispatch
                || routes
                    .iter()
                    .filter_map(|r| r.leader_peer.as_ref())
                    .any(|peer| self.leader_ids.binary_search(&peer.id).is_err()))
        {
            let (_, supported) = RegionMetadataLister::new(nodes.clone())
                .list_with_metric_column_id_support(table_id, routes)
                .await?;
            ensure!(
                supported,
                MetadataCorruptionSnafu {
                    err_msg: format!(
                        "Upgrade datanodes before applying assigned column IDs for table {table_id}"
                    )
                }
            );
        }
        Ok(())
    }

    fn validate(&self, columns: &[ColumnMetadata]) -> Result<()> {
        if self.leader_ids.is_empty() {
            return Ok(());
        }
        let actual = columns
            .iter()
            .map(|c| (c.column_schema.name.as_str(), c.column_id))
            .collect::<HashMap<_, _>>();
        for (name, id) in &self.ids {
            ensure!(
                actual.get(name.as_str()) == Some(id),
                MetadataCorruptionSnafu {
                    err_msg: format!(
                        "Expected physical column {name} with ID {id}, got {:?}",
                        actual.get(name.as_str())
                    )
                }
            );
        }
        Ok(())
    }
}

fn check_routes(table_id: TableId, routes: &[RegionRoute]) -> Result<()> {
    ensure!(
        !routes.is_empty() && routes.iter().all(|r| r.leader_peer.is_some()),
        NoLeaderSnafu { table_id }
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use api::region::RegionResponse;
    use api::v1::region::region_request::Body;
    use store_api::metric_engine_consts::METRIC_ASSIGNED_COLUMN_IDS_KEY;
    use tokio::sync::mpsc;

    use super::*;
    use crate::ddl::test_util::datanode_handler::DatanodeWatcher;
    use crate::ddl::test_util::region_metadata::build_region_metadata;
    use crate::key::MetadataValue;
    use crate::reconciliation::utils::build_column_metadata_from_table_info;
    use crate::rpc::router::Region;
    use crate::test_util::MockDatanodeManager;

    #[tokio::test]
    async fn test_legacy_metric_column_ids() {
        // Captured after a logical CREATE added az=3 without moving the watermark.
        let mut table = TableInfoValue::try_from_raw_value(include_bytes!(
            "../../../../../../tests/compatibility/meta/metric_column_ids/table_info.json"
        ))
        .unwrap();
        let info = &table.table_info;
        let mapping = info.name_to_ids().unwrap();
        assert_eq!(mapping["az"], 3);
        assert_eq!(info.meta.next_column_id, 3);
        assert!(table.metric_column_id_leaders.is_empty());
        let columns = build_column_metadata_from_table_info(
            info.meta.schema.column_schemas(),
            &info.meta.primary_key_indices,
            &mapping,
        )
        .unwrap();
        let routes = (0..2)
            .map(|i| RegionRoute {
                region: Region::new_test(RegionId::new(info.ident.table_id, i)),
                leader_peer: Some(Peer::empty(i as u64)),
                follower_peers: vec![],
                leader_state: None,
                leader_down_since: None,
                write_route_policy: None,
            })
            .collect::<Vec<_>>();
        let (tx, mut rx) = mpsc::channel(8);
        let nodes = |mixed: bool, conflict: bool| -> NodeManagerRef {
            let columns = columns.clone();
            let handler = DatanodeWatcher::new(tx.clone()).with_handler(move |peer, req| {
                let Some(Body::ListMetadata(list)) = req.body else {
                    unreachable!()
                };
                let mut cols = columns.clone();
                if conflict && peer.id == 1 {
                    cols.last_mut().unwrap().column_id = 8;
                }
                let region = build_region_metadata(RegionId::from_u64(list.region_ids[0]), &cols);
                let mut response =
                    RegionResponse::from_metadata(serde_json::to_vec(&[region]).unwrap());
                if !mixed || peer.id == 0 {
                    response
                        .extensions
                        .insert(METRIC_ASSIGNED_COLUMN_IDS_KEY.to_string(), vec![]);
                }
                Ok(response)
            });
            Arc::new(MockDatanodeManager::new(handler))
        };
        let names = vec!["az", "rack", "rack", "zone"];
        let plan = MetricColumnIds::prepare(&nodes(false, false), &table, &routes, names.clone())
            .await
            .unwrap();
        assert_eq!(
            plan.ids,
            HashMap::from([("az".into(), 3), ("rack".into(), 4), ("zone".into(), 5)])
        );
        assert_eq!(plan.leader_ids, vec![0, 1]);
        assert_eq!(rx.len(), 2);
        let saved: MetricColumnIds =
            serde_json::from_str(&serde_json::to_string(&plan).unwrap()).unwrap();
        assert_eq!(saved.ids, plan.ids);
        assert!(!saved.first_dispatch);
        let legacy = MetricColumnIds::prepare(&nodes(true, false), &table, &routes, names.clone())
            .await
            .unwrap();
        assert!(legacy.ids.is_empty());
        assert!(
            MetricColumnIds::prepare(&nodes(false, true), &table, &routes, names.clone())
                .await
                .is_err()
        );
        table.table_info.meta.next_column_id = 8;
        assert!(
            MetricColumnIds::prepare(&nodes(true, false), &table, &routes, names.clone())
                .await
                .is_err()
        );
        while rx.try_recv().is_ok() {}
        table.metric_column_id_leaders = plan.leader_ids;
        let plan = MetricColumnIds::prepare(&nodes(false, false), &table, &routes, names)
            .await
            .unwrap();
        assert_eq!(plan.ids["rack"], 8);
        assert_eq!(rx.len(), 2);
        // The same leader IDs can now refer to older processes.
        assert!(
            MetricColumnIds::prepare(&nodes(true, false), &table, &routes, vec!["rack"])
                .await
                .is_err()
        );
        assert!(
            saved
                .check_leaders(
                    &nodes(true, false),
                    table.table_info.ident.table_id,
                    &routes
                )
                .await
                .is_err()
        );
        while rx.try_recv().is_ok() {}
        table.table_info.meta.next_column_id = 4;
        MetricColumnIds::prepare(&nodes(false, false), &table, &routes, vec!["rack"])
            .await
            .unwrap();
        assert!(rx.is_empty());
        let mut changed = routes;
        changed[1].leader_peer = Some(Peer::empty(2));
        assert!(
            plan.check_leaders(
                &nodes(true, false),
                table.table_info.ident.table_id,
                &changed
            )
            .await
            .is_err()
        );
        changed[1].leader_peer = None;
        assert!(
            saved
                .check_leaders(
                    &nodes(false, false),
                    table.table_info.ident.table_id,
                    &changed
                )
                .await
                .is_err()
        );
    }
}
