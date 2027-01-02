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
use common_error::ext::{ErrorExt, SubmissionDisposition};
use common_error::status_code::StatusCode;
use common_procedure::Context;
use common_telemetry::{error, warn};
use futures::future::join_all;
use serde::{Deserialize, Serialize};
use snafu::{OptionExt, ResultExt, ensure};
use store_api::metadata::{ColumnMetadata, RegionMetadata};
use store_api::metric_engine_consts::ALTER_PHYSICAL_EXTENSION_KEY;
use store_api::storage::consts::ReservedColumnId;
use store_api::storage::{ColumnId, RegionId, TableId};

use crate::DatanodeId;
use crate::ddl::DdlContext;
use crate::ddl::utils::region_metadata_lister::RegionMetadataLister;
use crate::ddl::utils::{
    MultipleResults, add_peer_context_if_needed, extract_column_metadatas, handle_multiple_results,
    sync_follower_regions,
};
use crate::error::{Error, MetadataCorruptionSnafu, NoLeaderSnafu, Result};
use crate::key::table_info::TableInfoValue;
use crate::node_manager::NodeManagerRef;
use crate::peer::Peer;
use crate::poison_key::table_poison_key;
use crate::reconciliation::utils::{check_column_metadatas_consistent, next_column_id};
use crate::rpc::router::RegionRoute;

/// Checkpointed physical column IDs for one logical DDL batch. Logical tables on
/// the same physical table share one column namespace.
#[derive(Debug, Default, Serialize, Deserialize)]
pub(crate) struct MetricColumnIds {
    ids: HashMap<String, ColumnId>,
    /// Leaders observed during preparation. Recovery rechecks support after a restart.
    #[serde(skip)]
    leader_ids: HashSet<DatanodeId>,
    /// Only a live first attempt can prove a rejection left the mapping unchanged.
    #[serde(skip)]
    baseline: Option<HashMap<String, ColumnId>>,
    /// Restoring a checkpoint cannot rule out a previously applied request.
    #[serde(skip)]
    mapping_unchanged: bool,
    /// Legacy nodes cannot honor a gap in the assigned sequence.
    #[serde(skip)]
    legacy_compatible: bool,
    /// Distinguishes a live legacy batch (empty `ids`) from a restored checkpoint.
    #[serde(skip)]
    prepared: bool,
}

impl MetricColumnIds {
    /// Reuses catalog IDs and allocates each new column once across the batch.
    pub(crate) async fn prepare(
        nodes: &NodeManagerRef,
        physical: &TableInfoValue,
        routes: &[RegionRoute],
        names: Vec<&str>,
    ) -> Result<Self> {
        Self::prepare_with_calibration(nodes, physical, routes, names, false).await
    }

    /// Reconstructs column IDs when a pre-mapping checkpoint resumes after `Prepare`.
    /// Always calibrates against live leaders using the latest catalog state.
    pub(crate) async fn prepare_for_recovery(
        ddl: &DdlContext,
        table_id: TableId,
        routes: &[RegionRoute],
        names: Vec<&str>,
    ) -> Result<Self> {
        let physical = ddl
            .table_metadata_manager
            .table_info_manager()
            .get(table_id)
            .await?
            .with_context(|| crate::error::TableInfoNotFoundSnafu {
                table: format!("table id - {table_id}"),
            })?;
        Self::prepare_with_calibration(&ddl.node_manager, &physical, routes, names, true).await
    }

    async fn prepare_with_calibration(
        nodes: &NodeManagerRef,
        physical: &TableInfoValue,
        routes: &[RegionRoute],
        names: Vec<&str>,
        force_calibrate: bool,
    ) -> Result<Self> {
        let table = &physical.table_info;
        let table_id = table.ident.table_id;
        check_routes(table_id, routes)?;
        let meta = &table.meta;
        let mut mapping = None;
        let mut legacy_next = next_column_id(meta.column_ids.iter().copied());
        // A restarted leader can keep its ID but run an older binary. Only
        // consecutive IDs agree with legacy allocation from the physical schema.
        if force_calibrate
            || !physical.column_ids_verified
            || meta.column_ids.len() != meta.schema.num_columns()
            || meta.next_column_id > legacy_next
        {
            let (actual, supported) =
                Self::calibrate(nodes, physical, routes, CalibrationMode::Prepare).await?;
            if !supported {
                return Ok(Self {
                    baseline: Some(actual),
                    mapping_unchanged: true,
                    prepared: true,
                    ..Default::default()
                });
            };
            legacy_next = next_column_id(actual.values().copied());
            mapping = Some(actual);
        }
        let mut next = meta.next_column_id.max(legacy_next);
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
            baseline: mapping,
            leader_ids: routes
                .iter()
                .filter_map(|route| route.leader_peer.as_ref().map(|peer| peer.id))
                .collect(),
            legacy_compatible: meta.next_column_id <= legacy_next,
            mapping_unchanged: true,
            prepared: true,
        })
    }

    /// Legacy batches have no assigned physical column IDs.
    pub(crate) fn has_mapping(&self) -> bool {
        !self.ids.is_empty()
    }

    /// Returns whether a recovered checkpoint lacks both persisted IDs and live preparation.
    pub(crate) fn needs_prepare(&self) -> bool {
        !self.has_mapping() && !self.prepared
    }

    /// Replaces a logical ordinal with the assigned physical column ID.
    pub(crate) fn assign(&self, def: &mut RegionColumnDef) -> Result<()> {
        if self.has_mapping() {
            def.column_id = def
                .column_def
                .as_ref()
                .and_then(|column| self.ids.get(&column.name).copied())
                .context(crate::error::MissingColumnIdsSnafu)?;
        }
        Ok(())
    }

    /// Returns whether rollback must invalidate calibration because a write may have landed.
    pub(crate) fn needs_recalibration(&self) -> bool {
        !self.mapping_unchanged
    }

    /// A null entry means the region has not registered yet. Duplicate or
    /// unrelated region IDs indicate a malformed reply.
    async fn list_regions(
        nodes: &NodeManagerRef,
        table_id: TableId,
        routes: &[RegionRoute],
    ) -> Result<(Vec<RegionMetadata>, bool)> {
        let (regions, supported) = RegionMetadataLister::new(nodes.clone())
            .list_with_metric_column_id_support(table_id, routes)
            .await?;
        let mut expected = routes
            .iter()
            .map(|r| RegionId::new(table_id, r.region.id.region_number()))
            .collect::<HashSet<_>>();
        ensure!(
            regions.len() == routes.len()
                && regions
                    .iter()
                    .flatten()
                    .all(|r| expected.remove(&r.region_id)),
            MetadataCorruptionSnafu {
                err_msg: format!("Invalid region metadata for physical table {table_id}")
            }
        );
        if let Some(id) = expected.into_iter().next() {
            return Err(Error::retry_later(
                crate::error::UnexpectedSnafu {
                    err_msg: format!("Region {id} is not registered yet"),
                }
                .build(),
            ));
        }
        Ok((regions.into_iter().flatten().collect(), supported))
    }

    /// Preparation can recover columns published on every leader. Verification
    /// after rejection must instead match the pre-dispatch mapping.
    async fn calibrate(
        nodes: &NodeManagerRef,
        physical: &TableInfoValue,
        routes: &[RegionRoute],
        mode: CalibrationMode<'_>,
    ) -> Result<(HashMap<String, ColumnId>, bool)> {
        let table = &physical.table_info;
        let table_id = table.ident.table_id;
        let (regions, supported) = Self::list_regions(nodes, table_id, routes).await?;
        let columns = check_column_metadatas_consistent(&regions).with_context(|| {
            MetadataCorruptionSnafu {
                err_msg: format!(
                    "Inconsistent physical regions for table {table_id}: {}",
                    describe_mismatch(&regions)
                ),
            }
        })?;
        let actual = columns
            .into_iter()
            .map(|c| (c.column_schema.name, c.column_id))
            .collect::<HashMap<_, _>>();
        let schema = &table.meta.schema;
        let catalog = table.name_to_ids();
        ensure!(
            schema
                .column_schemas()
                .iter()
                .all(|c| actual.contains_key(&c.name))
                && match mode {
                    CalibrationMode::Prepare => true,
                    // A cache hit allocates from the catalog under the physical table lock.
                    CalibrationMode::VerifyRejection(before) => {
                        before.or(catalog.as_ref()) == Some(&actual)
                    }
                }
                && catalog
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
                table.meta.next_column_id <= next_column_id(actual.values().copied()),
                MetadataCorruptionSnafu {
                    err_msg: format!(
                        "Upgrade datanodes before allocating columns for physical table {table_id}"
                    )
                }
            );
        }
        Ok((actual, supported))
    }

    /// Rechecks gaps on every dispatch because a leader can restart on older code.
    async fn check_leader_compatibility(
        &self,
        nodes: &NodeManagerRef,
        table_id: TableId,
        routes: &[RegionRoute],
    ) -> Result<()> {
        check_routes(table_id, routes)?;
        if self.has_mapping()
            && (!self.legacy_compatible
                || !self.mapping_unchanged
                || routes
                    .iter()
                    .filter_map(|r| r.leader_peer.as_ref())
                    .any(|peer| !self.leader_ids.contains(&peer.id)))
        {
            let (regions, supported) = Self::list_regions(nodes, table_id, routes).await?;
            ensure!(
                supported
                    || regions
                        .iter()
                        .all(|region| self.legacy_allocation_matches(region)),
                MetadataCorruptionSnafu {
                    err_msg: format!(
                        "Upgrade datanodes before applying assigned column IDs for table {table_id}"
                    )
                }
            );
        }
        Ok(())
    }

    /// Assigned IDs follow the order in which legacy nodes encounter new columns.
    /// A replay can skip any prefix already installed on this region.
    fn legacy_allocation_matches(&self, region: &RegionMetadata) -> bool {
        let mut missing = Vec::new();
        for (name, id) in &self.ids {
            match region.column_by_name(name) {
                Some(column) if column.column_id != *id => return false,
                Some(_) => {}
                None => missing.push(*id),
            }
        }
        let next = next_column_id(region.column_metadatas.iter().map(|c| c.column_id));
        missing.sort_unstable();
        missing.iter().copied().eq((next..).take(missing.len()))
    }

    fn validate(&self, columns: &[ColumnMetadata]) -> Result<()> {
        if !self.has_mapping() {
            return Ok(());
        }
        let mut actual = HashMap::with_capacity(self.ids.len().min(columns.len()));
        for column in columns {
            let name = column.column_schema.name.as_str();
            if self.ids.contains_key(name) {
                actual.insert(name, column.column_id);
            }
        }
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

/// Guards the physical table only after all requests and routes are ready.
pub(crate) async fn submit_region_requests(
    column_ids: &mut MetricColumnIds,
    ctx: &Context,
    ddl: &DdlContext,
    table_id: TableId,
    routes: &[RegionRoute],
    requests: Vec<(Peer, RegionRequest)>,
) -> Result<Vec<ColumnMetadata>> {
    column_ids
        .check_leader_compatibility(&ddl.node_manager, table_id, routes)
        .await?;
    ctx.provider
        .try_put_poison(&table_poison_key(table_id), ctx.procedure_id)
        .await
        .context(crate::error::PutPoisonSnafu)?;
    let replies = join_all(requests.into_iter().map(|(peer, request)| async move {
        let result = ddl.node_manager.datanode(&peer).await.handle(request).await;
        (peer, result)
    }))
    .await;

    // Even if every request failed this time, an earlier attempt could have
    // changed a region. Only release the poison if the mapping is unchanged.
    let mut can_verify_unchanged = column_ids.mapping_unchanged;
    let mut unsubmitted_peer_ids = HashSet::new();
    let results = replies
        .into_iter()
        .map(|(peer, result)| {
            match &result {
                Err(e) if e.submission_disposition() == SubmissionDisposition::NotSubmitted => {
                    unsubmitted_peer_ids.insert(peer.id);
                }
                Err(e)
                    if matches!(
                        e.status_code(),
                        StatusCode::InvalidArguments | StatusCode::SchemaTypeMismatch
                    ) => {}
                _ => can_verify_unchanged = false,
            }
            result.map_err(add_peer_context_if_needed(peer))
        })
        .collect::<Vec<_>>();
    column_ids.mapping_unchanged &= unsubmitted_peer_ids.len() == results.len();
    let mut results = match handle_multiple_results(results) {
        MultipleResults::Ok(results) => results,
        MultipleResults::AllRetryable(err)
        | MultipleResults::AllNonRetryable(err)
        | MultipleResults::PartialNonRetryable(err)
            if can_verify_unchanged =>
        {
            let routes_to_verify = routes
                .iter()
                .filter(|route| {
                    route
                        .leader_peer
                        .as_ref()
                        .is_none_or(|p| !unsubmitted_peer_ids.contains(&p.id))
                })
                .cloned()
                .collect::<Vec<_>>();
            if routes_to_verify.is_empty() {
                return Err(err.with_clean_poisons());
            }
            // Only the reachable leaders could have applied a rejected write.
            let check = || async {
                let table = ddl
                    .table_metadata_manager
                    .table_info_manager()
                    .get(table_id)
                    .await?
                    .with_context(|| crate::error::TableInfoNotFoundSnafu {
                        table: table_id.to_string(),
                    })?;
                MetricColumnIds::calibrate(
                    &ddl.node_manager,
                    &table,
                    &routes_to_verify,
                    CalibrationMode::VerifyRejection(column_ids.baseline.as_ref()),
                )
                .await
            };
            let verified = check
                .retry(ExponentialBuilder::default())
                .when(|e| e.retry_hint().is_retryable())
                .await;
            if let Err(e) = verified {
                warn!(e; "Failed to verify rejected logical DDL for table {table_id}");
                return Err(err);
            }
            column_ids.mapping_unchanged = true;
            return Err(err.with_clean_poisons());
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
    column_ids.validate(&columns)?;
    if let Err(e) = sync_follower_regions(ddl, table_id, &results, routes, METRIC_ENGINE).await {
        error!(e; "Failed to sync regions for physical table {table_id}");
    }
    Ok(columns)
}

/// Forces recalibration after a possible partial write, even if the poison is removed manually.
pub(crate) async fn invalidate_calibration(ddl: &DdlContext, table_id: TableId) -> Result<()> {
    let manager = &ddl.table_metadata_manager;
    let Some(current) = manager.table_info_manager().get(table_id).await? else {
        return Ok(());
    };
    if !current.column_ids_verified {
        return Ok(());
    }
    let mut value = current.update(current.table_info.clone());
    value.column_ids_verified = false;
    manager.update_table_info_value(&current, None, value).await
}

enum CalibrationMode<'a> {
    Prepare,
    VerifyRejection(Option<&'a HashMap<String, ColumnId>>),
}

fn describe_mismatch(regions: &[RegionMetadata]) -> String {
    let first = &regions[0];
    for other in &regions[1..] {
        for (left, right) in [(first, other), (other, first)] {
            for column in &left.column_metadatas {
                let name = &column.column_schema.name;
                let actual = right.column_by_name(name).map(|c| c.column_id);
                if actual != Some(column.column_id) {
                    let actual = actual.map_or_else(|| "missing".to_string(), |id| id.to_string());
                    return format!(
                        "column {name} has ID {} in region {} and {actual} in region {}",
                        column.column_id, left.region_id, right.region_id
                    );
                }
            }
        }
    }
    "column definitions or primary key order differ".to_string()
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
    use crate::ddl::test_util::datanode_handler::{DatanodeWatcher, ListMetadataDatanodeHandler};
    use crate::ddl::test_util::region_metadata::build_region_metadata;
    use crate::ddl::test_util::{test_column_metadatas, test_create_physical_table_task};
    use crate::key::MetadataValue;
    use crate::reconciliation::utils::build_column_metadata_from_table_info;
    use crate::rpc::router::Region;
    use crate::test_util::MockDatanodeManager;

    #[test]
    fn test_validate_batch_column_ids() {
        let batch = MetricColumnIds {
            ids: HashMap::from([("rack".into(), 2)]),
            ..Default::default()
        };
        let columns = test_column_metadatas(&["rack", "az"]);
        batch.validate(&columns).unwrap();
        for tags in [vec!["az"], vec!["az", "rack"]] {
            let err = batch.validate(&test_column_metadatas(&tags)).unwrap_err();
            assert!(matches!(err, Error::MetadataCorruption { .. }));
        }
    }

    #[tokio::test]
    async fn test_rejection_requires_unchanged_mapping() {
        let table = TableInfoValue::new(test_create_physical_table_task("phy").table_info);
        let id = RegionId::new(table.table_info.ident.table_id, 0);
        let routes = [RegionRoute {
            region: Region::new_test(id),
            leader_peer: Some(Peer::empty(0)),
            ..Default::default()
        }];
        let region = build_region_metadata(id, &test_column_metadatas(&["rack"]));
        let nodes: NodeManagerRef = Arc::new(MockDatanodeManager::new(
            ListMetadataDatanodeHandler::new(HashMap::from([(id, Some(region))])),
        ));
        let plan = MetricColumnIds::prepare(&nodes, &table, &routes, vec!["rack"])
            .await
            .unwrap();
        MetricColumnIds::calibrate(
            &nodes,
            &table,
            &routes,
            CalibrationMode::VerifyRejection(plan.baseline.as_ref()),
        )
        .await
        .unwrap();
        assert!(matches!(
            MetricColumnIds::calibrate(
                &nodes,
                &table,
                &routes,
                CalibrationMode::VerifyRejection(None)
            )
            .await,
            Err(Error::MetadataCorruption { .. })
        ));
    }

    #[tokio::test]
    async fn test_legacy_metric_column_ids() {
        // Captured after a logical CREATE added az=3 without moving the watermark.
        let mut table = TableInfoValue::try_from_raw_value(include_bytes!(
            "../../../../../../tests/compatibility/meta/metric_column_ids/table_info.json"
        ))
        .unwrap();
        let info = &table.table_info;
        let table_id = info.ident.table_id;
        let mapping = info.name_to_ids().unwrap();
        assert_eq!(mapping["az"], 3);
        assert_eq!(info.meta.next_column_id, 3);
        assert!(!table.column_ids_verified);
        let columns = build_column_metadata_from_table_info(
            info.meta.schema.column_schemas(),
            &info.meta.primary_key_indices,
            &mapping,
        )
        .unwrap();
        let routes = (0..2)
            .map(|i| RegionRoute {
                region: Region::new_test(RegionId::new(table_id, i)),
                leader_peer: Some(Peer::empty(i as u64)),
                ..Default::default()
            })
            .collect::<Vec<_>>();
        let missing: NodeManagerRef = Arc::new(MockDatanodeManager::new(
            ListMetadataDatanodeHandler::new(HashMap::new()),
        ));
        let err = MetricColumnIds::prepare(&missing, &table, &routes, vec!["rack"])
            .await
            .unwrap_err();
        assert!(err.retry_hint().is_retryable());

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
        assert!(plan.has_mapping());
        assert_eq!(rx.len(), 2);
        let saved: MetricColumnIds =
            serde_json::from_str(&serde_json::to_string(&plan).unwrap()).unwrap();
        assert_eq!(saved.ids, plan.ids);
        assert!(saved.has_mapping());
        assert!(saved.leader_ids.is_empty());
        assert!(!saved.mapping_unchanged);
        let legacy = MetricColumnIds::prepare(&nodes(true, false), &table, &routes, names.clone())
            .await
            .unwrap();
        assert!(!legacy.has_mapping());
        let err = MetricColumnIds::prepare(&nodes(false, true), &table, &routes, names.clone())
            .await
            .unwrap_err();
        let message = err.to_string();
        let column = columns.last().unwrap();
        for detail in [
            column.column_schema.name.clone(),
            format!("{} in region {}", column.column_id, routes[0].region.id),
            format!("8 in region {}", routes[1].region.id),
        ] {
            assert!(message.contains(&detail), "{message}");
        }
        table.table_info.meta.next_column_id = 8;
        assert!(
            MetricColumnIds::prepare(&nodes(true, false), &table, &routes, names.clone())
                .await
                .is_err()
        );
        while rx.try_recv().is_ok() {}
        table.column_ids_verified = true;
        let plan = MetricColumnIds::prepare(&nodes(false, false), &table, &routes, names.clone())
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
        saved
            .check_leader_compatibility(&nodes(true, false), table_id, &routes)
            .await
            .unwrap();
        // A leader can restart on an older version after preparation, even
        // before the first request reaches a datanode.
        while rx.try_recv().is_ok() {}
        let gap: MetricColumnIds =
            serde_json::from_str(&serde_json::to_string(&plan).unwrap()).unwrap();
        for pending in [&plan, &gap] {
            let err = pending
                .check_leader_compatibility(&nodes(true, false), table_id, &routes)
                .await
                .unwrap_err();
            assert!(matches!(err, Error::MetadataCorruption { .. }));
        }
        while rx.try_recv().is_ok() {}
        table.table_info.meta.next_column_id = 4;
        let consecutive =
            MetricColumnIds::prepare(&nodes(false, false), &table, &routes, vec!["rack"])
                .await
                .unwrap();
        consecutive
            .check_leader_compatibility(&nodes(false, false), table_id, &routes)
            .await
            .unwrap();
        assert!(rx.is_empty());
        let mut changed = routes;
        changed[1].leader_peer = Some(Peer::empty(2));
        consecutive
            .check_leader_compatibility(&nodes(false, false), table_id, &changed)
            .await
            .unwrap();
        assert_eq!(rx.len(), 2);
        // A new batch on a migrated region reuses the verified catalog mapping.
        while rx.try_recv().is_ok() {}
        let migrated = MetricColumnIds::prepare(&nodes(true, false), &table, &changed, names)
            .await
            .unwrap();
        migrated
            .check_leader_compatibility(&nodes(true, false), table_id, &changed)
            .await
            .unwrap();
        assert!(rx.is_empty());
        assert_eq!(migrated.ids, saved.ids);
        changed[1].leader_peer = None;
        assert!(
            saved
                .check_leader_compatibility(&nodes(false, false), table_id, &changed)
                .await
                .is_err()
        );
    }
}
