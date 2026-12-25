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

mod metric;

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use api::v1::region::{
    BulkInsertRequest, DeleteRequest, DeleteRequests, InsertRequest, InsertRequests, RegionRequest,
    bulk_insert_request, region_request::Body,
};
use api::v1::{ArrowIpc, PartitionExprVersion, Rows, SemanticType};
use common_error::ext::BoxedError;
use common_grpc::flight::{self, FlightDecoder};
use datatypes::arrow::array::{Array, BinaryArray, StringBuilder, UInt32Builder, UInt64Builder};
use datatypes::arrow::compute;
use datatypes::arrow::datatypes::{DataType, Field, Schema};
use datatypes::arrow::record_batch::RecordBatch;
use mito_codec::row_converter::sparse::{
    SparseOffsetsCache, SparsePrimaryKeyCodec, SparsePrimaryKeyView,
};
use partition::manager::PartitionRuleManager;
use partition::multi_dim::MultiDimPartitionRule;
use partition::partition::{PartitionEvalContext, RegionMask};
use partition::{PartitionRule, PartitionRuleRef};
use snafu::{OptionExt, ResultExt, ensure};
use store_api::metric_engine_consts;
use store_api::storage::consts;
use store_api::storage::{ColumnId, RegionId, RegionNumber, TableId};
use table::metadata::TableInfo;

use crate::error::{self, Result, SplitDeleteSnafu, SplitInsertSnafu};
use crate::write_dispatcher::EntryNotification;
use crate::write_request::{self, WriteAttribution};

/// Sparse keys deferred so metering and Flow admission see the original logical rows.
#[derive(Clone, Default)]
pub(crate) struct PendingKeys(Vec<(usize, Vec<Vec<u8>>)>);

impl PendingKeys {
    /// Replaces tags in place using the request indices recorded during partitioning.
    pub(crate) fn apply(self, requests: &mut InsertRequests) {
        for (index, keys) in self.0 {
            if let Some(rows) = &mut requests.requests[index].rows {
                metric::apply_keys(rows, keys);
            }
        }
    }
}

/// Marker follow-up of one write entry; `None` when the entry needs no notification.
type EntryNotificationRef = Option<Arc<dyn EntryNotification>>;

/// A rebuilt single-entry write with its attribution.
type RebuiltAttributedWrite = (RegionRequest, WriteAttribution, EntryNotificationRef);

/// A rebuilt single-entry tracked write with its row ownership.
type RebuiltTrackedWrite = (RegionRequest, Option<Vec<usize>>, EntryNotificationRef);

/// A rebuilt single-entry request.
type RebuiltWrite = (RegionRequest, EntryNotificationRef);

/// A rebuilt single-entry bulk body with its attribution.
type RebuiltBulkWrite = (Body, WriteAttribution, EntryNotificationRef);

/// Loads table routing rules and converts rows to region write requests.
pub struct Partitioner<'a> {
    partition_manager: &'a PartitionRuleManager,
}

#[derive(Clone, Debug)]
enum SparsePartitionColumnKind {
    TableId,
    Tsid,
    StringTag(ColumnId),
    UnresolvedTag,
}

#[derive(Clone, Debug)]
struct SparsePartitionColumn {
    name: String,
    kind: SparsePartitionColumnKind,
}

/// A single snapshot of a table's partition rule and expression versions.
pub(crate) struct TablePartitioner {
    metric: Option<metric::MetricEncoder>,
    table_id: TableId,
    rule: PartitionRuleRef,
    versions: HashMap<RegionNumber, Option<PartitionExprVersion>>,
    sparse_partition_columns: Vec<SparsePartitionColumn>,
    /// Partition columns that declare a default constraint.
    partition_defaults: Vec<(datatypes::schema::ColumnSchema, SemanticType)>,
}

impl<'a> Partitioner<'a> {
    /// Creates a partitioner backed by the shared routing caches.
    pub fn new(partition_manager: &'a PartitionRuleManager) -> Self {
        Self { partition_manager }
    }

    /// Retains logical rows for metering and Flow until dispatch.
    pub(crate) async fn append_inserts(
        &self,
        table_info: &TableInfo,
        rows: Rows,
        skip_wal: bool,
        target: &mut crate::insert::InstantAndNormalInsertRequests,
        instant: bool,
    ) -> Result<()> {
        let partitioner = TablePartitioner::try_new(self.partition_manager, table_info)
            .await
            .context(SplitInsertSnafu)?;
        partitioner.append_metered_rows(rows, skip_wal, target, instant)
    }

    /// Routes delete rows using the current table partitions.
    pub async fn partition_delete_requests(
        &self,
        table_info: &TableInfo,
        rows: Rows,
    ) -> Result<Vec<DeleteRequest>> {
        TablePartitioner::try_new(self.partition_manager, table_info)
            .await
            .context(SplitDeleteSnafu)?
            .partition_delete_requests(rows)
    }
}

impl TablePartitioner {
    /// Rebuilds a write request after a route refresh while preserving row
    /// ownership when the attribution is tracked.
    ///
    /// Untracked requests rebuild with untracked attribution. Tracked row
    /// writes carry their single owner onto each rebuilt request, and tracked
    /// bulk inserts select payload and attribution with the same masks. A
    /// tracked attribution whose row count does not match the request, or a
    /// tracked row attribution that cannot be rebuilt without loss (for
    /// example, one with multiple owners), returns an error.
    pub(crate) fn rebuild_attributed_write_with_notification(
        &self,
        request: RegionRequest,
        table_info: &TableInfo,
        attribution: WriteAttribution,
        notification: Option<&Arc<dyn EntryNotification>>,
    ) -> Result<Vec<RebuiltAttributedWrite>> {
        if !attribution.is_tracked() {
            return Ok(self
                .rebuild_write_requests_with_notification(request, table_info, notification)?
                .into_iter()
                .map(|(request, notification)| (request, WriteAttribution::default(), notification))
                .collect());
        }
        let attribution_rows = attribution
            .try_row_count()
            .map_err(BoxedError::new)
            .context(error::ExternalSnafu)?;
        let request_rows = write_request::write_row_count(&request);
        ensure!(
            attribution_rows == request_rows,
            error::UnexpectedSnafu {
                violated: format!(
                    "Write attribution row count {attribution_rows} does not match original request row count {request_rows}"
                ),
            }
        );
        let RegionRequest { header, body } = request;
        if let Some(Body::BulkInsert(bulk)) = body {
            return Ok(self
                .rebuild_bulk_insert_request(bulk, table_info, attribution, notification)?
                .into_iter()
                .map(|(body, attribution, notification)| {
                    (
                        RegionRequest {
                            header: header.clone(),
                            body: Some(body),
                        },
                        attribution,
                        notification,
                    )
                })
                .collect());
        }
        self.rebuild_write_requests_with_notification(
            RegionRequest { header, body },
            table_info,
            notification,
        )?
        .into_iter()
        .map(|(request, notification)| {
            let request_rows = write_request::write_row_count(&request);
            let attribution = attribution
                .for_rows(request_rows)
                .map_err(BoxedError::new)
                .context(error::ExternalSnafu)?;
            Ok((request, attribution, notification))
        })
        .collect()
    }

    /// Routes a bulk insert together with its row ownership.
    ///
    /// For tracked attribution, each returned request's Arrow payload and its
    /// attribution are selected with the same partition mask, so their row
    /// counts stay equal. Untracked attribution uses ordinary bulk partitioning
    /// and returns `WriteAttribution::default()` for each request.
    pub(crate) fn partition_attributed_bulk_requests(
        &self,
        batch: RecordBatch,
        skip_wal: bool,
        attribution: WriteAttribution,
    ) -> Result<Vec<(BulkInsertRequest, WriteAttribution)>> {
        if !attribution.is_tracked() {
            return Ok(self
                .partition_bulk_insert_requests(batch, None, skip_wal)?
                .into_iter()
                .map(|request| (request, WriteAttribution::default()))
                .collect());
        }
        let attribution_rows = attribution
            .try_row_count()
            .map_err(BoxedError::new)
            .context(error::ExternalSnafu)?;
        ensure!(
            attribution_rows == batch.num_rows(),
            error::UnexpectedSnafu {
                violated: format!(
                    "Write attribution row count {attribution_rows} does not match bulk insert row count {}",
                    batch.num_rows()
                ),
            }
        );
        let (encoded, masks) = self.prepare_bulk(&batch)?;
        self.build_attributed_bulk_requests(
            encoded.unwrap_or(batch),
            masks,
            None,
            skip_wal,
            attribution,
        )
    }

    fn build_attributed_bulk_requests(
        &self,
        batch: RecordBatch,
        masks: HashMap<RegionNumber, RegionMask>,
        original_ipc: Option<ArrowIpc>,
        skip_wal: bool,
        attribution: WriteAttribution,
    ) -> Result<Vec<(BulkInsertRequest, WriteAttribution)>> {
        let mut by_region = masks
            .iter()
            .filter(|(_, mask)| !mask.select_none())
            .map(|(region, mask)| {
                Ok((
                    *region,
                    attribution
                        .filter(mask)
                        .map_err(BoxedError::new)
                        .context(error::ExternalSnafu)?,
                ))
            })
            .collect::<Result<HashMap<_, _>>>()?;
        self.build_bulk_insert_requests(batch, masks, original_ipc, skip_wal)?
            .into_iter()
            .map(|request| {
                let attribution = by_region
                    .remove(&RegionId::from_u64(request.region_id).region_number())
                    .context(error::UnexpectedSnafu {
                        violated: "Missing write ownership after partitioning",
                    })?;
                Ok((request, attribution))
            })
            .collect()
    }

    /// Keeps process-local row ownership aligned when a failed write is repartitioned.
    /// Test-only view of [`Self::rebuild_tracked_write_requests_with_notification`]
    /// without a Flow follow-up.
    #[cfg(test)]
    pub(crate) fn rebuild_tracked_write_requests(
        &self,
        request: RegionRequest,
        table_info: &TableInfo,
        owners: Option<Vec<usize>>,
    ) -> Result<Vec<(RegionRequest, Option<Vec<usize>>)>> {
        self.rebuild_tracked_write_requests_with_notification(request, table_info, owners, None)
            .map(|requests| {
                requests
                    .into_iter()
                    .map(|(request, owners, _)| (request, owners))
                    .collect()
            })
    }

    pub(crate) fn rebuild_tracked_write_requests_with_notification(
        &self,
        request: RegionRequest,
        table_info: &TableInfo,
        owners: Option<Vec<usize>>,
        notification: Option<&Arc<dyn EntryNotification>>,
    ) -> Result<Vec<RebuiltTrackedWrite>> {
        let Some(owners) = owners else {
            return Ok(self
                .rebuild_write_requests_with_notification(request, table_info, notification)?
                .into_iter()
                .map(|(request, notification)| (request, None, notification))
                .collect());
        };
        let RegionRequest { header, body } = request;
        if let Some(Body::BulkInsert(bulk)) = body {
            let region_id = RegionId::from_u64(bulk.region_id);
            if self.is_partition_expr_unchanged(region_id, bulk.partition_expr_version) {
                return Ok(vec![(
                    RegionRequest {
                        header,
                        body: Some(Body::BulkInsert(bulk)),
                    },
                    Some(owners),
                    notification.cloned(),
                )]);
            }
            let bulk_insert_request::Body::ArrowIpc(ipc) =
                bulk.body.context(error::UnexpectedSnafu {
                    violated: "Cannot rebuild a bulk insert without Arrow IPC data",
                })?;
            let batch = FlightDecoder::try_from_schema_bytes(&ipc.schema)
                .and_then(|mut decoder| {
                    decoder.try_decode_record_batch(&ipc.data_header, &ipc.payload)
                })
                .map_err(BoxedError::new)
                .context(error::ExternalSnafu)?;
            let masks = self.retry_masks(&batch, table_info)?;
            let notifications =
                notification.and_then(|notification| notification.rebuild_bulk(&batch, &masks));
            return self
                .build_tracked_bulk_insert_requests(batch, masks, owners, Some(ipc), bulk.skip_wal)
                .map(|requests| {
                    requests
                        .into_iter()
                        .map(|(request, owners)| {
                            let notification = notifications.as_ref().and_then(|notifications| {
                                notifications
                                    .get(&RegionId::from_u64(request.region_id).region_number())
                                    .cloned()
                            });
                            (
                                RegionRequest {
                                    header: header.clone(),
                                    body: Some(Body::BulkInsert(request)),
                                },
                                Some(owners),
                                notification,
                            )
                        })
                        .collect()
                });
        }
        let owner = owners.first().copied().context(error::UnexpectedSnafu {
            violated: "Missing row ownership",
        })?;
        ensure!(
            owners.iter().all(|value| *value == owner),
            error::UnexpectedSnafu {
                violated: "Mixed row ownership requires Arrow batching"
            }
        );
        self.rebuild_write_requests_with_notification(
            RegionRequest { header, body },
            table_info,
            notification,
        )?
        .into_iter()
        .map(|(request, notification)| {
            let count = match &request.body {
                Some(Body::Inserts(inserts)) => inserts
                    .requests
                    .iter()
                    .filter_map(|r| r.rows.as_ref())
                    .map(|r| r.rows.len())
                    .sum(),
                _ => {
                    return error::UnexpectedSnafu {
                        violated: "Unsupported tracked write",
                    }
                    .fail();
                }
            };
            Ok((request, Some(vec![owner; count]), notification))
        })
        .collect()
    }

    pub(crate) fn partition_tracked_bulk_insert_requests(
        &self,
        batch: RecordBatch,
        owners: Vec<usize>,
        skip_wal: bool,
    ) -> Result<Vec<(BulkInsertRequest, Vec<usize>)>> {
        let (encoded, masks) = self.prepare_bulk(&batch)?;
        self.build_tracked_bulk_insert_requests(
            encoded.unwrap_or(batch),
            masks,
            owners,
            None,
            skip_wal,
        )
    }

    /// Builds tracked bulk requests from the `masks` returned by
    /// [`Self::bulk_insert_masks`] for this `batch`, so one split serves both.
    pub(crate) fn build_tracked_bulk_insert_requests(
        &self,
        batch: RecordBatch,
        masks: HashMap<RegionNumber, RegionMask>,
        owners: Vec<usize>,
        original_ipc: Option<ArrowIpc>,
        skip_wal: bool,
    ) -> Result<Vec<(BulkInsertRequest, Vec<usize>)>> {
        ensure!(
            owners.len() == batch.num_rows(),
            error::UnexpectedSnafu {
                violated: "Write ownership does not match row count"
            }
        );
        let mut selected = HashMap::new();
        for (region, mask) in &masks {
            let mut selected_owners = Vec::with_capacity(mask.selected_rows());
            selected_owners.extend(
                mask.array()
                    .values()
                    .set_indices()
                    .map(|index| owners[index]),
            );
            selected.insert(
                RegionId::new(self.table_id, *region).as_u64(),
                selected_owners,
            );
        }
        self.build_bulk_insert_requests(batch, masks, original_ipc, skip_wal)?
            .into_iter()
            .map(|request| {
                let owners =
                    selected
                        .remove(&request.region_id)
                        .context(error::UnexpectedSnafu {
                            violated: "Missing partition ownership",
                        })?;
                Ok((request, owners))
            })
            .collect()
    }

    /// Reads a table's partition rule and expression versions into one routing snapshot.
    pub async fn try_new(
        partition_manager: &PartitionRuleManager,
        table_info: &TableInfo,
    ) -> partition::error::Result<Self> {
        let (rule, versions, key) = partition_manager.find_write_rule(table_info).await?;
        let metric = key
            .as_ref()
            .and_then(|key| metric::MetricEncoder::new(table_info, key));
        let sparse_partition_columns = match &key {
            Some(key) => metric::routing_columns(table_info, key, rule.partition_columns()),
            None => resolve_sparse_partition_columns(rule.as_ref(), table_info),
        };
        let partition_defaults = resolve_partition_defaults(rule.as_ref(), table_info);
        Ok(Self {
            metric,
            table_id: table_info.table_id(),
            rule,
            sparse_partition_columns,
            partition_defaults,
            versions: versions
                .into_iter()
                .map(|(region, version)| {
                    (region, version.map(|value| PartitionExprVersion { value }))
                })
                .collect(),
        })
    }

    /// Test-only view of [`Self::rebuild_write_requests_with_notification`] without a
    /// Flow follow-up.
    #[cfg(test)]
    pub(crate) fn rebuild_write_requests(
        &self,
        request: RegionRequest,
        table_info: &TableInfo,
    ) -> Result<Vec<RegionRequest>> {
        self.rebuild_write_requests_with_notification(request, table_info, None)
            .map(|requests| requests.into_iter().map(|(request, _)| request).collect())
    }

    /// Rebuilds write requests using this partition snapshot after a route refresh.
    ///
    /// Takes ownership so row payloads can move into their new regions. Requests whose
    /// region and partition version still match retain their original payloads.
    /// The table metadata comes from the same refresh that created this partitioner.
    fn rebuild_write_requests_with_notification(
        &self,
        request: RegionRequest,
        table_info: &TableInfo,
        notification: Option<&Arc<dyn EntryNotification>>,
    ) -> Result<Vec<RebuiltWrite>> {
        let RegionRequest { header, body } = request;
        let bodies = match body.context(error::UnexpectedSnafu {
            violated: "Cannot rebuild a request without a body",
        })? {
            Body::Inserts(inserts) => self
                .rebuild_insert_requests(inserts)?
                .into_iter()
                .map(|body| {
                    let notification = notification
                        .and_then(|notification| notification.rebuild(&body, table_info));
                    (body, notification)
                })
                .collect::<Vec<_>>(),
            Body::Deletes(deletes) => self
                .rebuild_delete_requests(deletes)?
                .into_iter()
                .map(|body| {
                    let notification = notification
                        .and_then(|notification| notification.rebuild(&body, table_info));
                    (body, notification)
                })
                .collect(),
            Body::BulkInsert(bulk) => self
                .rebuild_bulk_insert_request(
                    bulk,
                    table_info,
                    WriteAttribution::default(),
                    notification,
                )?
                .into_iter()
                .map(|(body, _, notification)| (body, notification))
                .collect(),
            _ => {
                return error::UnexpectedSnafu {
                    violated: "Only writes can be rebuilt",
                }
                .fail();
            }
        };
        Ok(bodies
            .into_iter()
            .map(|(body, notification)| {
                (
                    RegionRequest {
                        header: header.clone(),
                        body: Some(body),
                    },
                    notification,
                )
            })
            .collect())
    }

    /// Moves insert rows into requests for this snapshot's destination regions.
    #[cfg(test)]
    fn partition_insert_requests(&self, rows: Rows, skip_wal: bool) -> Result<Vec<InsertRequest>> {
        let mut out = InsertRequests::default();
        let groups = self.split_metric_rows(rows, false, metric::RowOperation::Insert)?;
        self.append_groups(groups, skip_wal, &mut out, None);
        Ok(out.requests)
    }

    fn append_metered_rows(
        &self,
        rows: Rows,
        skip_wal: bool,
        target: &mut crate::insert::InstantAndNormalInsertRequests,
        instant: bool,
    ) -> Result<()> {
        let (output, pending, operation) = if instant {
            (
                &mut target.instant_requests,
                None,
                metric::RowOperation::Instant,
            )
        } else {
            (
                &mut target.normal_requests,
                Some(&mut target.pending_keys),
                metric::RowOperation::Insert,
            )
        };
        let groups = self.split_metric_rows(rows, false, operation)?;
        self.append_groups(groups, skip_wal, output, pending);
        Ok(())
    }

    fn append_groups(
        &self,
        groups: Vec<metric::RowGroup>,
        skip_wal: bool,
        output: &mut InsertRequests,
        mut pending: Option<&mut PendingKeys>,
    ) {
        for (region, mut rows, keys) in groups {
            if !keys.is_empty() {
                if let Some(pending) = &mut pending {
                    pending.0.push((output.requests.len(), keys));
                } else {
                    metric::apply_keys(&mut rows, keys);
                }
            }
            output.requests.push(InsertRequest {
                region_id: RegionId::new(self.table_id, region).as_u64(),
                rows: Some(rows),
                partition_expr_version: self.version(region),
                skip_wal,
            });
        }
    }

    /// Moves delete rows into requests for this snapshot's destination regions.
    pub fn partition_delete_requests(&self, rows: Rows) -> Result<Vec<DeleteRequest>> {
        self.route_deletes(rows, false)
    }

    fn route_deletes(&self, rows: Rows, retry: bool) -> Result<Vec<DeleteRequest>> {
        Ok(self
            .split_metric_rows(rows, retry, metric::RowOperation::Delete)?
            .into_iter()
            .map(|(region, mut rows, keys)| {
                metric::apply_keys(&mut rows, keys);
                DeleteRequest {
                    region_id: RegionId::new(self.table_id, region).as_u64(),
                    rows: Some(rows),
                    partition_expr_version: self.version(region),
                }
            })
            .collect())
    }

    /// Splits an Arrow batch, reusing the original IPC when one region selects all rows.
    pub fn partition_bulk_insert_requests(
        &self,
        batch: RecordBatch,
        original_ipc: Option<ArrowIpc>,
        skip_wal: bool,
    ) -> Result<Vec<BulkInsertRequest>> {
        let (encoded, masks) = self.prepare_bulk(&batch)?;
        match encoded {
            Some(encoded) => self.build_bulk_insert_requests(encoded, masks, None, skip_wal),
            None => self.build_bulk_insert_requests(batch, masks, original_ipc, skip_wal),
        }
    }

    /// Masks selecting each destination region's rows, as used for bulk inserts.
    ///
    /// Callers that need per-region data besides the request payload (a Flow
    /// dirty-window notification) use the exact mask storage rows are split by.
    pub(crate) fn bulk_insert_masks(
        &self,
        batch: &RecordBatch,
    ) -> Result<HashMap<RegionNumber, RegionMask>> {
        self.split_bulk_batch(batch)
    }

    fn split_bulk_batch(&self, batch: &RecordBatch) -> Result<HashMap<RegionNumber, RegionMask>> {
        let routing = restore_partition_tags_for_columns(batch, &self.sparse_partition_columns)?;
        self.rule
            .split_record_batch(routing.as_ref().unwrap_or(batch))
            .context(SplitInsertSnafu)
    }

    /// Builds bulk requests from the `masks` returned by [`Self::bulk_insert_masks`]
    /// for this `batch`, so one split serves both.
    pub(crate) fn build_bulk_insert_requests(
        &self,
        batch: RecordBatch,
        masks: HashMap<RegionNumber, RegionMask>,
        mut original_ipc: Option<ArrowIpc>,
        skip_wal: bool,
    ) -> Result<Vec<BulkInsertRequest>> {
        let mut requests = Vec::with_capacity(masks.len());
        for (region, mask) in masks {
            if mask.select_none() {
                continue;
            }
            let original = if mask.select_all() {
                original_ipc.take()
            } else {
                None
            };
            let ipc = if let Some(ipc) = original {
                ipc
            } else {
                let selected = if mask.select_all() {
                    batch.clone()
                } else {
                    compute::filter_record_batch(&batch, mask.array())
                        .context(error::ComputeArrowSnafu)?
                };
                let (schema, data_header, payload) = flight::record_batch_to_ipc(selected)
                    .map_err(BoxedError::new)
                    .context(error::ExternalSnafu)?;
                ArrowIpc {
                    schema,
                    data_header,
                    payload,
                }
            };
            requests.push(BulkInsertRequest {
                region_id: RegionId::new(self.table_id, region).as_u64(),
                partition_expr_version: self.version(region),
                // The destination datanode validates against its current schema.
                aligned_schema_version: None,
                skip_wal,
                body: Some(bulk_insert_request::Body::ArrowIpc(ipc)),
            });
        }
        Ok(requests)
    }

    fn rebuild_insert_requests(&self, inserts: InsertRequests) -> Result<Vec<Body>> {
        let mut bodies = Vec::new();
        for insert in inserts.requests {
            let region_id = RegionId::from_u64(insert.region_id);
            if self.is_partition_expr_unchanged(region_id, insert.partition_expr_version) {
                bodies.push(Body::Inserts(InsertRequests {
                    requests: vec![insert],
                }));
                continue;
            }
            let rows = insert.rows.context(error::UnexpectedSnafu {
                violated: "Cannot rebuild an insert without rows",
            })?;
            let mut output = InsertRequests::default();
            let groups = self.split_metric_rows(rows, true, metric::RowOperation::Insert)?;
            self.append_groups(groups, insert.skip_wal, &mut output, None);
            for request in output.requests {
                bodies.push(Body::Inserts(InsertRequests {
                    requests: vec![request],
                }));
            }
        }
        Ok(bodies)
    }

    fn rebuild_delete_requests(&self, deletes: DeleteRequests) -> Result<Vec<Body>> {
        let mut bodies = Vec::new();
        for delete in deletes.requests {
            let region_id = RegionId::from_u64(delete.region_id);
            if self.is_partition_expr_unchanged(region_id, delete.partition_expr_version) {
                bodies.push(Body::Deletes(DeleteRequests {
                    requests: vec![delete],
                }));
                continue;
            }
            let rows = delete.rows.context(error::UnexpectedSnafu {
                violated: "Cannot rebuild a delete without rows",
            })?;
            for request in self.route_deletes(rows, true)? {
                bodies.push(Body::Deletes(DeleteRequests {
                    requests: vec![request],
                }));
            }
        }
        Ok(bodies)
    }

    fn rebuild_bulk_insert_request(
        &self,
        bulk: BulkInsertRequest,
        table_info: &TableInfo,
        attribution: WriteAttribution,
        notification: Option<&Arc<dyn EntryNotification>>,
    ) -> Result<Vec<RebuiltBulkWrite>> {
        let region_id = RegionId::from_u64(bulk.region_id);
        if self.is_partition_expr_unchanged(region_id, bulk.partition_expr_version) {
            return Ok(vec![(
                Body::BulkInsert(bulk),
                attribution,
                notification.cloned(),
            )]);
        }
        let bulk_insert_request::Body::ArrowIpc(ipc) =
            bulk.body.context(error::UnexpectedSnafu {
                violated: "Cannot rebuild a bulk insert without Arrow IPC data",
            })?;
        let batch = FlightDecoder::try_from_schema_bytes(&ipc.schema)
            .and_then(|mut decoder| decoder.try_decode_record_batch(&ipc.data_header, &ipc.payload))
            .map_err(BoxedError::new)
            .context(error::ExternalSnafu)?;
        let masks = self.retry_masks(&batch, table_info)?;
        let notifications =
            notification.and_then(|notification| notification.rebuild_bulk(&batch, &masks));
        let writes = if attribution.is_tracked() {
            self.build_attributed_bulk_requests(
                batch,
                masks,
                Some(ipc),
                bulk.skip_wal,
                attribution,
            )?
        } else {
            self.build_bulk_insert_requests(batch, masks, Some(ipc), bulk.skip_wal)?
                .into_iter()
                .map(|request| (request, WriteAttribution::default()))
                .collect()
        };
        Ok(writes
            .into_iter()
            .map(|(request, attribution)| {
                let notification = notifications.as_ref().and_then(|notifications| {
                    notifications
                        .get(&RegionId::from_u64(request.region_id).region_number())
                        .cloned()
                });
                (Body::BulkInsert(request), attribution, notification)
            })
            .collect())
    }

    /// Restores omitted sparse/physical-table tags for routing without changing the write payload.
    fn restore_partition_tags(
        &self,
        batch: &RecordBatch,
        table_info: &TableInfo,
    ) -> Result<Option<RecordBatch>> {
        let columns = resolve_sparse_partition_columns(self.rule.as_ref(), table_info);
        restore_partition_tags_for_columns(batch, &columns)
    }

    /// Whether the request's region still exists with the same partition expression version.
    ///
    /// A leader change leaves the partition unchanged, so the original payload can be
    /// sent to the new peer. A removed region or changed partition expression version
    /// requires rebuilding the request using this snapshot's partition rule.
    fn is_partition_expr_unchanged(
        &self,
        region_id: RegionId,
        version: Option<PartitionExprVersion>,
    ) -> bool {
        region_id.table_id() == self.table_id
            && self.versions.get(&region_id.region_number()) == Some(&version)
    }

    pub(crate) fn version(&self, region: RegionNumber) -> Option<PartitionExprVersion> {
        self.versions.get(&region).copied().flatten()
    }

    /// Appends omitted partition columns that declare a default, so rows are routed by
    /// the value the datanode would otherwise fill in after routing them as `NULL`.
    /// Impure defaults are evaluated here once; the later impure-default filler and the
    /// datanode keep the value because the column is now present.
    fn fill_partition_defaults(&self, rows: &mut Rows, skip_tags: bool) -> Result<()> {
        for (column, semantic_type) in &self.partition_defaults {
            // A refreshed rule can reference a previously omitted tag. Adding it
            // on retry would change the series identity of a raw logical row.
            if skip_tags && *semantic_type == SemanticType::Tag {
                continue;
            }
            if rows.schema.iter().any(|c| c.column_name == column.name) {
                continue;
            }
            let Some(value) = column
                .create_default()
                .context(error::ColumnDefaultValueSnafu {
                    column: &column.name,
                })?
            else {
                continue;
            };
            let value = api::helper::to_grpc_value(value);
            rows.schema
                .push(super::grpc_column_schema(column, *semantic_type)?);
            for row in &mut rows.rows {
                row.values.push(value.clone());
            }
        }
        Ok(())
    }

    /// Bulk counterpart of [`Self::fill_partition_defaults`]: appends omitted partition
    /// columns with their default (NULL for a nullable column without one), matching
    /// how row inserts route them. Returns `None` when nothing is appended.
    ///
    /// An omitted `NOT NULL` partition column without a default is rejected here, since
    /// splitting the batch would fail as an internal error. Logical metric tables and
    /// tags restored from a sparse primary key are left to the routing rule.
    pub(crate) fn fill_bulk_partition_columns(
        &self,
        batch: &RecordBatch,
        table_info: &TableInfo,
    ) -> Result<Option<RecordBatch>> {
        if matches!(
            self.rule.eval_context(),
            PartitionEvalContext::WithTableId { .. }
        ) {
            return Ok(None);
        }
        let has_primary_key = batch
            .column_by_name(consts::PRIMARY_KEY_COLUMN_NAME)
            .is_some();
        let mut fields = Vec::new();
        let mut columns = Vec::new();
        for name in self.rule.partition_columns() {
            if batch.column_by_name(name).is_some()
                || (has_primary_key
                    && self
                        .sparse_partition_columns
                        .iter()
                        .any(|c| &c.name == name))
            {
                continue;
            }
            let Some(column) = table_info.meta.schema.column_schema_by_name(name) else {
                continue;
            };
            let vector = column
                .create_default_vector(batch.num_rows())
                .context(error::ColumnDefaultValueSnafu { column: name })?
                .with_context(|| error::InvalidInsertRequestSnafu {
                    reason: format!(
                        "Partition column '{name}' is missing and has no default value"
                    ),
                })?;
            let array = vector.to_arrow_array();
            fields.push(Arc::new(
                Field::new(name, array.data_type().clone(), column.is_nullable())
                    .with_metadata(column.metadata().clone()),
            ));
            columns.push(array);
        }
        if columns.is_empty() {
            return Ok(None);
        }
        let schema = batch.schema();
        let fields = schema
            .fields()
            .iter()
            .cloned()
            .chain(fields)
            .collect::<Vec<_>>();
        let columns = batch.columns().iter().cloned().chain(columns).collect();
        RecordBatch::try_new(
            Arc::new(Schema::new_with_metadata(fields, schema.metadata().clone())),
            columns,
        )
        .context(error::ComputeArrowSnafu)
        .map(Some)
    }
}

fn resolve_partition_defaults(
    rule: &dyn PartitionRule,
    table_info: &TableInfo,
) -> Vec<(datatypes::schema::ColumnSchema, SemanticType)> {
    let meta = &table_info.meta;
    rule.partition_columns()
        .iter()
        .filter_map(|name| {
            let index = meta.schema.column_index_by_name(name)?;
            let column = &meta.schema.column_schemas()[index];
            column.default_constraint()?;
            Some((column.clone(), super::semantic_type_at(meta, index)))
        })
        .collect()
}

fn resolve_sparse_partition_columns(
    rule: &dyn PartitionRule,
    table_info: &TableInfo,
) -> Vec<SparsePartitionColumn> {
    if let Some(multi_dim) = rule.as_any().downcast_ref::<MultiDimPartitionRule>() {
        let mut referenced = HashSet::new();
        for expr in multi_dim.exprs() {
            expr.collect_column_names(&mut referenced);
        }
        let mut names: Vec<_> = referenced.into_iter().collect();
        names.sort_unstable();
        return resolve_sparse_partition_column_names(&names, table_info);
    }
    resolve_sparse_partition_column_names(rule.partition_columns(), table_info)
}

fn resolve_sparse_partition_column_names(
    partition_columns: &[String],
    table_info: &TableInfo,
) -> Vec<SparsePartitionColumn> {
    let meta = &table_info.meta;
    if (!table_info.is_physical_table() && !table_info.has_sparse_primary_key_option())
        || meta.column_ids.len() != meta.schema.num_columns()
    {
        return Vec::new();
    }
    partition_columns
        .iter()
        .filter_map(|name| {
            let index = meta.schema.column_index_by_name(name)?;
            if !meta.primary_key_indices.contains(&index) {
                return None;
            }
            let column = &meta.schema.column_schemas()[index];
            let column_id = meta.column_ids[index];
            let kind = if (name == metric_engine_consts::DATA_SCHEMA_TABLE_ID_COLUMN_NAME
                || column_id == consts::ReservedColumnId::table_id())
                && column.data_type == datatypes::data_type::ConcreteDataType::uint32_datatype()
            {
                SparsePartitionColumnKind::TableId
            } else if (name == metric_engine_consts::DATA_SCHEMA_TSID_COLUMN_NAME
                || column_id == consts::ReservedColumnId::tsid())
                && column.data_type == datatypes::data_type::ConcreteDataType::uint64_datatype()
            {
                SparsePartitionColumnKind::Tsid
            } else if column.data_type.is_string() {
                SparsePartitionColumnKind::StringTag(column_id)
            } else {
                return None;
            };
            Some(SparsePartitionColumn {
                name: name.clone(),
                kind,
            })
        })
        .collect()
}

fn restore_partition_tags_for_columns(
    batch: &RecordBatch,
    columns: &[SparsePartitionColumn],
) -> Result<Option<RecordBatch>> {
    let missing: Vec<&SparsePartitionColumn> = columns
        .iter()
        .filter(|col| batch.column_by_name(&col.name).is_none())
        .collect();
    if missing.is_empty() {
        return Ok(None);
    }
    let Some(primary_key) = batch.column_by_name(consts::PRIMARY_KEY_COLUMN_NAME) else {
        return Ok(None);
    };
    let primary_key =
        primary_key
            .as_any()
            .downcast_ref::<BinaryArray>()
            .context(error::UnexpectedSnafu {
                violated: "Sparse primary key column must be Binary",
            })?;

    enum RestoredBuilder {
        TableId(UInt32Builder),
        Tsid(UInt64Builder),
        StringTag(ColumnId, StringBuilder),
    }

    let num_rows = batch.num_rows();
    let mut need_ids = false;
    let mut need_tags = false;
    let mut builders: Vec<RestoredBuilder> = missing
        .iter()
        .map(|col| {
            Ok(match col.kind {
                SparsePartitionColumnKind::TableId => {
                    need_ids = true;
                    RestoredBuilder::TableId(UInt32Builder::with_capacity(num_rows))
                }
                SparsePartitionColumnKind::Tsid => {
                    need_ids = true;
                    RestoredBuilder::Tsid(UInt64Builder::with_capacity(num_rows))
                }
                SparsePartitionColumnKind::StringTag(column_id) => {
                    need_tags = true;
                    RestoredBuilder::StringTag(column_id, StringBuilder::new())
                }
                SparsePartitionColumnKind::UnresolvedTag => {
                    return error::ColumnNotFoundSnafu { msg: &col.name }.fail();
                }
            })
        })
        .collect::<Result<_>>()?;

    let codec = SparsePrimaryKeyCodec::schemaless();
    let mut cache = SparseOffsetsCache::new();
    let mut buffer = Vec::new();
    for row in 0..num_rows {
        ensure!(
            !primary_key.is_null(row),
            error::UnexpectedSnafu {
                violated: "Sparse primary key must not be null",
            }
        );
        let pk = primary_key.value(row);
        let ids = if need_ids {
            Some(
                codec
                    .decode_ids(pk)
                    .map_err(BoxedError::new)
                    .context(error::ExternalSnafu)?,
            )
        } else {
            None
        };
        let mut key = if need_tags {
            Some(
                SparsePrimaryKeyView::new(pk, &mut cache)
                    .map_err(BoxedError::new)
                    .context(error::ExternalSnafu)?,
            )
        } else {
            None
        };
        for builder in &mut builders {
            match builder {
                RestoredBuilder::TableId(builder) => {
                    builder.append_value(ids.unwrap().0);
                }
                RestoredBuilder::Tsid(builder) => {
                    builder.append_value(ids.unwrap().1);
                }
                RestoredBuilder::StringTag(column_id, builder) => {
                    let label = key
                        .as_mut()
                        .unwrap()
                        .label(*column_id, &mut buffer)
                        .map_err(BoxedError::new)
                        .context(error::ExternalSnafu)?;
                    builder.append_option(label);
                }
            }
        }
    }

    let schema = batch.schema();
    let mut fields = schema.fields().to_vec();
    let mut batch_columns = batch.columns().to_vec();
    for (col, builder) in missing.into_iter().zip(builders) {
        match builder {
            RestoredBuilder::TableId(mut builder) => {
                fields.push(Arc::new(Field::new(&col.name, DataType::UInt32, false)));
                batch_columns.push(Arc::new(builder.finish()));
            }
            RestoredBuilder::Tsid(mut builder) => {
                fields.push(Arc::new(Field::new(&col.name, DataType::UInt64, false)));
                batch_columns.push(Arc::new(builder.finish()));
            }
            RestoredBuilder::StringTag(_, mut builder) => {
                fields.push(Arc::new(Field::new(&col.name, DataType::Utf8, true)));
                batch_columns.push(Arc::new(builder.finish()));
            }
        }
    }
    RecordBatch::try_new(
        Arc::new(Schema::new_with_metadata(fields, schema.metadata().clone())),
        batch_columns,
    )
    .map(Some)
    .context(error::ComputeArrowSnafu)
}

#[cfg(test)]
mod tests {
    use std::error::Error as _;
    use std::sync::Arc;

    use api::v1::region::{
        AlignedSchemaVersion, BulkInsertRequest, DeleteRequest, InsertRequest, RegionRequestHeader,
    };
    use api::v1::value::ValueData;
    use api::v1::{ArrowIpc, PartitionExprVersion};
    use api::v1::{ColumnDataType, ColumnSchema, Row, Rows, Value};
    use common_catalog::consts::{MITO_ENGINE, MITO2_ENGINE};
    use common_error::ext::{BoxedError, ErrorExt, RetryHint};
    use common_error::status_code::StatusCode;
    use common_grpc::flight;
    use common_meta::cache::{self, TableInfoCache};
    use common_meta::key::TableMetadataManager;
    use common_meta::key::table_route::TableRouteValue;
    use common_meta::kv_backend::memory::MemoryKvBackend;
    use common_meta::kv_backend::test_util::MockKvBackendBuilder;
    use common_meta::rpc::router::{Region, RegionRoute};
    use common_meta::rpc::store::RangeResponse;
    use datatypes::arrow::array::{BooleanArray, Int32Array, StringArray};
    use datatypes::arrow::datatypes::{DataType, Field, Schema};
    use datatypes::arrow::record_batch::RecordBatch;
    use datatypes::data_type::ConcreteDataType;
    use datatypes::schema;
    use datatypes::value::{Value as DataValue, ValueRef};
    use mito_codec::row_converter::sparse;
    use mito_codec::row_converter::{PrimaryKeyCodec, SparsePrimaryKeyCodec};
    use moka::future::Cache;
    use partition::expr;
    use partition::manager::{PartitionRuleManager, PartitionRuleManagerRef};
    use partition::partition::PartitionEvalContext;
    use session::write_progress::WriteProgress;
    use store_api::metric_engine_consts;

    use super::*;
    use crate::error::Error;
    use crate::test_util;
    use crate::test_util::{test_new_partition_info_cache, test_new_table_route_cache};

    fn build_sparse_partitioner() -> TablePartitioner {
        TablePartitioner {
            table_id: 1,
            metric: None,
            partition_defaults: Vec::new(),
            sparse_partition_columns: Vec::new(),
            rule: Arc::new(
                MultiDimPartitionRule::try_new(
                    vec!["zone".to_string()],
                    vec![1, 2],
                    vec![
                        expr::col("zone").lt(DataValue::String("m".into())),
                        expr::col("zone").gt_eq(DataValue::String("m".into())),
                    ],
                    true,
                )
                .unwrap(),
            ),
            versions: [
                (1, Some(PartitionExprVersion { value: 2 })),
                (2, Some(PartitionExprVersion { value: 2 })),
            ]
            .into_iter()
            .collect(),
        }
    }

    fn build_sparse_table_info() -> TableInfo {
        let mut table_info = test_util::new_test_table_info(1, "physical_tags", [1, 2].into_iter());
        table_info.meta.schema = Arc::new(schema::Schema::new(vec![
            schema::ColumnSchema::new("host", ConcreteDataType::string_datatype(), true),
            schema::ColumnSchema::new("zone", ConcreteDataType::string_datatype(), true),
        ]));
        table_info.meta.primary_key_indices = vec![0, 1];
        table_info.meta.partition_key_indices = vec![1];
        table_info.meta.column_ids = vec![10, 20];
        table_info.meta.options.extra_options.insert(
            metric_engine_consts::PHYSICAL_TABLE_METADATA_KEY.to_string(),
            String::new(),
        );
        table_info
    }

    fn build_sparse_batch() -> RecordBatch {
        let codec = SparsePrimaryKeyCodec::schemaless();
        let keys = [Some("east"), Some("west"), Some(""), None, None]
            .into_iter()
            .enumerate()
            .map(|(index, zone)| {
                let mut key = Vec::new();
                let values = [
                    (
                        sparse::RESERVED_COLUMN_ID_TABLE_ID,
                        ValueRef::UInt32(42 + index as u32),
                    ),
                    (
                        sparse::RESERVED_COLUMN_ID_TSID,
                        ValueRef::UInt64(index as u64),
                    ),
                    (10, ValueRef::String("node")),
                ];
                codec.encode_value_refs(&values, &mut key).unwrap();
                if let Some(zone) = zone {
                    codec
                        .encode_raw_tag_value([(20, zone.as_bytes())].into_iter(), &mut key)
                        .unwrap();
                }
                if index == 4 {
                    key.extend_from_slice(&20_u32.to_be_bytes());
                    key.push(0);
                }
                key
            })
            .collect::<Vec<_>>();
        RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("host", DataType::Utf8, false),
                Field::new(consts::PRIMARY_KEY_COLUMN_NAME, DataType::Binary, false),
            ])),
            vec![
                Arc::new(StringArray::from(vec!["node"; keys.len()])),
                Arc::new(BinaryArray::from_iter_values(keys.iter())),
            ],
        )
        .unwrap()
    }

    #[test]
    fn test_direct_sparse_encoding_requires_mito() {
        let mut table_info = build_sparse_table_info();
        table_info.meta.options.extra_options.insert(
            metric_engine_consts::PRIMARY_KEY_ENCODING.to_string(),
            "SPARSE".to_string(),
        );
        table_info.meta.engine = metric_engine_consts::METRIC_ENGINE_NAME.to_string();
        assert!(!table_info.is_sparse_mito_table());
        // Internal metric-engine bulk writes still need their partition tags decoded.
        assert_eq!(
            resolve_sparse_partition_column_names(&["zone".into()], &table_info).len(),
            1
        );

        for (engine, expected) in [
            (MITO_ENGINE, true),
            (MITO2_ENGINE, true),
            (common_catalog::consts::FILE_ENGINE, false),
        ] {
            table_info.meta.engine = engine.to_string();
            assert_eq!(table_info.is_sparse_mito_table(), expected, "{engine}");
        }
    }

    #[test]
    fn test_physical_bulk_retry_preserves_per_row_table_ids() {
        use datatypes::arrow::array::UInt32Array;

        let table_info = build_sparse_table_info();
        let batch = build_sparse_batch();
        let mut fields = batch.schema().fields().to_vec();
        fields.push(Arc::new(Field::new(
            metric_engine_consts::DATA_SCHEMA_TABLE_ID_COLUMN_NAME,
            DataType::UInt32,
            false,
        )));
        let mut columns = batch.columns().to_vec();
        columns.push(Arc::new(UInt32Array::from(vec![42, 43, 44, 45, 46])));
        let batch = RecordBatch::try_new(Arc::new(Schema::new(fields)), columns).unwrap();
        // Initially no partition uses table id, but the payload must retain it.
        let initial = TablePartitioner {
            table_id: 1,
            metric: None,
            partition_defaults: Vec::new(),
            sparse_partition_columns: Vec::new(),
            rule: Arc::new(MultiDimPartitionRule::try_new(vec![], vec![1], vec![], false).unwrap()),
            versions: HashMap::from([(1, Some(PartitionExprVersion { value: 1 }))]),
        };
        let requests = initial
            .partition_bulk_insert_requests(batch.clone(), None, false)
            .unwrap();
        assert_eq!(requests.len(), 1);
        let refreshed_rule = Arc::new(
            MultiDimPartitionRule::try_new(
                vec![metric_engine_consts::DATA_SCHEMA_TABLE_ID_COLUMN_NAME.to_string()],
                vec![1, 2],
                vec![
                    expr::col(metric_engine_consts::DATA_SCHEMA_TABLE_ID_COLUMN_NAME)
                        .lt(DataValue::UInt32(44)),
                    expr::col(metric_engine_consts::DATA_SCHEMA_TABLE_ID_COLUMN_NAME)
                        .gt_eq(DataValue::UInt32(44)),
                ],
                true,
            )
            .unwrap(),
        );
        let refreshed = TablePartitioner {
            table_id: 1,
            metric: None,
            partition_defaults: Vec::new(),
            sparse_partition_columns: resolve_sparse_partition_columns(
                refreshed_rule.as_ref(),
                &table_info,
            ),
            rule: refreshed_rule,
            versions: HashMap::from([
                (1, Some(PartitionExprVersion { value: 2 })),
                (2, Some(PartitionExprVersion { value: 2 })),
            ]),
        };
        assert_eq!(
            refreshed.rule.eval_context(),
            PartitionEvalContext::FromPayload
        );
        let request = build_request(Body::BulkInsert(requests[0].clone()));
        let mut plain = refreshed
            .rebuild_write_requests(request.clone(), &table_info)
            .unwrap();
        plain.sort_by_key(|r| match r.body.as_ref().unwrap() {
            Body::BulkInsert(b) => b.region_id,
            _ => unreachable!(),
        });
        let mut tracked = refreshed
            .rebuild_tracked_write_requests(request, &table_info, Some(vec![0, 1, 2, 3, 4]))
            .unwrap();
        tracked.sort_by_key(|(r, _)| match r.body.as_ref().unwrap() {
            Body::BulkInsert(b) => b.region_id,
            _ => unreachable!(),
        });
        assert_eq!(plain.len(), 2);
        assert_eq!(tracked.len(), 2);
        for (index, (request, owners)) in tracked.into_iter().enumerate() {
            assert_eq!(request.body, plain[index].body);
            let Some(Body::BulkInsert(request)) = request.body else {
                unreachable!()
            };
            assert_eq!(
                request.region_id,
                RegionId::new(1, index as u32 + 1).as_u64()
            );
            assert_eq!(
                request.partition_expr_version,
                Some(PartitionExprVersion { value: 2 })
            );
            let Some(bulk_insert_request::Body::ArrowIpc(ipc)) = request.body else {
                unreachable!()
            };
            let decoded = decode_ipc(&ipc);
            let (offset, len) = if index == 0 { (0, 2) } else { (2, 3) };
            assert_eq!(decoded, batch.slice(offset, len));
            assert_eq!(owners, Some((offset..offset + len).collect()));
        }
    }

    #[tokio::test]
    async fn test_partition_tags_use_physical_table_metadata() {
        let backend = Arc::new(MemoryKvBackend::new());
        let table_route_cache = test_new_table_route_cache(backend.clone());
        let partition_info_cache = test_new_partition_info_cache(table_route_cache.clone());
        let manager =
            PartitionRuleManager::new(backend.clone(), table_route_cache, partition_info_cache);
        let table_info = build_sparse_table_info();
        let routes = [
            expr::col("zone").lt(DataValue::String("m".into())),
            expr::col("zone").gt_eq(DataValue::String("m".into())),
        ]
        .into_iter()
        .enumerate()
        .map(|(index, expr)| RegionRoute {
            region: Region {
                id: RegionId::new(1, index as u32 + 1),
                partition_expr: expr.as_json_str().unwrap(),
                ..Default::default()
            },
            ..Default::default()
        })
        .collect();
        TableMetadataManager::new(backend)
            .create_table_metadata(
                table_info.clone(),
                TableRouteValue::physical(routes),
                Default::default(),
            )
            .await
            .unwrap();
        let batch = build_sparse_batch();
        let partitioner = TablePartitioner::try_new(&manager, &table_info)
            .await
            .unwrap();
        let restored = partitioner
            .restore_partition_tags(&batch, &table_info)
            .unwrap()
            .unwrap();
        let zones = restored
            .column_by_name("zone")
            .unwrap()
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!(
            zones.iter().collect::<Vec<_>>(),
            vec![Some("east"), Some("west"), Some(""), None, None]
        );

        for (physical, tag, valid_ids) in [
            (false, true, true),
            (true, false, true),
            (true, true, false),
        ] {
            let mut info = table_info.clone();
            if !physical {
                info.meta
                    .options
                    .extra_options
                    .remove(metric_engine_consts::PHYSICAL_TABLE_METADATA_KEY);
            }
            if !tag {
                info.meta.primary_key_indices = vec![0];
            }
            if !valid_ids {
                info.meta.column_ids.clear();
            }
            let partitioner = TablePartitioner::try_new(&manager, &info).await.unwrap();
            assert!(
                partitioner
                    .restore_partition_tags(&batch, &info)
                    .unwrap()
                    .is_none()
            );
            assert!(
                partitioner
                    .partition_bulk_insert_requests(batch.clone(), None, false)
                    .is_err()
            );
        }
    }

    #[test]
    fn test_rebuild_sparse_bulk_with_changed_partition_column() {
        let partitioner = build_sparse_partitioner();
        let table_info = build_sparse_table_info();
        let batch = build_sparse_batch();
        let restored = partitioner
            .restore_partition_tags(&batch, &table_info)
            .unwrap()
            .unwrap();
        let zones = restored
            .column_by_name("zone")
            .unwrap()
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!(
            zones.iter().collect::<Vec<_>>(),
            vec![Some("east"), Some("west"), Some(""), None, None]
        );
        let (schema, data_header, payload) = flight::record_batch_to_ipc(batch.clone()).unwrap();
        let rebuilt = partitioner
            .rebuild_write_requests(
                build_request(Body::BulkInsert(BulkInsertRequest {
                    region_id: RegionId::new(1, 1).as_u64(),
                    partition_expr_version: Some(PartitionExprVersion { value: 1 }),
                    skip_wal: true,
                    body: Some(bulk_insert_request::Body::ArrowIpc(ArrowIpc {
                        schema,
                        data_header,
                        payload,
                    })),
                    ..Default::default()
                })),
                &table_info,
            )
            .unwrap();
        assert_eq!(rebuilt.len(), 2);
        for request in rebuilt {
            let Some(Body::BulkInsert(bulk)) = request.body else {
                unreachable!()
            };
            assert!(bulk.skip_wal);
            assert_eq!(
                bulk.partition_expr_version,
                Some(PartitionExprVersion { value: 2 })
            );
            let Some(bulk_insert_request::Body::ArrowIpc(ipc)) = bulk.body else {
                unreachable!()
            };
            let actual = decode_ipc(&ipc);
            let mask = if RegionId::from_u64(bulk.region_id).region_number() == 1 {
                vec![true, false, true, true, true]
            } else {
                vec![false, true, false, false, false]
            };
            let expected = compute::filter_record_batch(&batch, &mask.into()).unwrap();
            assert_eq!(actual, expected);
        }
    }

    #[test]
    fn test_restore_partition_tags_checks_only_missing_tags() {
        let partitioner = build_sparse_partitioner();
        let table_info = build_sparse_table_info();
        let batch = build_sparse_batch();
        let invalid = RecordBatch::try_new(
            batch.schema(),
            vec![
                batch.column(0).clone(),
                Arc::new(BinaryArray::from_iter_values([b"invalid"; 5])),
            ],
        )
        .unwrap();
        assert!(
            partitioner
                .restore_partition_tags(&invalid, &table_info)
                .is_err()
        );
        let mut fields = invalid.schema().fields().to_vec();
        fields.push(Arc::new(Field::new("zone", DataType::Utf8, true)));
        let mut columns = invalid.columns().to_vec();
        columns.push(Arc::new(StringArray::from(vec![Some("east"); 5])));
        let complete = RecordBatch::try_new(Arc::new(Schema::new(fields)), columns).unwrap();
        assert!(
            partitioner
                .restore_partition_tags(&complete, &table_info)
                .unwrap()
                .is_none()
        );
        let (schema, data_header, payload) = flight::record_batch_to_ipc(invalid).unwrap();
        let request = build_request(Body::BulkInsert(BulkInsertRequest {
            region_id: RegionId::new(1, 1).as_u64(),
            partition_expr_version: Some(PartitionExprVersion { value: 2 }),
            body: Some(bulk_insert_request::Body::ArrowIpc(ArrowIpc {
                schema,
                data_header,
                payload,
            })),
            ..Default::default()
        }));
        let expected = request.clone();
        assert_eq!(
            partitioner
                .rebuild_write_requests(request, &table_info)
                .unwrap(),
            vec![expected]
        );
    }

    #[tokio::test]
    async fn test_partition_requests_preserve_routing_errors() {
        let table_info = test_util::new_test_table_info(1, "table_1", [1].into_iter());
        for (backend_unavailable, expected_status, expected_hint) in [
            (false, StatusCode::TableNotFound, RetryHint::NonRetryable),
            (true, StatusCode::Internal, RetryHint::Retryable),
        ] {
            let backend = Arc::new(
                MockKvBackendBuilder::default()
                    .range_fn(Arc::new(move |_| {
                        if backend_unavailable {
                            common_meta::error::NoLeaderSnafu { table_id: 1u32 }.fail()
                        } else {
                            Ok(RangeResponse {
                                kvs: Vec::new(),
                                more: false,
                            })
                        }
                    }))
                    .build()
                    .unwrap(),
            );
            let routes = Arc::new(cache::new_table_route_cache(
                "partitioner_test_routes".to_string(),
                Cache::new(16),
                backend.clone(),
            ));
            let partitions = Arc::new(partition::cache::new_partition_info_cache(
                "partitioner_test_partitions".to_string(),
                Cache::new(16),
                routes.clone(),
            ));
            let manager = PartitionRuleManager::new(backend, routes, partitions);
            let partitioner = Partitioner::new(&manager);
            let insert_error = partitioner
                .append_inserts(
                    &table_info,
                    Rows::default(),
                    false,
                    &mut Default::default(),
                    false,
                )
                .await
                .unwrap_err();
            let delete_error = partitioner
                .partition_delete_requests(&table_info, Rows::default())
                .await
                .unwrap_err();

            assert!(matches!(insert_error, Error::SplitInsert { .. }));
            assert!(matches!(delete_error, Error::SplitDelete { .. }));
            for error in [insert_error, delete_error] {
                assert_eq!(error.status_code(), expected_status);
                assert_eq!(error.retry_hint(), expected_hint);
            }
        }
    }

    const CONTEXT_PHYSICAL_ID: TableId = 1025;

    /// Physical routes of a table repartitioned by the internal table id.
    fn context_regions() -> Vec<(RegionNumber, Option<expr::PartitionExpr>)> {
        let column = || expr::col(metric_engine_consts::DATA_SCHEMA_TABLE_ID_COLUMN_NAME);
        vec![
            (0, Some(column().lt(DataValue::Int64(1029)))),
            (
                1,
                Some(
                    column()
                        .gt_eq(DataValue::Int64(1029))
                        .and(column().lt(DataValue::UInt64(1031))),
                ),
            ),
            (2, Some(column().gt_eq(DataValue::UInt64(1031)))),
        ]
    }

    /// A logical table created before its physical table was repartitioned: its own
    /// schema and partition metadata know nothing about the internal table id.
    fn logical_metric_table_info(table_id: TableId) -> TableInfo {
        let mut table_info = test_util::new_test_table_info(
            table_id,
            &format!("logical_{table_id}"),
            [0].into_iter(),
        );
        table_info.meta.engine = metric_engine_consts::METRIC_ENGINE_NAME.to_string();
        table_info.meta.partition_key_indices.clear();
        table_info.meta.options.extra_options.insert(
            metric_engine_consts::LOGICAL_TABLE_METADATA_KEY.to_string(),
            CONTEXT_PHYSICAL_ID.to_string(),
        );
        table_info
    }

    async fn create_context_fixture(
        regions: Vec<(RegionNumber, Option<expr::PartitionExpr>)>,
        logical_table_ids: &[TableId],
    ) -> PartitionRuleManagerRef {
        let backend = Arc::new(MemoryKvBackend::new());
        let routes = test_new_table_route_cache(backend.clone());
        let partitions = test_new_partition_info_cache(routes.clone());
        let manager = Arc::new(PartitionRuleManager::new(
            backend.clone(),
            routes,
            partitions,
        ));
        let metadata = TableMetadataManager::new(backend);

        let routes = regions
            .into_iter()
            .map(|(region, expression)| RegionRoute {
                region: Region {
                    id: RegionId::new(CONTEXT_PHYSICAL_ID, region),
                    partition_expr: expression
                        .map(|expr| expr.as_json_str().unwrap())
                        .unwrap_or_default(),
                    ..Default::default()
                },
                ..Default::default()
            })
            .collect();
        metadata
            .create_table_metadata(
                test_util::new_test_table_info(
                    CONTEXT_PHYSICAL_ID,
                    "physical_context",
                    [0].into_iter(),
                ),
                TableRouteValue::physical(routes),
                Default::default(),
            )
            .await
            .unwrap();
        for table_id in logical_table_ids {
            metadata
                .create_table_metadata(
                    logical_metric_table_info(*table_id),
                    TableRouteValue::logical(CONTEXT_PHYSICAL_ID),
                    Default::default(),
                )
                .await
                .unwrap();
        }

        manager
    }

    #[tokio::test]
    async fn test_logical_context_routes_rows_deletes_and_retries() {
        let logical_ids = [1028u32, 1029, 1030, 1031, 4_000_000_000];
        let manager = create_context_fixture(context_regions(), &logical_ids).await;
        for (table_id, expected_region) in [
            (1028, 0u32),
            (1029, 1),
            (1030, 1),
            (1031, 2),
            (4_000_000_000, 2),
        ] {
            let table_info = logical_metric_table_info(table_id);
            let partitioner = TablePartitioner::try_new(&manager, &table_info)
                .await
                .unwrap();
            assert_eq!(
                partitioner.rule.partition_columns(),
                &[metric_engine_consts::DATA_SCHEMA_TABLE_ID_COLUMN_NAME]
            );
            assert_eq!(
                partitioner.rule.eval_context(),
                PartitionEvalContext::WithTableId { table_id }
            );
            assert_eq!(partitioner.versions.len(), 3);
            let version = partitioner.version(expected_region);

            let rows = build_rows(&[1, 20, 70]);
            let expected_rows = rows.clone();
            let pointer = rows.rows.as_ptr();
            let inserts = partitioner.partition_insert_requests(rows, true).unwrap();
            assert_eq!(inserts.len(), 1);
            assert_eq!(
                inserts[0].region_id,
                RegionId::new(table_id, expected_region).as_u64()
            );
            assert_eq!(inserts[0].partition_expr_version, version);
            let inserted = inserts[0].rows.as_ref().unwrap();
            assert_eq!(inserted, &expected_rows);
            assert_eq!(inserted.rows.as_ptr(), pointer);

            let deletes = partitioner
                .partition_delete_requests(expected_rows.clone())
                .unwrap();
            assert_eq!(deletes.len(), 1);
            assert_eq!(deletes[0].region_id, inserts[0].region_id);
            assert_eq!(deletes[0].partition_expr_version, version);
            assert_eq!(deletes[0].rows.as_ref().unwrap(), &expected_rows);

            // The manager route and the operator route come from the same snapshot.
            let split_input = expected_rows.clone();
            let split_pointer = split_input.rows.as_ptr();
            let splits = manager.split_rows(&table_info, split_input).await.unwrap();
            assert_eq!(splits.len(), 1);
            let (region, (split_rows, split_version)) = splits.iter().next().unwrap();
            assert_eq!(*region, expected_region);
            assert_eq!(split_rows.rows.as_ptr(), split_pointer);
            assert_eq!(split_version, &version.map(|version| version.value));

            for insert in [true, false] {
                // A leader change can reuse a correctly routed request with the same version.
                let request = if insert {
                    build_request(Body::Inserts(InsertRequests {
                        requests: inserts.clone(),
                    }))
                } else {
                    build_request(Body::Deletes(DeleteRequests {
                        requests: deletes.clone(),
                    }))
                };
                let pointer = row_request_parts(&request).2.rows.as_ptr();
                let rebuilt = partitioner
                    .rebuild_write_requests(request, &table_info)
                    .unwrap();
                assert_eq!(rebuilt.len(), 1);
                let (region_id, rebuilt_version, rebuilt_rows) = row_request_parts(&rebuilt[0]);
                assert_eq!(region_id, RegionId::new(table_id, expected_region).as_u64());
                assert_eq!(rebuilt_version, version.map(|v| v.value));
                assert_eq!(rebuilt_rows, &expected_rows);
                assert_eq!(rebuilt_rows.rows.as_ptr(), pointer);

                // Repartitioning replaces the old catch-all expression while retaining region 0.
                let old_expr = expr::col(metric_engine_consts::DATA_SCHEMA_TABLE_ID_COLUMN_NAME)
                    .gt_eq(DataValue::UInt32(0))
                    .as_json_str()
                    .unwrap();
                for stale_version in [
                    None,
                    Some(common_base::hash::partition_expr_version(Some(&old_expr))),
                ] {
                    let mut stale =
                        build_row_request(expected_rows.clone(), insert, 0, stale_version);
                    match stale.body.as_mut().unwrap() {
                        Body::Inserts(inserts) => {
                            inserts.requests[0].region_id = RegionId::new(table_id, 0).as_u64()
                        }
                        Body::Deletes(deletes) => {
                            deletes.requests[0].region_id = RegionId::new(table_id, 0).as_u64()
                        }
                        _ => unreachable!(),
                    }
                    let rebuilt = partitioner
                        .rebuild_write_requests(stale, &table_info)
                        .unwrap();
                    assert_eq!(rebuilt.len(), 1);
                    let (region_id, rebuilt_version, rebuilt_rows) = row_request_parts(&rebuilt[0]);
                    assert_eq!(region_id, RegionId::new(table_id, expected_region).as_u64());
                    assert_eq!(rebuilt_version, version.map(|version| version.value));
                    assert_eq!(rebuilt_rows, &expected_rows);
                }
            }
        }
    }

    #[tokio::test]
    async fn test_logical_context_missing_payload_partition_column() {
        for with_table_id in [false, true] {
            let regions = [
                expr::col("a").lt(DataValue::Int32(10)),
                expr::col("a").gt_eq(DataValue::Int32(10)),
            ]
            .into_iter()
            .enumerate()
            .map(|(region, expr)| {
                let expr = if with_table_id {
                    expr.and(
                        expr::col(metric_engine_consts::DATA_SCHEMA_TABLE_ID_COLUMN_NAME)
                            .eq(DataValue::UInt32(1029)),
                    )
                } else {
                    expr
                };
                (region as RegionNumber, Some(expr))
            })
            .collect();
            let manager = create_context_fixture(regions, &[1029]).await;
            // The logical schema declares a; only the payload omits it.
            let table_info = logical_metric_table_info(1029);
            let partitioner = TablePartitioner::try_new(&manager, &table_info)
                .await
                .unwrap();
            let rows = Rows {
                schema: vec![api::v1::helper::tag_column_schema(
                    "b",
                    ColumnDataType::Int32,
                )],
                rows: vec![Row {
                    values: vec![ValueData::I32Value(7).into()],
                }],
            };
            let inserts = partitioner
                .partition_insert_requests(rows.clone(), true)
                .unwrap();
            assert_eq!(inserts.len(), 1);
            assert_eq!(inserts[0].region_id, RegionId::new(1029, 0).as_u64());
            assert_eq!(inserts[0].rows.as_ref(), Some(&rows));

            let batch = RecordBatch::try_new(
                Arc::new(Schema::new(vec![Field::new("b", DataType::Int32, false)])),
                vec![Arc::new(Int32Array::from(vec![7]))],
            )
            .unwrap();
            let (schema, data_header, payload) =
                flight::record_batch_to_ipc(batch.clone()).unwrap();
            let original = ArrowIpc {
                schema,
                data_header,
                payload,
            };
            let requests = partitioner
                .partition_bulk_insert_requests(batch, Some(original.clone()), true)
                .unwrap();
            assert_eq!(requests.len(), 1);
            assert_eq!(requests[0].region_id, inserts[0].region_id);
            assert_eq!(
                requests[0].body,
                Some(bulk_insert_request::Body::ArrowIpc(original))
            );

            let mut stale = requests[0].clone();
            stale.region_id = RegionId::new(1029, 1).as_u64();
            let rebuilt = partitioner
                .rebuild_write_requests(build_request(Body::BulkInsert(stale)), &table_info)
                .unwrap();
            assert_eq!(rebuilt.len(), 1);
            assert_eq!(rebuilt[0].body, Some(Body::BulkInsert(requests[0].clone())));
        }
    }

    #[tokio::test]
    async fn test_logical_context_routes_whole_batch() {
        let manager = create_context_fixture(context_regions(), &[1029]).await;
        let table_info = logical_metric_table_info(1029);
        let partitioner = TablePartitioner::try_new(&manager, &table_info)
            .await
            .unwrap();
        let batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new("a", DataType::Int32, false)])),
            vec![Arc::new(Int32Array::from(vec![1, 20, 70]))],
        )
        .unwrap();
        let (schema, data_header, payload) = flight::record_batch_to_ipc(batch.clone()).unwrap();
        let original = ArrowIpc {
            schema,
            data_header,
            payload,
        };

        let requests = partitioner
            .partition_bulk_insert_requests(batch.clone(), Some(original.clone()), true)
            .unwrap();
        assert_eq!(requests.len(), 1);
        assert_eq!(requests[0].region_id, RegionId::new(1029, 1).as_u64());
        assert_eq!(requests[0].partition_expr_version, partitioner.version(1));
        // The whole batch belongs to one region, so the caller's IPC is reused.
        let Some(bulk_insert_request::Body::ArrowIpc(ipc)) = requests[0].body.as_ref() else {
            unreachable!()
        };
        assert_eq!(ipc.schema, original.schema);
        assert_eq!(ipc.data_header, original.data_header);
        assert_eq!(ipc.payload, original.payload);

        // Unchanged routing keeps schema alignment and ownership without rebuilding IPC.
        let mut unchanged = requests[0].clone();
        unchanged.aligned_schema_version = Some(AlignedSchemaVersion {
            schema_version: 123,
        });
        let request = build_request(Body::BulkInsert(unchanged));
        let rebuilt = partitioner
            .rebuild_write_requests(request.clone(), &table_info)
            .unwrap();
        assert_eq!(rebuilt, vec![request.clone()]);
        let owners = vec![0, 1, 2];
        let owners_pointer = owners.as_ptr();
        let tracked = partitioner
            .rebuild_tracked_write_requests(request.clone(), &table_info, Some(owners))
            .unwrap();
        assert_eq!(tracked.len(), 1);
        assert_eq!(tracked[0].0, request);
        assert_eq!(tracked[0].1.as_ref().unwrap(), &[0, 1, 2]);
        assert_eq!(tracked[0].1.as_ref().unwrap().as_ptr(), owners_pointer);

        // Region 0 previously accepted all rows without a partition expression.
        for version in [None, Some(PartitionExprVersion { value: 0 })] {
            let mut stale = requests[0].clone();
            stale.region_id = RegionId::new(1029, 0).as_u64();
            stale.partition_expr_version = version;
            let stale = build_request(Body::BulkInsert(stale));
            let rebuilt = partitioner
                .rebuild_write_requests(stale.clone(), &table_info)
                .unwrap();
            assert_eq!(rebuilt.len(), 1);
            assert_eq!(rebuilt[0].body, Some(Body::BulkInsert(requests[0].clone())));
            let tracked = partitioner
                .rebuild_tracked_write_requests(stale, &table_info, Some(vec![0, 1, 2]))
                .unwrap();
            assert_eq!(tracked.len(), 1);
            assert_eq!(tracked[0].0.body, rebuilt[0].body);
            assert_eq!(tracked[0].1, Some(vec![0, 1, 2]));
        }

        let tracked = partitioner
            .partition_tracked_bulk_insert_requests(batch, vec![0, 1, 2], true)
            .unwrap();
        assert_eq!(tracked.len(), 1);
        assert_eq!(tracked[0].0.region_id, RegionId::new(1029, 1).as_u64());
        assert_eq!(tracked[0].1, vec![0, 1, 2]);
    }

    #[tokio::test]
    async fn test_logical_context_routes_tsid_after_repartition() {
        use mito_codec::tsid::TsidHash;

        let tsid = || expr::col(metric_engine_consts::DATA_SCHEMA_TSID_COLUMN_NAME);
        let west = TsidHash::Fxhash.tsid_from_sorted_tags([("a", "west")].into_iter());
        let manager = create_context_fixture(
            vec![
                (0, Some(tsid().not_eq(DataValue::UInt64(west)))),
                (1, Some(tsid().eq(DataValue::UInt64(west)))),
            ],
            &[1],
        )
        .await;
        let mut info = logical_metric_table_info(1);
        info.meta.schema = Arc::new(schema::Schema::new(vec![schema::ColumnSchema::new(
            "a",
            ConcreteDataType::string_datatype(),
            true,
        )]));
        let labels = ["east", "west"];
        let rows = Rows {
            schema: vec![api::v1::helper::tag_column_schema(
                "a",
                ColumnDataType::String,
            )],
            rows: labels
                .map(|label| Row {
                    values: vec![ValueData::StringValue(label.into()).into()],
                })
                .to_vec(),
        };
        // A tag needed only for hashing must not appear as a default on retry.
        let zone = schema::ColumnSchema::new("zone", ConcreteDataType::string_datatype(), true)
            .with_default_constraint(Some(schema::ColumnDefaultConstraint::Value(
                DataValue::String("west".into()),
            )))
            .unwrap();
        info.meta.schema = Arc::new(schema::Schema::new(vec![
            info.meta.schema.column_schemas()[0].clone(),
            zone,
        ]));
        info.meta.primary_key_indices = vec![0, 1];
        let partitioner = TablePartitioner::try_new(&manager, &info).await.unwrap();
        // Both rows used to belong to region 0. A retry must split the original payload.
        for insert in [true, false] {
            let stale = build_row_request(rows.clone(), insert, 0, None);
            let requests = partitioner.rebuild_write_requests(stale, &info).unwrap();
            assert_eq!(requests.len(), 2);
            for request in requests {
                let (id, version, routed) = row_request_parts(&request);
                let region = RegionId::from_u64(id).region_number();
                assert_eq!(id, RegionId::new(info.table_id(), region).as_u64());
                assert_eq!(version, partitioner.version(region).map(|v| v.value));
                assert_eq!(routed.schema, rows.schema);
                assert_eq!(
                    routed.rows,
                    std::slice::from_ref(&rows.rows[region as usize])
                );
            }
        }

        let batch = RecordBatch::try_from_iter([(
            "a",
            Arc::new(StringArray::from(labels.to_vec())) as datatypes::arrow::array::ArrayRef,
        )])
        .unwrap();
        let requests = partitioner
            .partition_tracked_bulk_insert_requests(batch.clone(), vec![0, 1], false)
            .unwrap();
        assert_eq!(requests.len(), 2);
        for (request, owners) in requests {
            let region = RegionId::from_u64(request.region_id).region_number() as usize;
            assert_eq!(owners, vec![region]);
            let Some(bulk_insert_request::Body::ArrowIpc(ipc)) = request.body else {
                unreachable!()
            };
            assert_eq!(decode_ipc(&ipc), batch.slice(region, 1));
        }
    }

    #[tokio::test]
    async fn test_encoded_metric_retry_preserves_keys_and_owners() {
        use mito_codec::tsid::TsidHash;
        use partition::cache::MetricKey;

        let mut info = logical_metric_table_info(1);
        info.meta.schema = Arc::new(schema::Schema::new(vec![schema::ColumnSchema::new(
            "a",
            ConcreteDataType::string_datatype(),
            true,
        )]));
        info.meta.primary_key_indices = vec![0];
        let hash = TsidHash::Fxhash;
        let west = hash.tsid_from_sorted_tags([("a", "west")].into_iter());
        let tsid = || expr::col(metric_engine_consts::DATA_SCHEMA_TSID_COLUMN_NAME);
        let manager = create_context_fixture(
            vec![
                (0, Some(tsid().not_eq(DataValue::UInt64(west)))),
                (1, Some(tsid().eq(DataValue::UInt64(west)))),
            ],
            &[1],
        )
        .await;
        let mut router = TablePartitioner::try_new(&manager, &info).await.unwrap();
        let key = MetricKey {
            hash,
            sparse_ids: Some(HashMap::from([("a".to_string(), 7)])),
        };
        router.sparse_partition_columns =
            metric::routing_columns(&info, &key, router.rule.partition_columns());
        router.metric = metric::MetricEncoder::new(&info, &key);
        let labels = ["east", "west"];
        let rows = Rows {
            schema: vec![api::v1::helper::tag_column_schema(
                "a",
                ColumnDataType::String,
            )],
            rows: labels
                .map(|s| Row {
                    values: vec![ValueData::StringValue(s.into()).into()],
                })
                .to_vec(),
        };
        let mut metered = crate::insert::InstantAndNormalInsertRequests::default();
        for instant in [true, false] {
            router
                .append_metered_rows(rows.clone(), true, &mut metered, instant)
                .unwrap();
        }
        let mut requests = metered.normal_requests;
        assert_eq!(requests.requests.len(), 2);
        assert_eq!(metered.instant_requests.requests.len(), 2);
        for request in &requests.requests {
            let instant = metered
                .instant_requests
                .requests
                .iter()
                .find(|instant| instant.region_id == request.region_id)
                .unwrap();
            assert_eq!(instant.rows, request.rows);
            let group = request.rows.as_ref().unwrap();
            assert_eq!(group.schema, rows.schema);
            assert_eq!(
                group.rows,
                [
                    rows.rows[RegionId::from_u64(request.region_id).region_number() as usize]
                        .clone()
                ]
            );
        }
        metered.pending_keys.apply(&mut requests);
        let mut encoded = requests.requests[0].rows.clone().unwrap();
        encoded
            .rows
            .extend(requests.requests[1].rows.clone().unwrap().rows);
        assert!(
            router
                .partition_insert_requests(encoded.clone(), false)
                .is_err()
        );
        // The refreshed physical snapshot lacks tag IDs. Both row and bulk retries
        // must use the TSID stored in the key rather than hash an empty tag set.
        let refreshed = TablePartitioner::try_new(&manager, &info).await.unwrap();
        assert!(refreshed.metric.is_none());
        for (partitioner, insert) in [
            (&router, true),
            (&router, false),
            (&refreshed, true),
            (&refreshed, false),
        ] {
            let stale = build_row_request(encoded.clone(), insert, 0, None);
            let rebuilt = partitioner.rebuild_write_requests(stale, &info).unwrap();
            assert_eq!(rebuilt.len(), 2);
            for original in &requests.requests {
                let (id, _, payload) = rebuilt
                    .iter()
                    .map(row_request_parts)
                    .find(|(id, _, _)| *id == original.region_id)
                    .unwrap();
                assert_eq!(Some(payload), original.rows.as_ref());
                assert_eq!(
                    payload.schema[0].column_name,
                    consts::PRIMARY_KEY_COLUMN_NAME
                );
                let Some(ValueData::BinaryValue(key)) = &payload.rows[0].values[0].value_data
                else {
                    panic!()
                };
                let region = RegionId::from_u64(id).region_number() as usize;
                assert_eq!(
                    SparsePrimaryKeyCodec::schemaless().decode_ids(key).unwrap(),
                    (
                        1,
                        hash.tsid_from_sorted_tags([("a", labels[region])].into_iter())
                    )
                );
            }
        }
        let batch = RecordBatch::try_from_iter([(
            "a",
            Arc::new(StringArray::from(labels.to_vec())) as datatypes::arrow::array::ArrayRef,
        )])
        .unwrap();
        let (encoded, _) = router.prepare_bulk(&batch).unwrap();
        let encoded = encoded.unwrap();
        let masks = refreshed.retry_masks(&encoded, &info).unwrap();
        let expected = router.retry_masks(&encoded, &info).unwrap();
        for (region, mask) in &expected {
            assert_eq!(masks[region].array(), mask.array());
        }
        let writes = refreshed
            .build_tracked_bulk_insert_requests(encoded.clone(), masks, vec![2, 5], None, false)
            .unwrap();
        assert_eq!(writes.len(), 2);
        for (request, owners) in writes {
            let region = RegionId::from_u64(request.region_id).region_number() as usize;
            assert_eq!(owners, vec![[2, 5][region]]);
            let Some(bulk_insert_request::Body::ArrowIpc(ipc)) = request.body else {
                panic!()
            };
            assert_eq!(decode_ipc(&ipc), encoded.slice(region, 1));
        }
    }

    #[tokio::test]
    async fn test_encoded_retry_requires_only_partition_tag_ids() {
        use mito_codec::tsid::TsidHash;
        use partition::cache::MetricKey;

        let (mut router, info) = metric_zone_router().await;
        let batch = RecordBatch::try_from_iter([(
            "zone",
            Arc::new(StringArray::from(vec!["west"])) as datatypes::arrow::array::ArrayRef,
        )])
        .unwrap();
        let (encoded, _) = router.prepare_bulk(&batch).unwrap();
        let encoded = encoded.unwrap();
        let mut key = MetricKey {
            hash: TsidHash::Fxhash,
            sparse_ids: Some(HashMap::from([("zone".into(), 8)])),
        };
        // The missing ID for "a" prevents fresh encoding but doesn't affect zone routing.
        router.metric = metric::MetricEncoder::new(&info, &key);
        assert!(router.metric.is_none());
        router.sparse_partition_columns =
            metric::routing_columns(&info, &key, router.rule.partition_columns());
        assert!(router.retry_masks(&encoded, &info).unwrap()[&1].select_all());

        key.sparse_ids = None;
        router.sparse_partition_columns =
            metric::routing_columns(&info, &key, router.rule.partition_columns());
        assert!(
            matches!(router.retry_masks(&encoded, &info), Err(Error::ColumnNotFound { msg, .. }) if msg == "zone")
        );
        assert!(router.retry_masks(&batch, &info).unwrap()[&1].select_all());
    }

    async fn metric_zone_router() -> (TablePartitioner, TableInfo) {
        metric_router(vec![
            (0, Some(expr::col("zone").lt(DataValue::String("m".into())))),
            (
                1,
                Some(expr::col("zone").gt_eq(DataValue::String("m".into()))),
            ),
        ])
        .await
    }

    async fn metric_router(
        regions: Vec<(RegionNumber, Option<expr::PartitionExpr>)>,
    ) -> (TablePartitioner, TableInfo) {
        use mito_codec::tsid::TsidHash;
        use partition::cache::MetricKey;

        let manager = create_context_fixture(regions, &[1]).await;
        let mut info = logical_metric_table_info(1);
        let tag = |name| schema::ColumnSchema::new(name, ConcreteDataType::string_datatype(), true);
        let zone = tag("zone")
            .with_default_constraint(Some(schema::ColumnDefaultConstraint::Value(
                DataValue::String("west".into()),
            )))
            .unwrap();
        info.meta.schema = Arc::new(schema::Schema::new(vec![tag("a"), zone]));
        info.meta.primary_key_indices = vec![0, 1];
        let mut router = TablePartitioner::try_new(&manager, &info).await.unwrap();
        let key = MetricKey {
            hash: TsidHash::Fxhash,
            sparse_ids: Some(HashMap::from([("a".into(), 7), ("zone".into(), 8)])),
        };
        router.sparse_partition_columns =
            metric::routing_columns(&info, &key, router.rule.partition_columns());
        router.metric = metric::MetricEncoder::new(&info, &key);
        (router, info)
    }

    #[tokio::test]
    async fn test_metric_partition_default_and_encoded_retry() {
        let (router, info) = metric_zone_router().await;
        let mut tag = api::v1::helper::tag_column_schema("a", ColumnDataType::String);
        // An empty protobuf extension does not change a string tag's type.
        tag.datatype_extension = Some(Default::default());
        let rows = Rows {
            schema: vec![tag],
            rows: vec![Row {
                values: vec![ValueData::StringValue("api".into()).into()],
            }],
        };
        let mut metered = crate::insert::InstantAndNormalInsertRequests::default();
        router
            .append_metered_rows(rows.clone(), true, &mut metered, true)
            .unwrap();
        let instant = &metered.instant_requests.requests[0];
        assert_eq!(instant.region_id, RegionId::new(1, 1).as_u64());
        let logical = instant.rows.as_ref().unwrap();
        assert_eq!(logical.schema[0], rows.schema[0]);
        assert_eq!(
            logical.rows[0].values[1].value_data,
            Some(ValueData::StringValue("west".into()))
        );
        let mut requests = router.partition_insert_requests(rows, true).unwrap();
        let request = requests.pop().unwrap();
        assert_eq!(request.region_id, RegionId::new(1, 1).as_u64());
        let encoded = request.rows.unwrap();
        let stale = build_row_request(encoded.clone(), true, 99, None);
        let rebuilt = router.rebuild_write_requests(stale, &info).unwrap();
        let (id, _, payload) = row_request_parts(&rebuilt[0]);
        assert_eq!(id, request.region_id);
        assert_eq!(payload, &encoded);
    }

    #[tokio::test]
    async fn test_metric_retry_preserves_omitted_tag_after_rule_change() {
        use mito_codec::tsid::TsidHash;

        let tsid = TsidHash::Fxhash.tsid_from_sorted_tags([("a", "api")].into_iter());
        let column = || expr::col(metric_engine_consts::DATA_SCHEMA_TSID_COLUMN_NAME);
        let (initial, _) = metric_router(vec![
            (2, Some(column().eq(DataValue::UInt64(tsid)))),
            (3, Some(column().not_eq(DataValue::UInt64(tsid)))),
        ])
        .await;
        let (router, info) = metric_zone_router().await;
        let raw = Rows {
            schema: vec![api::v1::helper::tag_column_schema(
                "a",
                ColumnDataType::String,
            )],
            rows: vec![Row {
                values: vec![ValueData::StringValue("api".into()).into()],
            }],
        };
        let encoded = initial
            .partition_insert_requests(raw.clone(), true)
            .unwrap()
            .remove(0);
        assert_eq!(encoded.region_id, RegionId::new(1, 2).as_u64());
        let encoded = encoded.rows.unwrap();

        // An oversized sibling keeps even the small row raw before the split.
        let mut mixed = raw.clone();
        mixed.rows.push(Row {
            values: vec![ValueData::StringValue("x".repeat(sparse::MAX_SPARSE_KEY_BYTES)).into()],
        });
        let fallback = initial
            .partition_insert_requests(mixed, true)
            .unwrap()
            .into_iter()
            .find(|request| request.region_id == RegionId::new(1, 2).as_u64())
            .unwrap();
        assert_eq!(fallback.rows.as_ref(), Some(&raw));

        for rows in [encoded.clone(), fallback.rows.unwrap()] {
            let stale = build_row_request(rows, true, 2, None);
            let rebuilt = router.rebuild_write_requests(stale, &info).unwrap();
            let (id, _, payload) = row_request_parts(&rebuilt[0]);
            assert_eq!(id, RegionId::new(1, 0).as_u64());
            assert_eq!(payload, &encoded);
        }
    }

    #[tokio::test]
    async fn test_metric_oversized_key_preserves_retry_tags() {
        let (router, info) = metric_zone_router().await;
        let large = "x".repeat(sparse::MAX_SPARSE_KEY_BYTES);
        let batch = RecordBatch::try_from_iter([
            (
                "a",
                Arc::new(StringArray::from(vec![large.as_str()]))
                    as datatypes::arrow::array::ArrayRef,
            ),
            ("zone", Arc::new(StringArray::from(vec!["west"]))),
        ])
        .unwrap();
        let rows = Rows {
            schema: ["a", "zone"]
                .map(|name| api::v1::helper::tag_column_schema(name, ColumnDataType::String))
                .to_vec(),
            rows: vec![Row {
                values: vec![
                    ValueData::StringValue(large).into(),
                    ValueData::StringValue("west".into()).into(),
                ],
            }],
        };
        let expected = RegionId::new(1, 1).as_u64();
        for insert in [true, false] {
            let payload = if insert {
                router
                    .partition_insert_requests(rows.clone(), true)
                    .unwrap()
                    .remove(0)
                    .rows
                    .unwrap()
            } else {
                router
                    .partition_delete_requests(rows.clone())
                    .unwrap()
                    .remove(0)
                    .rows
                    .unwrap()
            };
            let stale = build_row_request(payload, insert, 99, None);
            let rebuilt = router.rebuild_write_requests(stale, &info).unwrap();
            let (id, _, payload) = row_request_parts(&rebuilt[0]);
            assert_eq!(id, expected);
            assert_eq!(payload, &rows);
        }
        let mut bulk = router
            .partition_bulk_insert_requests(batch.clone(), None, false)
            .unwrap()
            .remove(0);
        bulk.region_id = RegionId::new(1, 99).as_u64();
        let rebuilt = router
            .rebuild_write_requests(build_request(Body::BulkInsert(bulk)), &info)
            .unwrap();
        let Some(Body::BulkInsert(request)) = &rebuilt[0].body else {
            panic!()
        };
        assert_eq!(request.region_id, expected);
        let Some(bulk_insert_request::Body::ArrowIpc(ipc)) = &request.body else {
            panic!()
        };
        assert_eq!(decode_ipc(ipc), batch);
    }

    #[tokio::test]
    async fn test_logical_context_routes_mixed_partition_columns() {
        let column = || expr::col(metric_engine_consts::DATA_SCHEMA_TABLE_ID_COLUMN_NAME);
        let manager = create_context_fixture(
            vec![
                (0, Some(column().lt(DataValue::Int64(1029)))),
                (
                    1,
                    Some(
                        column()
                            .gt_eq(DataValue::Int64(1029))
                            .and(expr::col("a").lt(DataValue::Int32(10))),
                    ),
                ),
                (
                    2,
                    Some(
                        column()
                            .gt_eq(DataValue::Int64(1029))
                            .and(expr::col("a").gt_eq(DataValue::Int32(10))),
                    ),
                ),
            ],
            &[1028, 1029],
        )
        .await;
        for (table_id, expected) in [
            (1028, vec![(0, vec![1, 20])]),
            (1029, vec![(1, vec![1]), (2, vec![20])]),
        ] {
            let table_info = logical_metric_table_info(table_id);
            let partitioner = TablePartitioner::try_new(&manager, &table_info)
                .await
                .unwrap();
            let rows = build_rows(&[1, 20]);
            let inserts = partitioner
                .partition_insert_requests(rows.clone(), false)
                .unwrap();
            assert_eq!(inserts.len(), expected.len());
            let deletes = partitioner.partition_delete_requests(rows).unwrap();
            for (region, values) in &expected {
                let region_id = RegionId::new(table_id, *region).as_u64();
                let inserted = inserts.iter().find(|r| r.region_id == region_id).unwrap();
                assert_eq!(inserted.rows.as_ref().unwrap(), &build_rows(values));
                assert_eq!(
                    deletes
                        .iter()
                        .find(|r| r.region_id == region_id)
                        .unwrap()
                        .rows,
                    inserted.rows
                );
            }
            let batch = RecordBatch::try_from_iter([(
                "a",
                Arc::new(Int32Array::from(vec![1, 20])) as datatypes::arrow::array::ArrayRef,
            )])
            .unwrap();
            let requests = partitioner
                .partition_tracked_bulk_insert_requests(batch, vec![0, 1], false)
                .unwrap();
            assert_eq!(requests.len(), expected.len());
            for (request, owners) in requests {
                let region = RegionId::from_u64(request.region_id).region_number();
                let values = &expected
                    .iter()
                    .find(|(number, _)| *number == region)
                    .unwrap()
                    .1;
                let Some(bulk_insert_request::Body::ArrowIpc(ipc)) = request.body else {
                    unreachable!()
                };
                let decoded = decode_ipc(&ipc);
                assert_eq!(decoded.num_columns(), 1);
                let actual = decoded
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int32Array>()
                    .unwrap();
                assert_eq!(actual.values().as_ref(), values.as_slice());
                assert_eq!(
                    owners,
                    values
                        .iter()
                        .map(|value| if *value == 1 { 0 } else { 1 })
                        .collect::<Vec<_>>()
                );
            }
            // The old unpartitioned region remains, but its expression has changed.
            let mut stale = build_row_request(build_rows(&[1, 20]), true, 0, Some(0));
            let Some(Body::Inserts(inserts)) = stale.body.as_mut() else {
                unreachable!()
            };
            inserts.requests[0].region_id = RegionId::new(table_id, 0).as_u64();
            let rebuilt = partitioner
                .rebuild_write_requests(stale, &table_info)
                .unwrap();
            assert_eq!(rebuilt.len(), expected.len());
            for request in rebuilt {
                let (id, _, rows) = row_request_parts(&request);
                let values = &expected
                    .iter()
                    .find(|(region, _)| RegionId::new(table_id, *region).as_u64() == id)
                    .unwrap()
                    .1;
                assert_eq!(rows, &build_rows(values));
            }
        }
    }

    async fn create_fixture() -> (PartitionRuleManagerRef, TableInfoCache) {
        let backend = Arc::new(MemoryKvBackend::new());
        let manager = test_util::create_partition_rule_manager(backend.clone()).await;
        TableMetadataManager::new(backend.clone())
            .create_table_metadata(
                test_util::new_test_table_info(42, "logical_reroute", [1, 2, 3].into_iter()),
                TableRouteValue::logical(1),
                Default::default(),
            )
            .await
            .unwrap();
        let cache = cache::new_table_info_cache(
            "reroute_test_table_info".to_string(),
            Cache::new(16),
            backend,
        );
        (manager, cache)
    }

    fn decode_ipc(ipc: &ArrowIpc) -> RecordBatch {
        FlightDecoder::try_from_schema_bytes(&ipc.schema)
            .unwrap()
            .try_decode_record_batch(&ipc.data_header, &ipc.payload)
            .unwrap()
    }

    fn build_request(body: Body) -> RegionRequest {
        RegionRequest {
            header: Some(RegionRequestHeader {
                dbname: "greptime.public".to_string(),
                ..Default::default()
            }),
            body: Some(body),
        }
    }

    fn build_rows(values: &[i32]) -> Rows {
        Rows {
            schema: vec![ColumnSchema {
                column_name: "a".to_string(),
                datatype: ColumnDataType::Int32 as i32,
                ..Default::default()
            }],
            rows: values
                .iter()
                .map(|value| Row {
                    values: vec![Value {
                        value_data: Some(ValueData::I32Value(*value)),
                    }],
                })
                .collect(),
        }
    }

    fn build_row_request(
        rows: Rows,
        insert: bool,
        region: u32,
        version: Option<u64>,
    ) -> RegionRequest {
        let region_id = RegionId::new(1, region).as_u64();
        let partition_expr_version = version.map(|value| PartitionExprVersion { value });
        let body = if insert {
            Body::Inserts(InsertRequests {
                requests: vec![InsertRequest {
                    region_id,
                    partition_expr_version,
                    rows: Some(rows),
                    skip_wal: true,
                }],
            })
        } else {
            Body::Deletes(DeleteRequests {
                requests: vec![DeleteRequest {
                    region_id,
                    partition_expr_version,
                    rows: Some(rows),
                }],
            })
        };
        build_request(body)
    }

    fn row_request_parts(request: &RegionRequest) -> (u64, Option<u64>, &Rows) {
        match request.body.as_ref().unwrap() {
            Body::Inserts(inserts) => {
                assert_eq!(inserts.requests.len(), 1);
                let insert = &inserts.requests[0];
                assert!(insert.skip_wal);
                (
                    insert.region_id,
                    insert.partition_expr_version.map(|v| v.value),
                    insert.rows.as_ref().unwrap(),
                )
            }
            Body::Deletes(deletes) => {
                assert_eq!(deletes.requests.len(), 1);
                let delete = &deletes.requests[0];
                (
                    delete.region_id,
                    delete.partition_expr_version.map(|v| v.value),
                    delete.rows.as_ref().unwrap(),
                )
            }
            _ => panic!("expected row write"),
        }
    }

    #[tokio::test]
    async fn test_rebuild_rows_updates_partitions_without_losing_rows() {
        let (manager, cache) = create_fixture().await;
        let table_info = cache.get(1).await.unwrap().unwrap();
        let (_, versions) = manager
            .find_table_partition_rule(&table_info)
            .await
            .unwrap();
        for insert in [true, false] {
            let request = build_row_request(build_rows(&[1, 20, 70]), insert, 99, Some(0));
            let header = request.header.clone();
            let rerouted = rebuild_with_cached_table(&manager, &cache, request)
                .await
                .unwrap();
            assert_eq!(rerouted.len(), 3);
            let mut actual = Vec::new();
            for request in rerouted {
                assert_eq!(request.header, header);
                let (id, version, rows) = row_request_parts(&request);
                let region_id = RegionId::from_u64(id);
                assert_eq!(region_id.table_id(), 1);
                assert_eq!(version, versions[&region_id.region_number()]);
                assert_eq!(rows.schema, build_rows(&[]).schema);
                assert_eq!(rows.rows.len(), 1);
                actual.push((region_id.region_number(), rows.rows[0].clone()));
            }
            actual.sort_by_key(|(region, _)| *region);
            assert_eq!(
                actual,
                vec![
                    (1, build_rows(&[70]).rows.remove(0)),
                    (2, build_rows(&[20]).rows.remove(0)),
                    (3, build_rows(&[1]).rows.remove(0))
                ]
            );
        }
    }

    #[tokio::test]
    async fn test_unchanged_row_routes_preserve_allocations() {
        let (manager, cache) = create_fixture().await;
        let table_info = cache.get(1).await.unwrap().unwrap();
        let (_, versions) = manager
            .find_table_partition_rule(&table_info)
            .await
            .unwrap();
        for insert in [true, false] {
            let request = build_row_request(build_rows(&[1]), insert, 3, versions[&3]);
            let original_rows = row_request_parts(&request).2;
            let row_ptr = original_rows.rows.as_ptr();
            let value_ptr = original_rows.rows[0].values.as_ptr();
            let rerouted = rebuild_with_cached_table(&manager, &cache, request)
                .await
                .unwrap();
            assert_eq!(rerouted.len(), 1);
            let rows = row_request_parts(&rerouted[0]).2;
            assert_eq!(rows.rows.as_ptr(), row_ptr);
            assert_eq!(rows.rows[0].values.as_ptr(), value_ptr);
            assert_eq!(rows, &build_rows(&[1]));
        }
    }

    fn build_bulk_request(region: u32, version: Option<u64>, values: Vec<i32>) -> RegionRequest {
        let batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new("a", DataType::Int32, false)])),
            vec![Arc::new(Int32Array::from(values))],
        )
        .unwrap();
        let (schema, data_header, payload) = flight::record_batch_to_ipc(batch).unwrap();
        build_request(Body::BulkInsert(BulkInsertRequest {
            region_id: RegionId::new(1, region).as_u64(),
            partition_expr_version: version.map(|value| PartitionExprVersion { value }),
            aligned_schema_version: Some(AlignedSchemaVersion {
                schema_version: 123,
            }),
            skip_wal: true,
            body: Some(bulk_insert_request::Body::ArrowIpc(ArrowIpc {
                schema,
                data_header,
                payload,
            })),
        }))
    }

    #[tokio::test]
    async fn test_rebuild_bulk_reencodes_only_changed_partitions() {
        let (manager, cache) = create_fixture().await;
        let table_info = cache.get(1).await.unwrap().unwrap();
        let (_, versions) = manager
            .find_table_partition_rule(&table_info)
            .await
            .unwrap();
        let partitioner = TablePartitioner::try_new(&manager, &table_info)
            .await
            .unwrap();
        for tracked in [false, true] {
            let request = build_bulk_request(99, Some(0), vec![1, 20, 70]);
            let header = request.header.clone();
            let rerouted = partitioner
                .rebuild_tracked_write_requests(
                    request,
                    &table_info,
                    tracked.then(|| vec![2, 0, 2]),
                )
                .unwrap();
            assert_eq!(rerouted.len(), 3);
            let mut actual = Vec::new();
            for (request, owners) in rerouted {
                assert_eq!(request.header, header);
                let Some(Body::BulkInsert(bulk)) = request.body else {
                    panic!("expected bulk insert")
                };
                let region = RegionId::from_u64(bulk.region_id);
                assert_eq!(region.table_id(), 1);
                assert!(bulk.skip_wal);
                assert_eq!(bulk.aligned_schema_version, None);
                assert_eq!(
                    bulk.partition_expr_version.map(|v| v.value),
                    versions[&region.region_number()]
                );
                assert_eq!(
                    owners,
                    tracked.then(|| vec![if region.region_number() == 2 { 0 } else { 2 }])
                );
                let Some(bulk_insert_request::Body::ArrowIpc(ipc)) = bulk.body else {
                    panic!("expected Arrow IPC")
                };
                let batch = decode_ipc(&ipc);
                assert_eq!(batch.num_rows(), 1);
                let values = batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int32Array>()
                    .unwrap();
                actual.push((region.region_number(), values.value(0)));
            }
            actual.sort_unstable();
            assert_eq!(actual, [(1, 70), (2, 20), (3, 1)]);

            // Both unchanged routes and reroutes selecting all rows reuse the original IPC.
            for (region, version, unchanged) in [(99, Some(0), false), (3, versions[&3], true)] {
                let request = build_bulk_request(region, version, vec![1, 2, 3]);
                let header = request.header.clone();
                let Some(Body::BulkInsert(bulk)) = request.body.as_ref() else {
                    unreachable!()
                };
                let Some(bulk_insert_request::Body::ArrowIpc(ipc)) = &bulk.body else {
                    unreachable!()
                };
                let pointers = (
                    ipc.schema.as_ptr(),
                    ipc.data_header.as_ptr(),
                    ipc.payload.as_ptr(),
                );
                let rerouted = partitioner
                    .rebuild_tracked_write_requests(
                        request,
                        &table_info,
                        tracked.then(|| vec![2, 0, 2]),
                    )
                    .unwrap();
                assert_eq!(rerouted.len(), 1);
                let (request, owners) = &rerouted[0];
                assert_eq!(request.header, header);
                assert_eq!(owners, &tracked.then(|| vec![2, 0, 2]));
                let Some(Body::BulkInsert(bulk)) = request.body.as_ref() else {
                    unreachable!()
                };
                assert_eq!(bulk.region_id, RegionId::new(1, 3).as_u64());
                assert!(bulk.skip_wal);
                assert_eq!(bulk.partition_expr_version.map(|v| v.value), versions[&3]);
                assert_eq!(
                    bulk.aligned_schema_version,
                    unchanged.then_some(AlignedSchemaVersion {
                        schema_version: 123
                    })
                );
                let Some(bulk_insert_request::Body::ArrowIpc(ipc)) = &bulk.body else {
                    unreachable!()
                };
                assert_eq!(
                    (
                        ipc.schema.as_ptr(),
                        ipc.data_header.as_ptr(),
                        ipc.payload.as_ptr()
                    ),
                    pointers,
                    "tracked={tracked}, unchanged={unchanged}"
                );
            }
        }
    }

    #[tokio::test]
    async fn test_rebuild_logical_table_preserves_logical_region_ids() {
        let (manager, cache) = create_fixture().await;
        for insert in [true, false] {
            let mut request = build_row_request(build_rows(&[1, 20, 70]), insert, 99, Some(0));
            match request.body.as_mut().unwrap() {
                Body::Inserts(inserts) => {
                    inserts.requests[0].region_id = RegionId::new(42, 99).as_u64()
                }
                Body::Deletes(deletes) => {
                    deletes.requests[0].region_id = RegionId::new(42, 99).as_u64()
                }
                _ => unreachable!(),
            }
            let rerouted = rebuild_with_cached_table(&manager, &cache, request)
                .await
                .unwrap();
            assert_eq!(rerouted.len(), 3);
            let mut regions = rerouted
                .iter()
                .map(|request| {
                    let region = RegionId::from_u64(row_request_parts(request).0);
                    assert_eq!(region.table_id(), 42);
                    region.region_number()
                })
                .collect::<Vec<_>>();
            regions.sort_unstable();
            assert_eq!(regions, [1, 2, 3]);
        }
    }

    async fn rebuild_with_cached_table(
        manager: &PartitionRuleManager,
        cache: &TableInfoCache,
        request: RegionRequest,
    ) -> Result<Vec<RegionRequest>> {
        let region_id = match request.body.as_ref().unwrap() {
            Body::Inserts(inserts) => inserts.requests[0].region_id,
            Body::Deletes(deletes) => deletes.requests[0].region_id,
            Body::BulkInsert(bulk) => bulk.region_id,
            _ => unreachable!(),
        };
        let table_id = RegionId::from_u64(region_id).table_id();
        let table_info = cache.get(table_id).await.unwrap().unwrap();
        let partitioner = TablePartitioner::try_new(manager, &table_info)
            .await
            .context(error::InvalidPartitionSnafu)?;
        partitioner.rebuild_write_requests(request, &table_info)
    }

    #[tokio::test]
    async fn test_tracked_bulk_owners_preserve_payload_alignment() {
        let (manager, cache) = create_fixture().await;
        let table_info = cache.get(1).await.unwrap().unwrap();
        let partitioner = TablePartitioner::try_new(&manager, &table_info)
            .await
            .unwrap();
        for len in [0, 1, 7, 64, 65, 257] {
            let batch = RecordBatch::try_new(
                Arc::new(Schema::new(vec![Field::new("a", DataType::Int32, false)])),
                vec![Arc::new(Int32Array::from_iter_values(0..len as i32))],
            )
            .unwrap();
            let owners = (0..len)
                .map(|i| [2, 2, 0, 1, 0, 0][i % 6])
                .collect::<Vec<_>>();
            for offset in [0, 1, 7, 65] {
                for pattern in 0..3 {
                    let values = (0..offset + len)
                        .map(|i| match pattern {
                            0 => false,
                            1 => true,
                            _ => i % 3 != 0,
                        })
                        .collect::<Vec<_>>();
                    let expected = (0..len).filter(|i| values[offset + i]).collect::<Vec<_>>();
                    let mask = BooleanArray::from(values).slice(offset, len);
                    let requests = partitioner
                        .build_tracked_bulk_insert_requests(
                            batch.clone(),
                            [(1, RegionMask::from(mask))].into_iter().collect(),
                            owners.clone(),
                            None,
                            false,
                        )
                        .unwrap();
                    if expected.is_empty() {
                        assert!(requests.is_empty());
                        continue;
                    }
                    assert_eq!(requests.len(), 1);
                    let (request, selected_owners) = &requests[0];
                    let Some(bulk_insert_request::Body::ArrowIpc(ipc)) = &request.body else {
                        panic!("expected Arrow IPC")
                    };
                    let payload = decode_ipc(ipc);
                    let actual_rows = payload
                        .column(0)
                        .as_any()
                        .downcast_ref::<Int32Array>()
                        .unwrap();
                    assert_eq!(
                        actual_rows
                            .values()
                            .iter()
                            .map(|x| *x as usize)
                            .collect::<Vec<_>>(),
                        expected
                    );
                    assert_eq!(
                        *selected_owners,
                        expected.iter().map(|i| owners[*i]).collect::<Vec<_>>()
                    );
                }
            }
            let wrong = partitioner.build_tracked_bulk_insert_requests(
                batch,
                HashMap::new(),
                vec![0; len + 1],
                None,
                false,
            );
            assert!(wrong.is_err());
        }
    }

    #[test]
    fn test_sparse_partition_initial_and_retry_routing() {
        use std::collections::BTreeMap;

        use api::v1::{ColumnDataType as ProtoColType, ColumnSchema as ProtoColSchema, Row, Rows};
        use common_catalog::consts::METRICS_EXEMPLARS_TABLE;
        use common_query::prelude::{
            EXEMPLAR_METRIC_COLUMN, greptime_exemplar_labels, greptime_timestamp, greptime_value,
        };
        use datatypes::extension::json::{Json2ExtensionType, JsonMetadata};
        use datatypes::json::JsonSettings;
        use datatypes::types::json_type::JsonNativeType;

        use crate::insert::{Exemplar, ExemplarBatch};
        use crate::req_convert::insert::{
            exemplars_to_sparse_record_batch, sparse_rows_to_record_batch,
        };

        let mut table_info = test_util::new_test_table_info(1, "sparse_sql", [1, 2].into_iter());
        table_info.meta.engine = MITO_ENGINE.to_string();
        table_info.meta.schema = Arc::new(schema::Schema::new(vec![
            schema::ColumnSchema::new(
                metric_engine_consts::DATA_SCHEMA_TABLE_ID_COLUMN_NAME,
                ConcreteDataType::uint32_datatype(),
                false,
            ),
            schema::ColumnSchema::new(
                metric_engine_consts::DATA_SCHEMA_TSID_COLUMN_NAME,
                ConcreteDataType::uint64_datatype(),
                false,
            ),
            schema::ColumnSchema::new("zone", ConcreteDataType::string_datatype(), true),
            schema::ColumnSchema::new(
                "ts",
                ConcreteDataType::timestamp_millisecond_datatype(),
                false,
            )
            .with_time_index(true),
            schema::ColumnSchema::new("val", ConcreteDataType::float64_datatype(), true),
        ]));
        table_info.meta.primary_key_indices = vec![0, 1, 2];
        table_info.meta.partition_key_indices = vec![0, 1, 2, 3, 4];
        table_info.meta.column_ids = vec![
            consts::ReservedColumnId::table_id(),
            consts::ReservedColumnId::tsid(),
            20,
            21,
            22,
        ];
        table_info.meta.options.extra_options.insert(
            metric_engine_consts::PRIMARY_KEY_ENCODING.to_string(),
            "SpArSe".to_string(),
        );

        let rows_meta = [
            (10_u32, 1_u64, Some("east"), 1.0_f64),
            (50_u32, 9_u64, Some("west"), 2.0_f64),
            (60_u32, 2_u64, Some(""), 3.0_f64),
        ];
        let initial_rows = Rows {
            schema: vec![
                ProtoColSchema {
                    column_name: metric_engine_consts::DATA_SCHEMA_TABLE_ID_COLUMN_NAME.to_string(),
                    datatype: ProtoColType::Uint32 as i32,
                    semantic_type: api::v1::SemanticType::Tag as i32,
                    ..Default::default()
                },
                ProtoColSchema {
                    column_name: metric_engine_consts::DATA_SCHEMA_TSID_COLUMN_NAME.to_string(),
                    datatype: ProtoColType::Uint64 as i32,
                    semantic_type: api::v1::SemanticType::Tag as i32,
                    ..Default::default()
                },
                ProtoColSchema {
                    column_name: "zone".to_string(),
                    datatype: ProtoColType::String as i32,
                    semantic_type: api::v1::SemanticType::Tag as i32,
                    ..Default::default()
                },
                ProtoColSchema {
                    column_name: "ts".to_string(),
                    datatype: ProtoColType::TimestampMillisecond as i32,
                    semantic_type: api::v1::SemanticType::Timestamp as i32,
                    ..Default::default()
                },
                ProtoColSchema {
                    column_name: "val".to_string(),
                    datatype: ProtoColType::Float64 as i32,
                    semantic_type: api::v1::SemanticType::Field as i32,
                    ..Default::default()
                },
            ],
            rows: rows_meta
                .iter()
                .enumerate()
                .map(|(i, (tid, tsid, zone, val))| Row {
                    values: vec![
                        ValueData::U32Value(*tid).into(),
                        ValueData::U64Value(*tsid).into(),
                        zone.map(|z| ValueData::StringValue(z.to_string()).into())
                            .unwrap_or_default(),
                        ValueData::TimestampMillisecondValue((i as i64 + 1) * 1000).into(),
                        ValueData::F64Value(*val).into(),
                    ],
                })
                .collect(),
        };
        let storage_batch = sparse_rows_to_record_batch(&initial_rows, &table_info).unwrap();
        assert_eq!(storage_batch.num_columns(), 3);
        let (schema_bytes, data_header, payload) =
            flight::record_batch_to_ipc(storage_batch.clone()).unwrap();
        let stale_bulk = BulkInsertRequest {
            region_id: RegionId::new(1, 99).as_u64(),
            partition_expr_version: Some(PartitionExprVersion { value: 0 }),
            skip_wal: false,
            body: Some(bulk_insert_request::Body::ArrowIpc(ArrowIpc {
                schema: schema_bytes,
                data_header,
                payload,
            })),
            ..Default::default()
        };

        let versions = HashMap::from([
            (1, Some(PartitionExprVersion { value: 1 })),
            (2, Some(PartitionExprVersion { value: 1 })),
        ]);
        for (col, rule) in [
            (
                "val",
                Arc::new(
                    MultiDimPartitionRule::try_new(
                        vec!["val".into()],
                        vec![1, 2],
                        vec![
                            expr::col("val").lt(DataValue::from(2.0)),
                            expr::col("val").gt_eq(DataValue::from(2.0)),
                        ],
                        true,
                    )
                    .unwrap(),
                ),
            ),
            (
                "zone",
                Arc::new(
                    MultiDimPartitionRule::try_new(
                        vec!["zone".to_string()],
                        vec![1, 2],
                        vec![
                            expr::col("zone").lt(DataValue::String("m".into())),
                            expr::col("zone").gt_eq(DataValue::String("m".into())),
                        ],
                        true,
                    )
                    .unwrap(),
                ),
            ),
            (
                metric_engine_consts::DATA_SCHEMA_TABLE_ID_COLUMN_NAME,
                Arc::new(
                    MultiDimPartitionRule::try_new(
                        vec![metric_engine_consts::DATA_SCHEMA_TABLE_ID_COLUMN_NAME.to_string()],
                        vec![1, 2],
                        vec![
                            expr::col(metric_engine_consts::DATA_SCHEMA_TABLE_ID_COLUMN_NAME)
                                .lt(DataValue::UInt32(45)),
                            expr::col(metric_engine_consts::DATA_SCHEMA_TABLE_ID_COLUMN_NAME)
                                .gt_eq(DataValue::UInt32(45)),
                        ],
                        true,
                    )
                    .unwrap(),
                ),
            ),
            (
                metric_engine_consts::DATA_SCHEMA_TSID_COLUMN_NAME,
                Arc::new(
                    MultiDimPartitionRule::try_new(
                        vec![metric_engine_consts::DATA_SCHEMA_TSID_COLUMN_NAME.to_string()],
                        vec![1, 2],
                        vec![
                            expr::col(metric_engine_consts::DATA_SCHEMA_TSID_COLUMN_NAME)
                                .lt(DataValue::UInt64(5)),
                            expr::col(metric_engine_consts::DATA_SCHEMA_TSID_COLUMN_NAME)
                                .gt_eq(DataValue::UInt64(5)),
                        ],
                        true,
                    )
                    .unwrap(),
                ),
            ),
        ] {
            let sparse_partition_columns =
                resolve_sparse_partition_columns(rule.as_ref(), &table_info);
            let partitioner = TablePartitioner {
                table_id: 1,
                metric: None,
                partition_defaults: Vec::new(),
                rule,
                sparse_partition_columns,
                versions: versions.clone(),
            };
            let plain = partitioner
                .partition_bulk_insert_requests(storage_batch.clone(), None, false)
                .unwrap();
            let tracked = partitioner
                .partition_tracked_bulk_insert_requests(
                    storage_batch.clone(),
                    vec![10, 20, 30],
                    false,
                )
                .unwrap();
            let attributed = partitioner
                .partition_attributed_bulk_requests(
                    storage_batch.clone(),
                    false,
                    WriteAttribution::new(storage_batch.num_rows(), Some(Arc::default())),
                )
                .unwrap();
            assert_eq!(plain.len(), 2, "{col}");
            assert_eq!(tracked.len(), 2, "{col}");
            assert_eq!(attributed.len(), 2, "{col}");
            let masks = partitioner.split_bulk_batch(&storage_batch).unwrap();
            for req in plain
                .iter()
                .chain(tracked.iter().map(|(req, _)| req))
                .chain(attributed.iter().map(|(req, _)| req))
            {
                let Some(bulk_insert_request::Body::ArrowIpc(ipc)) = &req.body else {
                    unreachable!()
                };
                let region = RegionId::from_u64(req.region_id).region_number();
                let expected =
                    compute::filter_record_batch(&storage_batch, masks[&region].array()).unwrap();
                assert_eq!(decode_ipc(ipc), expected, "{col}");
            }

            // Retry after a rule refresh restores missing partition tags without leaking them into IPC.
            let rebuilt = partitioner
                .rebuild_write_requests(
                    build_request(Body::BulkInsert(stale_bulk.clone())),
                    &table_info,
                )
                .unwrap();
            let rebuilt_tracked = partitioner
                .rebuild_tracked_write_requests(
                    build_request(Body::BulkInsert(stale_bulk.clone())),
                    &table_info,
                    Some(vec![10, 20, 30]),
                )
                .unwrap();
            assert_eq!(rebuilt.len(), 2, "{col}");
            assert_eq!(rebuilt_tracked.len(), 2, "{col}");
            let mut rebuilt_rows = 0;
            for req in &rebuilt {
                let Some(Body::BulkInsert(bulk)) = &req.body else {
                    unreachable!()
                };
                let Some(bulk_insert_request::Body::ArrowIpc(ipc)) = &bulk.body else {
                    unreachable!()
                };
                let decoded = decode_ipc(ipc);
                assert_eq!(decoded.schema(), storage_batch.schema(), "{col}");
                rebuilt_rows += decoded.num_rows();
            }
            assert_eq!(rebuilt_rows, 3, "{col}");
        }

        // Exemplar batches omit tag columns, decode them for routing, and reuse original_ipc when unsplit.
        let mut labels_col = schema::ColumnSchema::new(
            greptime_exemplar_labels(),
            ConcreteDataType::json2(JsonNativeType::Null),
            true,
        );
        labels_col.with_extension_type(&Json2ExtensionType::new(Arc::new(JsonMetadata::new(
            JsonSettings::new_v2(),
        ))));
        let mut ex_table =
            test_util::new_test_table_info(2, METRICS_EXEMPLARS_TABLE, [1, 2].into_iter());
        ex_table.meta.engine = MITO_ENGINE.to_string();
        ex_table.meta.schema = Arc::new(schema::Schema::new(vec![
            schema::ColumnSchema::new(
                metric_engine_consts::DATA_SCHEMA_TABLE_ID_COLUMN_NAME,
                ConcreteDataType::uint32_datatype(),
                false,
            ),
            schema::ColumnSchema::new(
                metric_engine_consts::DATA_SCHEMA_TSID_COLUMN_NAME,
                ConcreteDataType::uint64_datatype(),
                false,
            ),
            schema::ColumnSchema::new(
                EXEMPLAR_METRIC_COLUMN,
                ConcreteDataType::string_datatype(),
                true,
            ),
            schema::ColumnSchema::new("zone", ConcreteDataType::string_datatype(), true),
            schema::ColumnSchema::new(
                greptime_timestamp(),
                ConcreteDataType::timestamp_nanosecond_datatype(),
                false,
            )
            .with_time_index(true),
            schema::ColumnSchema::new(greptime_value(), ConcreteDataType::float64_datatype(), true),
            labels_col,
        ]));
        ex_table.meta.primary_key_indices = vec![0, 1, 2, 3];
        ex_table.meta.partition_key_indices = vec![3];
        ex_table.meta.column_ids = vec![
            consts::ReservedColumnId::table_id(),
            consts::ReservedColumnId::tsid(),
            10,
            20,
            21,
            22,
            23,
        ];
        ex_table.meta.options.extra_options.insert(
            metric_engine_consts::PRIMARY_KEY_ENCODING.to_string(),
            "sparse".to_string(),
        );
        let exemplars = ExemplarBatch::try_new(vec![
            Exemplar {
                metric: "cpu".into(),
                series_labels: Arc::new(BTreeMap::from([("zone".into(), "east".into())])),
                timestamp: 1000,
                value: 1.0,
                labels: BTreeMap::new(),
            },
            Exemplar {
                metric: "cpu".into(),
                series_labels: Arc::new(BTreeMap::from([("zone".into(), "west".into())])),
                timestamp: 2000,
                value: 2.0,
                labels: BTreeMap::new(),
            },
        ])
        .unwrap();
        let ex_batch = exemplars_to_sparse_record_batch(
            &exemplars,
            &ahash::HashMap::from_iter([("cpu".into(), 10)]),
            &ex_table,
        )
        .unwrap();
        assert_eq!(ex_batch.num_columns(), 4);
        assert!(ex_batch.column_by_name("zone").is_none());
        let ex_rule = Arc::new(
            MultiDimPartitionRule::try_new(
                vec!["zone".to_string()],
                vec![1, 2],
                vec![
                    expr::col("zone").lt(DataValue::String("m".into())),
                    expr::col("zone").gt_eq(DataValue::String("m".into())),
                ],
                true,
            )
            .unwrap(),
        );
        let ex_partitioner = TablePartitioner {
            table_id: 2,
            metric: None,
            partition_defaults: Vec::new(),
            sparse_partition_columns: resolve_sparse_partition_columns(ex_rule.as_ref(), &ex_table),
            rule: ex_rule,
            versions,
        };
        for batch in [ex_batch.slice(0, 1), ex_batch] {
            let (schema, data_header, payload) =
                flight::record_batch_to_ipc(batch.clone()).unwrap();
            let original = ArrowIpc {
                schema,
                data_header,
                payload,
            };
            let rows = batch.num_rows();
            let requests = ex_partitioner
                .partition_bulk_insert_requests(batch, Some(original.clone()), false)
                .unwrap();
            assert_eq!(requests.len(), rows);
            if rows == 1 {
                assert_eq!(
                    requests[0].body,
                    Some(bulk_insert_request::Body::ArrowIpc(original))
                );
            }
            for req in requests {
                let Some(bulk_insert_request::Body::ArrowIpc(ipc)) = req.body else {
                    unreachable!()
                };
                let decoded = decode_ipc(&ipc);
                assert_eq!(decoded.num_rows(), 1);
                assert_eq!(decoded.num_columns(), 4);
                assert!(decoded.column_by_name("zone").is_none());
            }
        }
    }

    #[tokio::test]
    async fn test_sparse_partitioner_decodes_refreshed_expr_columns_with_stale_table_info() {
        let backend = Arc::new(MemoryKvBackend::new());
        let metadata = TableMetadataManager::new(backend.clone());
        let mut stale_table_info = build_sparse_table_info();
        // TableInfo still reflects the old partition column (`host`) while routes now use `zone`.
        stale_table_info.meta.partition_key_indices = vec![0];
        let routes = [
            expr::col("zone").lt(DataValue::String("m".into())),
            expr::col("zone").gt_eq(DataValue::String("m".into())),
        ]
        .into_iter()
        .enumerate()
        .map(|(index, expr)| RegionRoute {
            region: Region {
                id: RegionId::new(1, index as u32 + 1),
                partition_expr: expr.as_json_str().unwrap(),
                ..Default::default()
            },
            ..Default::default()
        })
        .collect();
        metadata
            .create_table_metadata(
                stale_table_info.clone(),
                TableRouteValue::physical(routes),
                Default::default(),
            )
            .await
            .unwrap();
        let table_route_cache = test_new_table_route_cache(backend.clone());
        let partition_info_cache = test_new_partition_info_cache(table_route_cache.clone());
        let manager = PartitionRuleManager::new(backend, table_route_cache, partition_info_cache);

        let partitioner = TablePartitioner::try_new(&manager, &stale_table_info)
            .await
            .unwrap();
        assert_eq!(
            partitioner
                .sparse_partition_columns
                .iter()
                .map(|c| c.name.as_str())
                .collect::<Vec<_>>(),
            vec!["zone"]
        );
        let batch = build_sparse_batch();
        let requests = partitioner
            .partition_bulk_insert_requests(batch, None, false)
            .unwrap();
        assert_eq!(requests.len(), 2);
        let total_rows: usize = requests
            .iter()
            .map(|req| {
                let Some(bulk_insert_request::Body::ArrowIpc(ipc)) = &req.body else {
                    unreachable!()
                };
                let decoded = decode_ipc(ipc);
                assert!(decoded.column_by_name("zone").is_none());
                decoded.num_rows()
            })
            .sum();
        assert_eq!(total_rows, 5);
    }

    #[tokio::test]
    async fn test_rebuilt_insert_routes_omitted_partition_column_by_default() {
        // table_1 routes `a >= 50` to region 1 and `a < 10` (including NULL) to region 3.
        let manager =
            test_util::create_partition_rule_manager(test_util::prepare_mocked_backend().await)
                .await;
        let mut table_info = test_util::new_test_table_info(1, "table_1", [1, 2, 3].into_iter());
        let mut columns = table_info.meta.schema.column_schemas().to_vec();
        columns[0] = columns[0]
            .clone()
            .with_default_constraint(Some(schema::ColumnDefaultConstraint::Value(
                DataValue::Int32(60),
            )))
            .unwrap();
        table_info.meta.schema = Arc::new(
            schema::SchemaBuilder::try_from(columns)
                .unwrap()
                .build()
                .unwrap(),
        );
        let rows = Rows {
            schema: vec![api::v1::helper::field_column_schema(
                "b",
                ColumnDataType::Int32,
            )],
            rows: vec![Row {
                values: vec![ValueData::I32Value(1).into()],
            }],
        };

        // A request routed under an older partition version is rebuilt with the rule
        // loaded from the refreshed table info, the same path first routing uses.
        let partitioner = TablePartitioner::try_new(&manager, &table_info)
            .await
            .unwrap();
        let request = build_request(Body::Inserts(InsertRequests {
            requests: vec![InsertRequest {
                region_id: RegionId::new(1, 3).as_u64(),
                rows: Some(rows),
                partition_expr_version: Some(PartitionExprVersion { value: 1 }),
                skip_wal: false,
            }],
        }));
        let rebuilt = partitioner
            .rebuild_write_requests(request, &table_info)
            .unwrap();
        let inserts = rebuilt
            .into_iter()
            .flat_map(|request| match request.body {
                Some(Body::Inserts(inserts)) => inserts.requests,
                _ => unreachable!(),
            })
            .collect::<Vec<_>>();

        assert_eq!(inserts.len(), 1);
        assert_eq!(inserts[0].region_id, RegionId::new(1, 1).as_u64());
        let rows = inserts[0].rows.as_ref().unwrap();
        let a = rows
            .schema
            .iter()
            .position(|column| column.column_name == "a")
            .unwrap();
        assert_eq!(rows.rows[0].values[a], ValueData::I32Value(60).into());
    }

    fn attributed_rows(owners: &[Arc<WriteProgress>]) -> WriteAttribution {
        let mut attribution = WriteAttribution::new(1, Some(Arc::clone(&owners[0])));
        for owner in &owners[1..] {
            attribution.extend(WriteAttribution::new(1, Some(Arc::clone(owner))));
        }
        attribution
    }

    fn assert_external_unexpected_attribution_error(error: &Error) -> &common_meta::error::Error {
        assert!(
            matches!(error, Error::External { .. }),
            "unexpected error: {error}"
        );
        // The external wrapper carries the attribution violation as its boxed
        // source; match the concrete error instead of its display text.
        let boxed = error
            .source()
            .and_then(|source| source.downcast_ref::<BoxedError>())
            .expect("external error wraps the attribution failure");
        let violation = boxed
            .as_any()
            .downcast_ref::<common_meta::error::Error>()
            .expect("boxed error wraps the attribution violation");
        assert!(
            matches!(violation, common_meta::error::Error::Unexpected { .. }),
            "unexpected error: {violation}"
        );
        violation
    }

    fn assert_rebuild_attribution_row_count_mismatch(
        error: &Error,
        attribution_rows: usize,
        request_rows: usize,
    ) {
        let Error::Unexpected { violated, .. } = error else {
            panic!("unexpected error: {error}");
        };
        assert_eq!(
            violated,
            &format!(
                "Write attribution row count {attribution_rows} does not match original request row count {request_rows}"
            ),
            "unexpected error: {error}"
        );
    }

    fn bulk_payload_values(request: &BulkInsertRequest) -> Vec<i32> {
        let Some(bulk_insert_request::Body::ArrowIpc(ipc)) = &request.body else {
            panic!("expected Arrow IPC")
        };
        decode_ipc(ipc)
            .column(0)
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap()
            .values()
            .to_vec()
    }

    fn row_values(rows: &Rows) -> Vec<i32> {
        rows.rows
            .iter()
            .map(|row| match &row.values[0].value_data {
                Some(ValueData::I32Value(value)) => *value,
                _ => panic!("fixture built an i32 row"),
            })
            .collect()
    }

    #[tokio::test]
    async fn test_partition_attributed_bulk_requests_preserve_payload_and_owners() {
        let (manager, cache) = create_fixture().await;
        let table_info = cache.get(1).await.unwrap().unwrap();
        let (_, versions) = manager
            .find_table_partition_rule(&table_info)
            .await
            .unwrap();
        let partitioner = TablePartitioner::try_new(&manager, &table_info)
            .await
            .unwrap();
        let batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new("a", DataType::Int32, false)])),
            vec![Arc::new(Int32Array::from(vec![1, 20, 70, 1, 20, 70]))],
        )
        .unwrap();
        let region_one = Arc::new(WriteProgress::default());
        let region_two = Arc::new(WriteProgress::default());
        let region_three = Arc::new(WriteProgress::default());
        // Rows 0/3 select region 3, rows 1/4 region 2 and rows 2/5 region 1;
        // each region's rows are owned by the progress named after it.
        let attribution = attributed_rows(&[
            region_three.clone(),
            region_two.clone(),
            region_one.clone(),
            region_three.clone(),
            region_two.clone(),
            region_one.clone(),
        ]);
        let mut requests = partitioner
            .partition_attributed_bulk_requests(batch, true, attribution)
            .unwrap();
        requests.sort_by_key(|(request, _)| RegionId::from_u64(request.region_id).region_number());
        assert_eq!(requests.len(), 3);

        let expected = [[70, 70], [20, 20], [1, 1]];
        for (index, (request, attribution)) in requests.iter().enumerate() {
            let region = index as u32 + 1;
            assert_eq!(request.region_id, RegionId::new(1, region).as_u64());
            assert!(request.skip_wal);
            assert_eq!(
                request.partition_expr_version.map(|v| v.value),
                versions[&region]
            );
            assert_eq!(bulk_payload_values(request), expected[index].to_vec());
            assert_eq!(attribution.row_count(), 2);

            // Acknowledging this region advances only the owner of its rows.
            let before = [
                region_one.written(),
                region_two.written(),
                region_three.written(),
            ];
            attribution.record(2).unwrap();
            let after = [
                region_one.written(),
                region_two.written(),
                region_three.written(),
            ];
            for owner_index in 0..3 {
                let delta = after[owner_index] - before[owner_index];
                assert_eq!(delta, if owner_index == index { 2 } else { 0 });
            }
        }
        assert_eq!(region_one.written(), 2);
        assert_eq!(region_two.written(), 2);
        assert_eq!(region_three.written(), 2);
    }

    #[tokio::test]
    async fn test_partition_attributed_bulk_requests_skip_unselected_regions() {
        let (manager, cache) = create_fixture().await;
        let table_info = cache.get(1).await.unwrap().unwrap();
        let partitioner = TablePartitioner::try_new(&manager, &table_info)
            .await
            .unwrap();
        let batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new("a", DataType::Int32, false)])),
            vec![Arc::new(Int32Array::from(vec![1, 1, 20]))],
        )
        .unwrap();
        let high = Arc::new(WriteProgress::default());
        let low = Arc::new(WriteProgress::default());
        // Rows 0/1 select region 3 and row 2 selects region 2; region 1 selects
        // no row and must not produce an attribution.
        let attribution = attributed_rows(&[high.clone(), high.clone(), low.clone()]);
        let requests = partitioner
            .partition_attributed_bulk_requests(batch, true, attribution)
            .unwrap();

        let mut payloads = requests
            .iter()
            .map(|(request, attribution)| {
                let region = RegionId::from_u64(request.region_id).region_number();
                assert_eq!(attribution.row_count(), bulk_payload_values(request).len());
                (region, bulk_payload_values(request))
            })
            .collect::<Vec<_>>();
        payloads.sort_unstable();
        assert_eq!(payloads, [(2, vec![20]), (3, vec![1, 1])]);

        for (request, attribution) in &requests {
            assert!(request.skip_wal);
            attribution
                .record(attribution.try_row_count().unwrap())
                .unwrap();
        }
        assert_eq!(low.written(), 1);
        assert_eq!(high.written(), 2);
    }

    #[tokio::test]
    async fn test_partition_attributed_bulk_requests_preserve_mixed_ownership() {
        let (manager, cache) = create_fixture().await;
        let table_info = cache.get(1).await.unwrap().unwrap();
        let partitioner = TablePartitioner::try_new(&manager, &table_info)
            .await
            .unwrap();
        let batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new("a", DataType::Int32, false)])),
            vec![Arc::new(Int32Array::from(vec![1, 20, 70, 80, 30, 2]))],
        )
        .unwrap();
        let owner_a = Arc::new(WriteProgress::default());
        let owner_b = Arc::new(WriteProgress::default());
        // Values 70/80 route to region 1 and are untracked. The remaining
        // regions mix owners: 1/20 belong to A and 30/2 belong to B.
        let mut attribution = WriteAttribution::new(2, Some(Arc::clone(&owner_a)));
        attribution.extend(WriteAttribution::new(2, None));
        attribution.extend(WriteAttribution::new(2, Some(Arc::clone(&owner_b))));

        let mut requests = partitioner
            .partition_attributed_bulk_requests(batch, true, attribution)
            .unwrap();
        requests.sort_by_key(|(request, _)| RegionId::from_u64(request.region_id).region_number());
        assert_eq!(requests.len(), 3);

        let expected = [
            (vec![70, 80], false, [0, 0]),
            (vec![20, 30], true, [1, 1]),
            (vec![1, 2], true, [1, 1]),
        ];
        for (index, (request, attribution)) in requests.iter().enumerate() {
            let region = index as u32 + 1;
            assert_eq!(request.region_id, RegionId::new(1, region).as_u64());
            let payload = bulk_payload_values(request);
            assert_eq!(payload, expected[index].0);
            assert_eq!(attribution.row_count(), payload.len());
            assert_eq!(attribution.is_tracked(), expected[index].1);

            let before = [owner_a.written(), owner_b.written()];
            attribution.record(payload.len()).unwrap();
            let after = [owner_a.written(), owner_b.written()];
            assert_eq!(
                [after[0] - before[0], after[1] - before[1]],
                expected[index].2
            );
        }
        assert_eq!(owner_a.written(), 2);
        assert_eq!(owner_b.written(), 2);
    }

    #[tokio::test]
    async fn test_partition_attributed_bulk_requests_untracked_attribution_returns_default() {
        let (manager, cache) = create_fixture().await;
        let table_info = cache.get(1).await.unwrap().unwrap();
        let partitioner = TablePartitioner::try_new(&manager, &table_info)
            .await
            .unwrap();
        let values = vec![1, 20, 70, 80, 30, 2];
        let batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new("a", DataType::Int32, false)])),
            vec![Arc::new(Int32Array::from(values.clone()))],
        )
        .unwrap();
        let row_count = batch.num_rows();
        let mut requests = partitioner
            .partition_attributed_bulk_requests(batch, true, WriteAttribution::new(row_count, None))
            .unwrap();
        requests.sort_by_key(|(request, _)| RegionId::from_u64(request.region_id).region_number());
        assert_eq!(requests.len(), 3);

        let expected = [
            (RegionId::new(1, 1), vec![70, 80]),
            (RegionId::new(1, 2), vec![20, 30]),
            (RegionId::new(1, 3), vec![1, 2]),
        ];
        let mut assigned = Vec::new();
        for (request, attribution) in &requests {
            let index = expected
                .iter()
                .position(|(region, _)| region.as_u64() == request.region_id)
                .expect("unexpected region");
            assert!(request.skip_wal);
            let payload = bulk_payload_values(request);
            assert_eq!(payload, expected[index].1);
            assigned.extend(payload);

            assert!(!attribution.is_tracked());
            assert_eq!(attribution.row_count(), 0);
            attribution.record(expected[index].1.len()).unwrap();
            assert!(!attribution.is_tracked());
            assert_eq!(attribution.row_count(), 0);
        }

        assigned.sort_unstable();
        let mut expected_values = values;
        expected_values.sort_unstable();
        assert_eq!(assigned, expected_values);
    }

    #[tokio::test]
    async fn test_partition_attributed_bulk_requests_rejects_fewer_attribution_rows() {
        let (manager, cache) = create_fixture().await;
        let table_info = cache.get(1).await.unwrap().unwrap();
        let partitioner = TablePartitioner::try_new(&manager, &table_info)
            .await
            .unwrap();
        let batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new("a", DataType::Int32, false)])),
            vec![Arc::new(Int32Array::from(vec![1, 20]))],
        )
        .unwrap();
        let progress = Arc::new(WriteProgress::default());

        let error = partitioner
            .partition_attributed_bulk_requests(
                batch,
                true,
                WriteAttribution::new(1, Some(Arc::clone(&progress))),
            )
            .expect_err("expected partition to reject fewer attribution rows");

        assert!(
            matches!(error, Error::Unexpected { .. }),
            "unexpected error: {error}"
        );
        assert_eq!(progress.written(), 0);
    }

    #[tokio::test]
    async fn test_partition_attributed_bulk_requests_rejects_more_attribution_rows() {
        let (manager, cache) = create_fixture().await;
        let table_info = cache.get(1).await.unwrap().unwrap();
        let partitioner = TablePartitioner::try_new(&manager, &table_info)
            .await
            .unwrap();
        let batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new("a", DataType::Int32, false)])),
            vec![Arc::new(Int32Array::from(vec![1, 20]))],
        )
        .unwrap();
        let progress = Arc::new(WriteProgress::default());

        let error = partitioner
            .partition_attributed_bulk_requests(
                batch,
                true,
                WriteAttribution::new(3, Some(Arc::clone(&progress))),
            )
            .expect_err("expected partition to reject more attribution rows");

        assert!(
            matches!(error, Error::Unexpected { .. }),
            "unexpected error: {error}"
        );
        assert_eq!(progress.written(), 0);
    }

    #[tokio::test]
    async fn test_partition_attributed_bulk_requests_rejects_non_empty_attribution_for_empty_batch()
    {
        let (manager, cache) = create_fixture().await;
        let table_info = cache.get(1).await.unwrap().unwrap();
        let partitioner = TablePartitioner::try_new(&manager, &table_info)
            .await
            .unwrap();
        let batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new("a", DataType::Int32, false)])),
            vec![Arc::new(Int32Array::from(Vec::<i32>::new()))],
        )
        .unwrap();
        let progress = Arc::new(WriteProgress::default());

        let error = partitioner
            .partition_attributed_bulk_requests(
                batch,
                true,
                WriteAttribution::new(1, Some(Arc::clone(&progress))),
            )
            .expect_err("expected partition to reject non-empty attribution for empty batch");

        assert!(
            matches!(error, Error::Unexpected { .. }),
            "unexpected error: {error}"
        );
        assert_eq!(progress.written(), 0);
    }

    #[tokio::test]
    async fn test_partition_attributed_bulk_requests_rejects_overflowing_attribution() {
        let (manager, cache) = create_fixture().await;
        let table_info = cache.get(1).await.unwrap().unwrap();
        let partitioner = TablePartitioner::try_new(&manager, &table_info)
            .await
            .unwrap();
        let batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new("a", DataType::Int32, false)])),
            vec![Arc::new(Int32Array::from(vec![1]))],
        )
        .unwrap();
        let progress = Arc::new(WriteProgress::default());
        let mut attribution = WriteAttribution::new(usize::MAX, Some(Arc::clone(&progress)));
        attribution.extend(WriteAttribution::new(1, Some(Arc::clone(&progress))));

        let error = partitioner
            .partition_attributed_bulk_requests(batch, true, attribution)
            .expect_err("expected partition to reject overflowing attribution");

        assert_external_unexpected_attribution_error(&error);
        assert_eq!(progress.written(), 0);
    }

    #[tokio::test]
    async fn test_rebuild_attributed_bulk_insert_repartitions_payload_and_owners() {
        let (manager, cache) = create_fixture().await;
        let table_info = cache.get(1).await.unwrap().unwrap();
        let (_, versions) = manager
            .find_table_partition_rule(&table_info)
            .await
            .unwrap();
        let partitioner = TablePartitioner::try_new(&manager, &table_info)
            .await
            .unwrap();
        let region_one = Arc::new(WriteProgress::default());
        let region_two = Arc::new(WriteProgress::default());
        let region_three = Arc::new(WriteProgress::default());
        // The stale route carries all three rows: 1 selects region 3, 20 region
        // 2 and 70 region 1.
        let attribution =
            attributed_rows(&[region_three.clone(), region_two.clone(), region_one.clone()]);
        let request = build_bulk_request(99, Some(0), vec![1, 20, 70]);
        let header = request.header.clone();
        let mut rebuilt = partitioner
            .rebuild_attributed_write_with_notification(request, &table_info, attribution, None)
            .unwrap();
        rebuilt.sort_by_key(|(request, _, _)| match &request.body {
            Some(Body::BulkInsert(bulk)) => RegionId::from_u64(bulk.region_id).region_number(),
            _ => u32::MAX,
        });
        assert_eq!(rebuilt.len(), 3);

        let expected = [70, 20, 1];
        for (index, (request, attribution, _)) in rebuilt.iter().enumerate() {
            let region = index as u32 + 1;
            assert_eq!(request.header, header);
            let Some(Body::BulkInsert(bulk)) = request.body.as_ref() else {
                panic!("expected bulk insert")
            };
            assert_eq!(bulk.region_id, RegionId::new(1, region).as_u64());
            assert_eq!(
                bulk.partition_expr_version.map(|v| v.value),
                versions[&region]
            );
            assert!(bulk.skip_wal);
            assert_eq!(bulk.aligned_schema_version, None);
            assert_eq!(bulk_payload_values(bulk), vec![expected[index]]);
            assert_eq!(attribution.row_count(), 1);

            // Repartitioning keeps each row's owner attached to its region.
            let before = [
                region_one.written(),
                region_two.written(),
                region_three.written(),
            ];
            attribution.record(1).unwrap();
            let after = [
                region_one.written(),
                region_two.written(),
                region_three.written(),
            ];
            for owner_index in 0..3 {
                let delta = after[owner_index] - before[owner_index];
                assert_eq!(delta, if owner_index == index { 1 } else { 0 });
            }
        }
        assert_eq!(region_one.written(), 1);
        assert_eq!(region_two.written(), 1);
        assert_eq!(region_three.written(), 1);
    }

    #[tokio::test]
    async fn test_rebuild_attributed_bulk_insert_preserves_mixed_ownership() {
        let (manager, cache) = create_fixture().await;
        let table_info = cache.get(1).await.unwrap().unwrap();
        let (_, versions) = manager
            .find_table_partition_rule(&table_info)
            .await
            .unwrap();
        let partitioner = TablePartitioner::try_new(&manager, &table_info)
            .await
            .unwrap();
        let owner_a = Arc::new(WriteProgress::default());
        let owner_b = Arc::new(WriteProgress::default());
        let owner_c = Arc::new(WriteProgress::default());
        // The payload order alternates tracked and untracked rows so every
        // target region receives one of each after the route refresh.
        let mut attribution = WriteAttribution::new(1, Some(Arc::clone(&owner_a)));
        attribution.extend(WriteAttribution::new(1, None));
        attribution.extend(WriteAttribution::new(1, Some(Arc::clone(&owner_b))));
        attribution.extend(WriteAttribution::new(1, None));
        attribution.extend(WriteAttribution::new(1, Some(Arc::clone(&owner_c))));
        attribution.extend(WriteAttribution::new(1, None));
        let request = build_bulk_request(99, Some(0), vec![70, 1, 20, 80, 2, 30]);
        let header = request.header.clone();

        let mut rebuilt = partitioner
            .rebuild_attributed_write_with_notification(request, &table_info, attribution, None)
            .unwrap();
        rebuilt.sort_by_key(|(request, _, _)| match &request.body {
            Some(Body::BulkInsert(bulk)) => RegionId::from_u64(bulk.region_id).region_number(),
            _ => u32::MAX,
        });
        assert_eq!(rebuilt.len(), 3);

        let expected = [
            (vec![70, 80], [Some(0), None]),
            (vec![20, 30], [Some(1), None]),
            (vec![1, 2], [None, Some(2)]),
        ];
        for (index, (request, attribution, _)) in rebuilt.iter().enumerate() {
            let region = index as u32 + 1;
            assert_eq!(request.header, header);
            let Some(Body::BulkInsert(bulk)) = request.body.as_ref() else {
                panic!("expected bulk insert")
            };
            assert_eq!(bulk.region_id, RegionId::new(1, region).as_u64());
            assert_eq!(
                bulk.partition_expr_version.map(|v| v.value),
                versions[&region]
            );
            assert!(bulk.skip_wal);
            assert_eq!(bulk.aligned_schema_version, None);
            let payload = bulk_payload_values(bulk);
            assert_eq!(payload, expected[index].0);
            assert_eq!(attribution.row_count(), payload.len());
            assert!(attribution.is_tracked());

            // Filter one row at a time to verify each row keeps its owner in
            // payload order.
            for (row_index, expected_owner) in expected[index].1.iter().enumerate() {
                let mut selected = vec![false; payload.len()];
                selected[row_index] = true;
                let mask = RegionMask::from(BooleanArray::from(selected));
                let row_attribution = attribution.filter(&mask).unwrap();
                assert_eq!(row_attribution.row_count(), 1);
                assert_eq!(row_attribution.is_tracked(), expected_owner.is_some());

                let before = [owner_a.written(), owner_b.written(), owner_c.written()];
                row_attribution.record(1).unwrap();
                let after = [owner_a.written(), owner_b.written(), owner_c.written()];
                let mut expected_delta = [0; 3];
                if let Some(owner) = expected_owner {
                    expected_delta[*owner] = 1;
                }
                assert_eq!(
                    [
                        after[0] - before[0],
                        after[1] - before[1],
                        after[2] - before[2],
                    ],
                    expected_delta
                );
            }
        }
        assert_eq!(owner_a.written(), 1);
        assert_eq!(owner_b.written(), 1);
        assert_eq!(owner_c.written(), 1);
    }

    /// Rebuilds a stale three-row insert or delete through the real
    /// partitioner and checks that every rebuilt request keeps exactly its own
    /// rows under the original single owner.
    async fn assert_rebuild_attributed_rows_preserves_ownership(insert: bool) {
        let (manager, cache) = create_fixture().await;
        let table_info = cache.get(1).await.unwrap().unwrap();
        let (_, versions) = manager
            .find_table_partition_rule(&table_info)
            .await
            .unwrap();
        let partitioner = TablePartitioner::try_new(&manager, &table_info)
            .await
            .unwrap();
        let progress = Arc::new(WriteProgress::default());
        // The stale route names region 99 at version 0, so the rebuild must
        // replace both the region and the partition-expression version.
        let request = build_row_request(build_rows(&[1, 20, 70]), insert, 99, Some(0));

        let rebuilt = partitioner
            .rebuild_attributed_write_with_notification(
                request,
                &table_info,
                WriteAttribution::new(3, Some(Arc::clone(&progress))),
                None,
            )
            .unwrap();

        assert_eq!(rebuilt.len(), 3);
        let mut routed = Vec::new();
        for (request, attribution, _) in &rebuilt {
            let (id, version, rows) = row_request_parts(request);
            let region = RegionId::from_u64(id).region_number();
            assert_eq!(version, versions[&region]);
            assert!(attribution.is_tracked());
            assert_eq!(attribution.row_count(), rows.rows.len());
            let value = match &rows.rows[0].values[0].value_data {
                Some(ValueData::I32Value(value)) => *value,
                _ => panic!("fixture built an i32 row"),
            };
            routed.push((region, rows.rows.len(), value));
        }
        routed.sort_unstable();
        // Each input row is owned once, by the region the rule routed it to.
        assert_eq!(routed, [(1, 1, 70), (2, 1, 20), (3, 1, 1)]);

        for (request, attribution, _) in rebuilt {
            attribution
                .record(write_request::write_row_count(&request))
                .unwrap();
        }
        // The rebuilt attributions all kept the original owner, and the
        // acknowledgements add up to exactly the original three rows.
        assert_eq!(progress.written(), 3);
    }

    #[tokio::test]
    async fn test_rebuild_attributed_insert_preserves_row_ownership() {
        assert_rebuild_attributed_rows_preserves_ownership(true).await;
    }

    #[tokio::test]
    async fn test_rebuild_attributed_delete_preserves_row_ownership() {
        assert_rebuild_attributed_rows_preserves_ownership(false).await;
    }

    /// Rebuilds a stale three-row insert or delete whose tracked attribution
    /// has fewer or more rows than the payload, and verifies that the original
    /// row-count check rejects both directions without advancing its owner.
    async fn assert_rebuild_attributed_rows_rejects_row_count_mismatch(insert: bool) {
        let (manager, cache) = create_fixture().await;
        let table_info = cache.get(1).await.unwrap().unwrap();
        let partitioner = TablePartitioner::try_new(&manager, &table_info)
            .await
            .unwrap();

        for attribution_rows in [2, 4] {
            let progress = Arc::new(WriteProgress::default());
            let request = build_row_request(build_rows(&[1, 20, 70]), insert, 99, Some(0));

            let error = match partitioner.rebuild_attributed_write_with_notification(
                request,
                &table_info,
                WriteAttribution::new(attribution_rows, Some(Arc::clone(&progress))),
                None,
            ) {
                Ok(_) => panic!("expected rebuild to reject mismatched attribution row count"),
                Err(error) => error,
            };

            assert_rebuild_attribution_row_count_mismatch(&error, attribution_rows, 3);
            assert_eq!(progress.written(), 0);
        }
    }

    #[tokio::test]
    async fn test_rebuild_attributed_insert_rejects_attribution_row_count_mismatch() {
        assert_rebuild_attributed_rows_rejects_row_count_mismatch(true).await;
    }

    #[tokio::test]
    async fn test_rebuild_attributed_delete_rejects_attribution_row_count_mismatch() {
        assert_rebuild_attributed_rows_rejects_row_count_mismatch(false).await;
    }

    #[tokio::test]
    async fn test_rebuild_attributed_write_rejects_overflowing_attribution() {
        let (manager, cache) = create_fixture().await;
        let table_info = cache.get(1).await.unwrap().unwrap();
        let partitioner = TablePartitioner::try_new(&manager, &table_info)
            .await
            .unwrap();

        for insert in [true, false] {
            let progress = Arc::new(WriteProgress::default());
            let mut attribution = WriteAttribution::new(usize::MAX, Some(Arc::clone(&progress)));
            attribution.extend(WriteAttribution::new(1, Some(Arc::clone(&progress))));
            let request = build_row_request(build_rows(&[1, 20, 70]), insert, 99, Some(0));

            let error = match partitioner.rebuild_attributed_write_with_notification(
                request,
                &table_info,
                attribution,
                None,
            ) {
                Ok(_) => panic!("expected rebuild to reject overflowing attribution"),
                Err(error) => error,
            };

            let violation = assert_external_unexpected_attribution_error(&error);
            assert!(
                violation.to_string().contains("overflows"),
                "expected attribution overflow error, got: {violation}"
            );
            assert_eq!(progress.written(), 0);
        }
    }

    #[tokio::test]
    async fn test_rebuild_attributed_bulk_insert_rejects_overflowing_attribution() {
        let (manager, cache) = create_fixture().await;
        let table_info = cache.get(1).await.unwrap().unwrap();
        let partitioner = TablePartitioner::try_new(&manager, &table_info)
            .await
            .unwrap();
        let progress = Arc::new(WriteProgress::default());
        let mut attribution = WriteAttribution::new(usize::MAX, Some(Arc::clone(&progress)));
        attribution.extend(WriteAttribution::new(1, Some(Arc::clone(&progress))));
        // The stale region and partition version require a route refresh, so
        // only the attribution row-count check can stop this rebuild.
        let request = build_bulk_request(99, Some(0), vec![1, 20, 70]);

        let error = match partitioner.rebuild_attributed_write_with_notification(
            request,
            &table_info,
            attribution,
            None,
        ) {
            Ok(_) => panic!("expected rebuild to reject overflowing attribution"),
            Err(error) => error,
        };

        let violation = assert_external_unexpected_attribution_error(&error);
        assert!(
            violation
                .to_string()
                .contains("Write attribution row count overflows usize"),
            "expected attribution overflow error, got: {violation}"
        );
        assert_eq!(progress.written(), 0);
    }

    /// Rebuilds a stale six-row insert or delete through the real partitioner
    /// with one attribution span owned by a single progress owner. The
    /// multi-region route refresh must preserve payload order and ownership,
    /// and each rebuilt request must keep its own rows and acknowledge only
    /// those rows to the shared owner.
    async fn assert_rebuild_attributed_rows_preserves_single_span_owner_across_route_refresh(
        insert: bool,
    ) {
        let (manager, cache) = create_fixture().await;
        let table_info = cache.get(1).await.unwrap().unwrap();
        let (_, versions) = manager
            .find_table_partition_rule(&table_info)
            .await
            .unwrap();
        let partitioner = TablePartitioner::try_new(&manager, &table_info)
            .await
            .unwrap();
        let progress = Arc::new(WriteProgress::default());
        // Values are distinct and interleaved by destination region, so losing,
        // duplicating or reordering rows within a region is observable.
        let request = build_row_request(build_rows(&[70, 1, 20, 80, 2, 30]), insert, 99, Some(0));
        let header = request.header.clone();
        let original_rows = write_request::write_row_count(&request);
        let attribution = WriteAttribution::new(original_rows, Some(Arc::clone(&progress)));
        assert_eq!(original_rows, 6);
        assert_eq!(original_rows, attribution.row_count());

        let rebuilt = partitioner
            .rebuild_attributed_write_with_notification(request, &table_info, attribution, None)
            .unwrap();

        assert_eq!(rebuilt.len(), 3);
        let mut routed = Vec::new();
        for (request, attribution, _) in &rebuilt {
            assert_eq!(request.header, header);
            let (id, version, rows) = row_request_parts(request);
            let region_id = RegionId::from_u64(id);
            assert_eq!(region_id.table_id(), 1);
            let region = region_id.region_number();
            assert_eq!(version, versions[&region]);
            assert!(attribution.is_tracked());
            assert_eq!(attribution.row_count(), rows.rows.len());
            let values = row_values(rows);
            let before = progress.written();
            attribution.record(values.len()).unwrap();
            assert_eq!(progress.written(), before + values.len() as u64);
            routed.push((region, values));
        }
        routed.sort_by_key(|(region, _)| *region);
        assert_eq!(
            routed,
            vec![(1, vec![70, 80]), (2, vec![20, 30]), (3, vec![1, 2]),]
        );
        assert_eq!(progress.written(), original_rows as u64);
    }

    #[tokio::test]
    async fn test_rebuild_attributed_insert_preserves_single_span_owner_across_route_refresh() {
        assert_rebuild_attributed_rows_preserves_single_span_owner_across_route_refresh(true).await;
    }

    #[tokio::test]
    async fn test_rebuild_attributed_delete_preserves_single_span_owner_across_route_refresh() {
        assert_rebuild_attributed_rows_preserves_single_span_owner_across_route_refresh(false)
            .await;
    }

    /// Rebuilds a stale three-row insert or delete carrying two owners. Direct
    /// row writes carry no row mask, so shared ownership cannot be
    /// repartitioned and the rebuild must fail without acknowledging rows.
    async fn assert_rebuild_attributed_rows_rejects_multiple_owners(insert: bool) {
        let (manager, cache) = create_fixture().await;
        let table_info = cache.get(1).await.unwrap().unwrap();
        let partitioner = TablePartitioner::try_new(&manager, &table_info)
            .await
            .unwrap();
        let first = Arc::new(WriteProgress::default());
        let second = Arc::new(WriteProgress::default());
        let mut attribution = WriteAttribution::new(2, Some(Arc::clone(&first)));
        attribution.extend(WriteAttribution::new(1, Some(Arc::clone(&second))));
        let request = build_row_request(build_rows(&[1, 20, 70]), insert, 99, Some(0));

        let error = partitioner
            .rebuild_attributed_write_with_notification(request, &table_info, attribution, None)
            .err()
            .expect("expected the rebuild to reject shared ownership");
        assert_external_unexpected_attribution_error(&error);
        assert_eq!(first.written(), 0);
        assert_eq!(second.written(), 0);
    }

    #[tokio::test]
    async fn test_rebuild_attributed_insert_rejects_multiple_owners() {
        assert_rebuild_attributed_rows_rejects_multiple_owners(true).await;
    }

    #[tokio::test]
    async fn test_rebuild_attributed_delete_rejects_multiple_owners() {
        assert_rebuild_attributed_rows_rejects_multiple_owners(false).await;
    }

    #[tokio::test]
    async fn test_rebuild_attributed_unchanged_route_preserves_ownership() {
        let (manager, cache) = create_fixture().await;
        let table_info = cache.get(1).await.unwrap().unwrap();
        let (_, versions) = manager
            .find_table_partition_rule(&table_info)
            .await
            .unwrap();
        let partitioner = TablePartitioner::try_new(&manager, &table_info)
            .await
            .unwrap();

        for insert in [true, false] {
            let progress = Arc::new(WriteProgress::default());
            let request = build_row_request(build_rows(&[70, 70, 70]), insert, 1, versions[&1]);
            let rebuilt = partitioner
                .rebuild_attributed_write_with_notification(
                    request,
                    &table_info,
                    WriteAttribution::new(3, Some(Arc::clone(&progress))),
                    None,
                )
                .unwrap();

            assert_eq!(rebuilt.len(), 1);
            let (request, attribution, _) = &rebuilt[0];
            let (region_id, version, rows) = row_request_parts(request);
            assert_eq!(region_id, RegionId::new(1, 1).as_u64());
            assert_eq!(version, versions[&1]);
            assert_eq!(rows.rows.len(), 3);
            assert!(attribution.is_tracked());
            assert_eq!(attribution.row_count(), 3);
            attribution.record(3).unwrap();
            assert_eq!(progress.written(), 3);
        }

        let progress = Arc::new(WriteProgress::default());
        let request = build_bulk_request(1, versions[&1], vec![70, 70, 70]);
        let rebuilt = partitioner
            .rebuild_attributed_write_with_notification(
                request,
                &table_info,
                WriteAttribution::new(3, Some(Arc::clone(&progress))),
                None,
            )
            .unwrap();

        assert_eq!(rebuilt.len(), 1);
        let (request, attribution, _) = &rebuilt[0];
        let Some(Body::BulkInsert(bulk)) = request.body.as_ref() else {
            panic!("expected bulk insert")
        };
        assert_eq!(bulk.region_id, RegionId::new(1, 1).as_u64());
        assert_eq!(bulk_payload_values(bulk), vec![70, 70, 70]);
        assert!(attribution.is_tracked());
        assert_eq!(attribution.row_count(), 3);
        attribution.record(3).unwrap();
        assert_eq!(progress.written(), 3);
    }

    #[tokio::test]
    async fn test_rebuild_attributed_bulk_insert_rejects_row_count_mismatch() {
        let (manager, cache) = create_fixture().await;
        let table_info = cache.get(1).await.unwrap().unwrap();
        let partitioner = TablePartitioner::try_new(&manager, &table_info)
            .await
            .unwrap();

        for attribution_rows in [2, 4] {
            let progress = Arc::new(WriteProgress::default());
            // A stale region/version requires route rebuilding; the original
            // payload row count must match the tracked attribution first.
            let request = build_bulk_request(99, Some(0), vec![1, 20, 70]);

            let error = match partitioner.rebuild_attributed_write_with_notification(
                request,
                &table_info,
                WriteAttribution::new(attribution_rows, Some(Arc::clone(&progress))),
                None,
            ) {
                Ok(_) => panic!("expected rebuild to reject mismatched attribution row count"),
                Err(error) => error,
            };

            assert_rebuild_attribution_row_count_mismatch(&error, attribution_rows, 3);
            assert_eq!(progress.written(), 0);
        }
    }

    #[tokio::test]
    async fn test_rebuild_attributed_untracked_request_stays_untracked() {
        let (manager, cache) = create_fixture().await;
        let table_info = cache.get(1).await.unwrap().unwrap();
        let partitioner = TablePartitioner::try_new(&manager, &table_info)
            .await
            .unwrap();
        let request = build_row_request(build_rows(&[1, 20, 70]), true, 99, Some(0));

        let rebuilt = partitioner
            .rebuild_attributed_write_with_notification(
                request,
                &table_info,
                WriteAttribution::new(3, None),
                None,
            )
            .unwrap();

        assert_eq!(rebuilt.len(), 3);
        let mut row_count = 0;
        for (request, attribution, _) in &rebuilt {
            assert!(!attribution.is_tracked());
            let (_, _, rows) = row_request_parts(request);
            row_count += rows.rows.len();
        }
        assert_eq!(row_count, 3);
    }

    #[tokio::test]
    async fn test_rebuild_attributed_untracked_delete_stays_untracked() {
        let (manager, cache) = create_fixture().await;
        let table_info = cache.get(1).await.unwrap().unwrap();
        let (_, versions) = manager
            .find_table_partition_rule(&table_info)
            .await
            .unwrap();
        let partitioner = TablePartitioner::try_new(&manager, &table_info)
            .await
            .unwrap();
        let request = build_row_request(build_rows(&[70, 1, 20, 80, 2, 30]), false, 99, Some(0));
        let header = request.header.clone();

        let rebuilt = partitioner
            .rebuild_attributed_write_with_notification(
                request,
                &table_info,
                WriteAttribution::new(6, None),
                None,
            )
            .unwrap();

        assert_eq!(rebuilt.len(), 3);
        let mut routed = Vec::new();
        for (request, attribution, _) in &rebuilt {
            assert_eq!(request.header, header);
            assert!(
                matches!(request.body.as_ref(), Some(Body::Deletes(_))),
                "untracked delete rebuild must stay a delete"
            );
            assert!(!attribution.is_tracked());
            assert_eq!(attribution.row_count(), 0);
            let (id, version, rows) = row_request_parts(request);
            let region_id = RegionId::from_u64(id);
            assert_eq!(region_id.table_id(), 1);
            let region = region_id.region_number();
            assert_eq!(version, versions[&region]);
            routed.push((region, row_values(rows)));
        }
        routed.sort_by_key(|(region, _)| *region);
        assert_eq!(
            routed,
            vec![(1, vec![70, 80]), (2, vec![20, 30]), (3, vec![1, 2]),]
        );
    }

    #[tokio::test]
    async fn test_rebuild_attributed_untracked_bulk_insert_stays_untracked() {
        let (manager, cache) = create_fixture().await;
        let table_info = cache.get(1).await.unwrap().unwrap();
        let (_, versions) = manager
            .find_table_partition_rule(&table_info)
            .await
            .unwrap();
        let partitioner = TablePartitioner::try_new(&manager, &table_info)
            .await
            .unwrap();
        let request = build_bulk_request(99, Some(0), vec![70, 1, 20, 80, 2, 30]);
        let header = request.header.clone();

        let rebuilt = partitioner
            .rebuild_attributed_write_with_notification(
                request,
                &table_info,
                WriteAttribution::new(6, None),
                None,
            )
            .unwrap();

        assert_eq!(rebuilt.len(), 3);
        let mut routed = Vec::new();
        for (request, attribution, _) in &rebuilt {
            assert_eq!(request.header, header);
            assert!(!attribution.is_tracked());
            assert_eq!(attribution.row_count(), 0);
            let Some(Body::BulkInsert(bulk)) = request.body.as_ref() else {
                panic!("expected bulk insert")
            };
            let region_id = RegionId::from_u64(bulk.region_id);
            assert_eq!(region_id.table_id(), 1);
            let region = region_id.region_number();
            assert_eq!(
                bulk.partition_expr_version.map(|v| v.value),
                versions[&region]
            );
            assert!(bulk.skip_wal);
            assert_eq!(bulk.aligned_schema_version, None);
            let Some(bulk_insert_request::Body::ArrowIpc(ipc)) = &bulk.body else {
                panic!("expected Arrow IPC")
            };
            assert!(!ipc.schema.is_empty());
            assert!(!ipc.data_header.is_empty());
            assert!(!ipc.payload.is_empty());
            let batch = decode_ipc(ipc);
            assert_eq!(batch.schema().field(0).name(), "a");
            assert_eq!(batch.schema().field(0).data_type(), &DataType::Int32);
            let values = batch
                .column(0)
                .as_any()
                .downcast_ref::<Int32Array>()
                .unwrap()
                .values()
                .to_vec();
            routed.push((region, values));
        }
        routed.sort_by_key(|(region, _)| *region);
        assert_eq!(
            routed,
            vec![(1, vec![70, 80]), (2, vec![20, 30]), (3, vec![1, 2]),]
        );
    }
}
