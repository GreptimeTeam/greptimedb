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

mod alter;
mod bulk_insert;
mod catchup;
mod close;
mod create;
#[cfg(test)]
mod ddl_durability_test;
mod drop;
mod encoded_columns;
mod flush;
mod open;
mod options;
mod put;
mod read;
mod region_metadata;
mod staging;
pub(crate) mod state;
mod sync;

use std::any::Any;
use std::collections::HashMap;
use std::sync::{Arc, RwLock};
use std::time::Instant;

use api::region::RegionResponse;
use async_trait::async_trait;
use common_error::ext::{BoxedError, ErrorExt};
use common_error::status_code::StatusCode;
use common_runtime::RepeatedTask;
use common_telemetry::error;
use mito_codec::tsid::TsidHash;
use mito2::engine::MitoEngine;
#[cfg(feature = "enterprise")]
use mito2::sst::index::kind::ExtensionIndexKind;
pub(crate) use options::IndexOptions;
use snafu::{OptionExt, ResultExt};
pub(crate) use state::MetricEngineState;
use store_api::logstore::EntryId;
use store_api::metadata::RegionMetadataRef;
use store_api::metric_engine_consts::METRIC_ENGINE_NAME;
use store_api::region_engine::{
    BatchResponses, RegionEngine, RegionRole, RegionScannerRef, RegionStatistic,
    RemapManifestsRequest, RemapManifestsResponse, SetRegionRoleStateResponse,
    SetRegionRoleStateSuccess, SettableRegionRoleState, SyncRegionFromRequest,
    SyncRegionFromResponse,
};
use store_api::region_request::{
    AffectedRows, BatchRegionDdlRequest, RegionCatchupRequest, RegionCloseRequest,
    RegionOpenRequest, RegionPutRequest, RegionRequest, RegionTruncateRequest,
};
use store_api::storage::{RegionId, ScanRequest, SequenceNumber};

use crate::config::EngineConfig;
use crate::data_region::DataRegion;
use crate::engine::region_metadata::ColumnMetadataInterner;
use crate::error::{
    self, Error, PhysicalRegionNotFoundSnafu, Result, StartRepeatedTaskSnafu,
    UnsupportedRegionRequestSnafu, UnsupportedRemapManifestsRequestSnafu,
};
use crate::metadata_region::MetadataRegion;
use crate::repeated_task::FlushMetadataRegionTask;
use crate::row_modifier::RowModifier;
use crate::utils::{self, RegionLockLease, RegionLockRegistry};

#[cfg_attr(doc, aquamarine::aquamarine)]
/// # Metric Engine
///
/// ## Regions
///
/// Regions in this metric engine has several roles. There is `PhysicalRegion`,
/// which refer to the region that actually stores the data. And `LogicalRegion`
/// that is "simulated" over physical regions. Each logical region is associated
/// with one physical region group, which is a group of two physical regions.
/// Their relationship is illustrated below:
///
/// ```mermaid
/// erDiagram
///     LogicalRegion ||--o{ PhysicalRegionGroup : corresponds
///     PhysicalRegionGroup ||--|| DataRegion : contains
///     PhysicalRegionGroup ||--|| MetadataRegion : contains
/// ```
///
/// Metric engine uses two region groups. One is for data region
/// ([METRIC_DATA_REGION_GROUP](crate::consts::METRIC_DATA_REGION_GROUP)), and the
/// other is for metadata region ([METRIC_METADATA_REGION_GROUP](crate::consts::METRIC_METADATA_REGION_GROUP)).
/// From the definition of [`RegionId`], we can convert between these two physical
/// region ids easily. Thus in the code base we usually refer to one "physical
/// region id", and convert it to the other one when necessary.
///
/// The logical region, in contrast, is a virtual region. It doesn't has dedicated
/// storage or region group. Only a region id that is allocated by meta server.
/// And all other things is shared with other logical region that are associated
/// with the same physical region group.
///
/// For more document about physical regions, please refer to [`MetadataRegion`]
/// and [`DataRegion`].
///
/// ## Operations
///
/// Both physical and logical region are accessible to user. But the operation
/// they support are different. List below:
///
/// | Operations | Logical Region | Physical Region |
/// | ---------- | -------------- | --------------- |
/// |   Create   |       ✅        |        ✅        |
/// |    Drop    |       ✅        |        ❓*       |
/// |   Write    |       ✅        |        ❌        |
/// |    Read    |       ✅        |        ✅        |
/// |   Close    |       ✅        |        ✅        |
/// |    Open    |       ✅        |        ✅        |
/// |   Alter    |       ✅        |        ❓*       |
///
/// *: Physical region can be dropped only when all related logical regions are dropped.
/// *: Alter: Physical regions only support altering region options.
///
/// ## Internal Columns
///
/// The physical data region contains two internal columns. Should
/// mention that "internal" here is for metric engine itself. Mito
/// engine will add it's internal columns to the region as well.
///
/// Their column id is registered in [`ReservedColumnId`]. And column name is
/// defined in [`DATA_SCHEMA_TSID_COLUMN_NAME`] and [`DATA_SCHEMA_TABLE_ID_COLUMN_NAME`].
///
/// Tsid is generated by hashing all tags. And table id is retrieved from logical region
/// id to distinguish data from different logical tables.
#[derive(Clone)]
pub struct MetricEngine {
    inner: Arc<MetricEngineInner>,
}

#[async_trait]
impl RegionEngine for MetricEngine {
    /// Name of this engine
    fn name(&self) -> &str {
        METRIC_ENGINE_NAME
    }

    async fn handle_batch_open_requests(
        &self,
        parallelism: usize,
        requests: Vec<(RegionId, RegionOpenRequest)>,
    ) -> Result<BatchResponses, BoxedError> {
        self.inner
            .handle_batch_open_requests(parallelism, requests)
            .await
            .map_err(BoxedError::new)
    }

    async fn handle_batch_catchup_requests(
        &self,
        parallelism: usize,
        requests: Vec<(RegionId, RegionCatchupRequest)>,
    ) -> Result<BatchResponses, BoxedError> {
        self.inner
            .handle_batch_catchup_requests(parallelism, requests)
            .await
            .map_err(BoxedError::new)
    }

    async fn handle_batch_ddl_requests(
        &self,
        batch_request: BatchRegionDdlRequest,
    ) -> Result<RegionResponse, BoxedError> {
        match batch_request {
            BatchRegionDdlRequest::Create(requests) => {
                let mut extension_return_value = HashMap::new();
                let rows = self
                    .inner
                    .create_regions(requests, &mut extension_return_value)
                    .await
                    .map_err(BoxedError::new)?;

                Ok(RegionResponse {
                    affected_rows: rows,
                    extensions: extension_return_value,
                    metadata: Vec::new(),
                    sketch: None,
                })
            }
            BatchRegionDdlRequest::Alter(requests) => {
                let mut extension_return_value = HashMap::new();
                let rows = self
                    .inner
                    .alter_regions(requests, &mut extension_return_value)
                    .await
                    .map_err(BoxedError::new)?;

                Ok(RegionResponse {
                    affected_rows: rows,
                    extensions: extension_return_value,
                    metadata: Vec::new(),
                    sketch: None,
                })
            }
            BatchRegionDdlRequest::Drop(requests) => {
                self.handle_requests(
                    requests
                        .into_iter()
                        .map(|(region_id, req)| (region_id, RegionRequest::Drop(req))),
                )
                .await
            }
        }
    }

    /// Handles non-query request to the region. Returns the count of affected rows.
    async fn handle_request(
        &self,
        region_id: RegionId,
        request: RegionRequest,
    ) -> Result<RegionResponse, BoxedError> {
        let mut extension_return_value = HashMap::new();

        let result = match request {
            RegionRequest::EnterStaging(_) => {
                if self.inner.is_physical_region(region_id) {
                    self.handle_enter_staging_request(region_id, request).await
                } else {
                    UnsupportedRegionRequestSnafu { request }.fail()
                }
            }
            RegionRequest::ApplyStagingManifest(_) => {
                if self.inner.is_physical_region(region_id) {
                    return self.inner.mito.handle_request(region_id, request).await;
                } else {
                    UnsupportedRegionRequestSnafu { request }.fail()
                }
            }
            RegionRequest::Put(put) => self.inner.put_region(region_id, put).await,
            RegionRequest::Create(create) => {
                self.inner
                    .create_regions(vec![(region_id, create)], &mut extension_return_value)
                    .await
            }
            RegionRequest::Drop(drop) => self.inner.drop_region(region_id, drop).await,
            RegionRequest::Open(open) => self.inner.open_region(region_id, open).await,
            RegionRequest::CleanUp(clean_up) => {
                self.inner.clean_up_region(region_id, clean_up).await
            }
            RegionRequest::Close(close) => self.inner.close_region(region_id, close).await,
            RegionRequest::Alter(alter) => {
                self.inner
                    .alter_regions(vec![(region_id, alter)], &mut extension_return_value)
                    .await
            }
            RegionRequest::Compact(_) | RegionRequest::CancelCompaction(_) => {
                if self.inner.is_physical_region(region_id) {
                    self.inner
                        .mito
                        .handle_request(region_id, request)
                        .await
                        .context(error::MitoFlushOperationSnafu)
                        .map(|response| response.affected_rows)
                } else {
                    UnsupportedRegionRequestSnafu { request }.fail()
                }
            }
            RegionRequest::Flush(req) => self.inner.flush_region(region_id, req).await,
            RegionRequest::BuildIndex(_) => {
                if self.inner.is_physical_region(region_id) {
                    self.inner
                        .mito
                        .handle_request(region_id, request)
                        .await
                        .context(error::MitoFlushOperationSnafu)
                        .map(|response| response.affected_rows)
                } else {
                    UnsupportedRegionRequestSnafu { request }.fail()
                }
            }
            RegionRequest::Truncate(RegionTruncateRequest::Unflushed) => {
                if self.inner.is_physical_region(region_id) {
                    self.inner
                        .mito
                        .handle_request(
                            utils::to_data_region_id(region_id),
                            RegionRequest::Truncate(RegionTruncateRequest::Unflushed),
                        )
                        .await
                        .context(error::MitoTruncateOperationSnafu)
                        .map(|response| response.affected_rows)
                } else {
                    UnsupportedRegionRequestSnafu {
                        request: RegionRequest::Truncate(RegionTruncateRequest::Unflushed),
                    }
                    .fail()
                }
            }
            RegionRequest::Truncate(request) => UnsupportedRegionRequestSnafu {
                request: RegionRequest::Truncate(request),
            }
            .fail(),
            // Only the data region's pending tails are discarded; the metadata region's are not.
            RegionRequest::DiscardPendingTails(_) => {
                if self.inner.is_physical_region(region_id) {
                    self.inner
                        .mito
                        .handle_request(utils::to_data_region_id(region_id), request)
                        .await
                        .context(error::MitoDiscardPendingTailsOperationSnafu)
                        .map(|response| response.affected_rows)
                } else {
                    UnsupportedRegionRequestSnafu { request }.fail()
                }
            }
            RegionRequest::Delete(delete) => self.inner.delete_region(region_id, delete).await,
            RegionRequest::Catchup(_) => {
                let mut response = self
                    .inner
                    .handle_batch_catchup_requests(
                        1,
                        vec![(region_id, RegionCatchupRequest::default())],
                    )
                    .await
                    .map_err(BoxedError::new)?;
                debug_assert_eq!(response.len(), 1);
                let (resp_region_id, response) = response
                    .pop()
                    .context(error::UnexpectedRequestSnafu {
                        reason: "expected 1 response, but got zero responses",
                    })
                    .map_err(BoxedError::new)?;
                debug_assert_eq!(region_id, resp_region_id);
                return response;
            }
            RegionRequest::BulkInserts(bulk) => {
                self.inner.bulk_insert_region(region_id, bulk).await
            }
        };

        result.map_err(BoxedError::new).map(|rows| RegionResponse {
            affected_rows: rows,
            extensions: extension_return_value,
            metadata: Vec::new(),
            sketch: None,
        })
    }

    async fn handle_query(
        &self,
        region_id: RegionId,
        request: ScanRequest,
    ) -> Result<RegionScannerRef, BoxedError> {
        self.handle_query(region_id, request).await
    }

    async fn get_committed_sequence(
        &self,
        region_id: RegionId,
    ) -> Result<SequenceNumber, BoxedError> {
        self.inner
            .get_last_seq_num(region_id)
            .await
            .map_err(BoxedError::new)
    }

    /// Retrieves region's metadata.
    async fn get_metadata(&self, region_id: RegionId) -> Result<RegionMetadataRef, BoxedError> {
        self.inner
            .load_region_metadata(region_id)
            .await
            .map_err(BoxedError::new)
    }

    /// Retrieves region's disk usage.
    ///
    /// Note: Returns `None` if it's a logical region.
    fn region_statistic(&self, region_id: RegionId) -> Option<RegionStatistic> {
        if self.inner.is_physical_region(region_id) {
            utils::get_region_statistic(&self.inner.mito, region_id)
        } else {
            None
        }
    }

    fn heartbeat_statistic(&self, region_id: RegionId) -> Option<RegionStatistic> {
        if self.inner.is_physical_region(region_id) {
            utils::get_region_statistic_with(region_id, |id| {
                self.inner.mito.heartbeat_statistic(id)
            })
        } else {
            None
        }
    }

    /// Stops the engine
    async fn stop(&self) -> Result<(), BoxedError> {
        // don't need to stop the underlying mito engine
        Ok(())
    }

    fn set_region_role(&self, region_id: RegionId, role: RegionRole) -> Result<(), BoxedError> {
        // ignore the region not found error
        for x in [
            utils::to_metadata_region_id(region_id),
            utils::to_data_region_id(region_id),
        ] {
            if let Err(e) = self.inner.mito.set_region_role(x, role)
                && e.status_code() != StatusCode::RegionNotFound
            {
                return Err(e);
            }
        }
        Ok(())
    }

    fn set_region_role_with_lease(
        &self,
        region_id: RegionId,
        role: RegionRole,
        sent_at: Instant,
        deadline: Instant,
        candidate_lease_id: Option<u64>,
    ) -> Result<bool, BoxedError> {
        // The metadata region goes first. If it ignores the grant, the data region, whose role the
        // engine reports, must not take it either. A region that is not found is ignored.
        let metadata_region_id = utils::to_metadata_region_id(region_id);
        let data_region_id = utils::to_data_region_id(region_id);
        for x in [metadata_region_id, data_region_id] {
            match self.inner.mito.set_region_role_with_lease(
                x,
                role,
                sent_at,
                deadline,
                candidate_lease_id,
            ) {
                Ok(true) => {}
                Ok(false) => {
                    // If the metadata region ignored the grant, the data region is not handed it, so
                    // record it and extend the deadline for the data region, as an ignored Leader
                    // lease does. If the data region ignored it, the data region has done both.
                    if x == metadata_region_id {
                        let mito = &self.inner.mito;
                        mito.record_granted_lease(data_region_id, sent_at, candidate_lease_id);
                        mito.extend_leader_deadline(data_region_id, deadline);
                    }
                    return Ok(false);
                }
                Err(e) if e.status_code() != StatusCode::RegionNotFound => return Err(e),
                Err(_) => {}
            }
        }
        Ok(true)
    }

    async fn sync_region(
        &self,
        region_id: RegionId,
        request: SyncRegionFromRequest,
    ) -> Result<SyncRegionFromResponse, BoxedError> {
        match request {
            SyncRegionFromRequest::FromManifest(manifest_info) => self
                .inner
                .sync_region_from_manifest(region_id, manifest_info)
                .await
                .map_err(BoxedError::new),
            SyncRegionFromRequest::FromRegion {
                source_region_id,
                parallelism,
            } => {
                if self.inner.is_physical_region(region_id) {
                    self.inner
                        .sync_region_from_region(region_id, source_region_id, parallelism)
                        .await
                        .map_err(BoxedError::new)
                } else {
                    Err(BoxedError::new(
                        error::UnsupportedSyncRegionFromRequestSnafu { region_id }.build(),
                    ))
                }
            }
        }
    }

    async fn remap_manifests(
        &self,
        request: RemapManifestsRequest,
    ) -> Result<RemapManifestsResponse, BoxedError> {
        let region_id = request.region_id;
        if self.inner.is_physical_region(region_id) {
            self.inner.mito.remap_manifests(request).await
        } else {
            Err(BoxedError::new(
                UnsupportedRemapManifestsRequestSnafu { region_id }.build(),
            ))
        }
    }

    async fn wal_release_bound(
        &self,
        region_id: RegionId,
        request: RegionOpenRequest,
        entry_id: EntryId,
    ) -> Result<Option<EntryId>, BoxedError> {
        self.inner
            .wal_release_bound(region_id, request, entry_id)
            .await
            .map_err(BoxedError::new)
    }

    async fn persist_backfilled_metadata(
        &self,
        region_id: RegionId,
    ) -> std::result::Result<(), BoxedError> {
        self.inner
            .mito
            .persist_backfilled_metadata(utils::to_metadata_region_id(region_id))
            .await?;
        self.inner.mito.persist_backfilled_metadata(region_id).await
    }

    async fn set_region_role_state_gracefully(
        &self,
        region_id: RegionId,
        region_role_state: SettableRegionRoleState,
    ) -> std::result::Result<SetRegionRoleStateResponse, BoxedError> {
        let metadata_result = match self
            .inner
            .mito
            .set_region_role_state_gracefully(
                utils::to_metadata_region_id(region_id),
                region_role_state,
            )
            .await?
        {
            SetRegionRoleStateResponse::Success(success) => success,
            SetRegionRoleStateResponse::NotFound => {
                return Ok(SetRegionRoleStateResponse::NotFound);
            }
            SetRegionRoleStateResponse::InvalidTransition(error) => {
                return Ok(SetRegionRoleStateResponse::InvalidTransition(error));
            }
        };

        let data_result = match self
            .inner
            .mito
            .set_region_role_state_gracefully(region_id, region_role_state)
            .await?
        {
            SetRegionRoleStateResponse::Success(success) => success,
            SetRegionRoleStateResponse::NotFound => {
                return Ok(SetRegionRoleStateResponse::NotFound);
            }
            SetRegionRoleStateResponse::InvalidTransition(error) => {
                return Ok(SetRegionRoleStateResponse::InvalidTransition(error));
            }
        };

        Ok(SetRegionRoleStateResponse::success(
            SetRegionRoleStateSuccess::metric(
                data_result.last_entry_id().unwrap_or_default(),
                metadata_result.last_entry_id().unwrap_or_default(),
            ),
        ))
    }

    /// Returns the physical region role.
    ///
    /// Note: Returns `None` if it's a logical region.
    fn role(&self, region_id: RegionId) -> Option<RegionRole> {
        if self.inner.is_physical_region(region_id) {
            self.inner.mito.role(region_id)
        } else {
            None
        }
    }

    /// A physical region is a confirmed leader only if both regions of the pair are, since one
    /// may have been promoted without the other.
    fn is_confirmed_leader(&self, region_id: RegionId) -> Option<bool> {
        if !self.inner.is_physical_region(region_id) {
            return None;
        }
        let mito = &self.inner.mito;
        let metadata = mito.is_confirmed_leader(utils::to_metadata_region_id(region_id))?;
        let data = mito.is_confirmed_leader(utils::to_data_region_id(region_id))?;
        Some(metadata && data)
    }

    fn has_skip_wal_writes(&self, region_id: RegionId) -> bool {
        let mito = &self.inner.mito;
        self.inner.is_physical_region(region_id)
            && (mito.has_skip_wal_writes(utils::to_metadata_region_id(region_id))
                || mito.has_skip_wal_writes(utils::to_data_region_id(region_id)))
    }

    fn sketch_reader(&self) -> Option<&dyn store_api::sketch::SketchReader> {
        self.inner.mito.sketch_reader().map(|_| self as _)
    }

    fn as_any(&self) -> &dyn Any {
        self
    }
}

/// Outcome of a group of input requests.
///
/// Requests rejected before physical-region grouping produce singleton failures.
#[derive(Debug)]
pub struct PutGroupResult {
    /// Positions in the input batch, including separate entries for the same region.
    pub request_indices: Vec<usize>,
    /// Aggregate rows on success; no other physical group's outcome is implied.
    pub result: Result<AffectedRows>,
}

impl MetricEngine {
    /// Returns the role of the metadata region paired with a physical region.
    pub fn metadata_region_role(&self, physical_region: RegionId) -> Option<RegionRole> {
        if !self.inner.is_physical_region(physical_region) {
            return None;
        }
        self.inner
            .mito
            .role(utils::to_metadata_region_id(physical_region))
    }

    /// Pauses compaction on the metadata half of a physical metric region.
    pub async fn pause_metadata_compaction(
        &self,
        physical_region: RegionId,
    ) -> mito2::error::Result<mito2::compaction::CompactionGuard> {
        self.inner
            .mito
            .pause_compaction(crate::utils::to_metadata_region_id(physical_region))
            .await
    }

    pub fn try_new(mito: MitoEngine, mut config: EngineConfig) -> Result<Self> {
        let metadata_region = MetadataRegion::new(mito.clone());
        let data_region = DataRegion::new(mito.clone());
        let state = Arc::new(RwLock::default());
        config.sanitize();
        let flush_interval = config.flush_metadata_region_interval;
        let inner = Arc::new(MetricEngineInner {
            mito: mito.clone(),
            #[cfg(feature = "enterprise")]
            supports_kll: mito.supports_extension_index(ExtensionIndexKind::Kll),
            metadata_region,
            data_region,
            column_metadata_interner: ColumnMetadataInterner::default(),
            state: state.clone(),
            physical_region_lifecycle_locks: RegionLockRegistry::default(),
            row_modifier: RowModifier::default(),
            flush_task: RepeatedTask::new(
                flush_interval,
                Box::new(FlushMetadataRegionTask {
                    state: state.clone(),
                    mito: mito.clone(),
                }),
            ),
        });
        inner
            .flush_task
            .start(common_runtime::global_runtime())
            .context(StartRepeatedTaskSnafu { name: "flush_task" })?;
        Ok(Self { inner })
    }

    pub fn mito(&self) -> MitoEngine {
        self.inner.mito.clone()
    }

    /// Returns whether this region is registered as a logical metric region.
    pub fn is_logical_region(&self, region_id: RegionId) -> bool {
        self.inner
            .state
            .read()
            .unwrap()
            .is_logical_region_exist(region_id)
    }

    /// Writes all physical-region groups and retains each group's outcome.
    pub async fn put_regions_batch(
        &self,
        requests: impl ExactSizeIterator<Item = (RegionId, RegionPutRequest)>,
    ) -> Vec<PutGroupResult> {
        self.inner.put_regions_batch(requests).await
    }

    /// Returns the physical region's logical regions from the loaded engine state.
    /// Unlike `logical_regions`, this does not read the metadata region and remains usable
    /// while a partially completed drop or close is being retried.
    pub fn loaded_logical_regions(&self, physical_region_id: RegionId) -> Vec<RegionId> {
        self.inner
            .state
            .read()
            .unwrap()
            .physical_region_states()
            .get(&utils::to_data_region_id(physical_region_id))
            .map(|state| state.logical_regions().iter().copied().collect())
            .unwrap_or_default()
    }

    /// Returns all logical regions associated with the physical region.
    pub async fn logical_regions(&self, physical_region_id: RegionId) -> Result<Vec<RegionId>> {
        self.inner
            .metadata_region
            .logical_regions(physical_region_id)
            .await
    }

    /// Handles substrait query and return a stream of record batches
    async fn handle_query(
        &self,
        region_id: RegionId,
        request: ScanRequest,
    ) -> Result<RegionScannerRef, BoxedError> {
        self.inner
            .read_region(region_id, request)
            .await
            .map_err(BoxedError::new)
    }

    async fn handle_requests(
        &self,
        requests: impl IntoIterator<Item = (RegionId, RegionRequest)>,
    ) -> Result<RegionResponse, BoxedError> {
        let mut affected_rows = 0;
        let mut extensions = HashMap::new();
        for (region_id, request) in requests {
            let response = self.handle_request(region_id, request).await?;
            affected_rows += response.affected_rows;
            extensions.extend(response.extensions);
        }

        Ok(RegionResponse {
            affected_rows,
            extensions,
            metadata: Vec::new(),
            sketch: None,
        })
    }
}

/// Shared definitions must agree before CREATE/ALTER mutates either region.
pub(crate) fn validate_shared_column(
    region_id: store_api::storage::RegionId,
    existing: &store_api::metadata::ColumnMetadata,
    proposed: &store_api::metadata::ColumnMetadata,
) -> crate::error::Result<()> {
    snafu::ensure!(
        (proposed.column_id == 0 || existing.column_id == proposed.column_id)
            && existing.column_schema.data_type == proposed.column_schema.data_type
            && existing.semantic_type == proposed.semantic_type,
        crate::error::InvalidRequestSnafu {
            region_id,
            reason: format!(
                "incompatible shared physical column `{}`",
                proposed.column_schema.name
            ),
        }
    );
    Ok(())
}

#[cfg(test)]
impl MetricEngine {
    pub async fn scan_to_stream(
        &self,
        region_id: RegionId,
        request: ScanRequest,
    ) -> Result<common_recordbatch::SendableRecordBatchStream, BoxedError> {
        self.inner.scan_to_stream(region_id, request).await
    }
}

/// Guard holding a physical region's lifecycle lock until dropped.
pub(crate) struct PhysicalRegionLifecycleGuard {
    // Field drop order is declaration order: release the mutex guard before dropping the lease
    // so the last lease observes zero remaining strong references when pruning the weak map.
    _guard: tokio::sync::OwnedMutexGuard<()>,
    _lease: RegionLockLease<tokio::sync::Mutex<()>>,
}

struct MetricEngineInner {
    mito: MitoEngine,
    #[cfg(feature = "enterprise")]
    supports_kll: bool,
    metadata_region: MetadataRegion,
    data_region: DataRegion,
    column_metadata_interner: ColumnMetadataInterner,
    state: Arc<RwLock<MetricEngineState>>,
    physical_region_lifecycle_locks: RegionLockRegistry<tokio::sync::Mutex<()>>,
    row_modifier: RowModifier,
    flush_task: RepeatedTask<Error>,
}

impl MetricEngineInner {
    /// Serializes physical-region lifecycle transitions (`create`, `open`, `close`, `drop`,
    /// `clean_up`) for the same physical region so a failed create or open cannot close a Mito
    /// subregion handle shared with a concurrent operation.
    pub(crate) async fn lock_physical_region_lifecycle(
        &self,
        region_id: RegionId,
    ) -> PhysicalRegionLifecycleGuard {
        let data_region_id = utils::to_data_region_id(region_id);
        let lease = self.physical_region_lifecycle_locks.lease(data_region_id);
        let guard = lease.clone_arc().lock_owned().await;
        PhysicalRegionLifecycleGuard {
            _guard: guard,
            _lease: lease,
        }
    }

    /// Acquires the physical-region lifecycle lock unless `region_id` is already registered as a
    /// logical region.
    pub(crate) async fn lock_physical_region_lifecycle_if_not_logical(
        &self,
        region_id: RegionId,
    ) -> Option<PhysicalRegionLifecycleGuard> {
        let is_logical = self
            .state
            .read()
            .unwrap()
            .logical_regions()
            .contains_key(&region_id);
        if is_logical {
            None
        } else {
            Some(self.lock_physical_region_lifecycle(region_id).await)
        }
    }

    /// Best-effort close of a Mito subregion opened during a failed physical create or open.
    pub(crate) async fn close_mito_subregion(
        &self,
        physical_region_id: RegionId,
        subregion_id: RegionId,
    ) {
        if let Err(err) = self
            .mito
            .handle_request(
                subregion_id,
                RegionRequest::Close(RegionCloseRequest {
                    flush_on_close: false,
                }),
            )
            .await
        {
            error!(
                err;
                "Failed to close mito region {} after physical metric region {} operation failed",
                subregion_id, physical_region_id
            );
        }
    }

    /// Returns the hash that produces the `__tsid` keys of a data region.
    ///
    /// It comes from the SST format the opened region stores, never from the options of the
    /// request that opened it: reopening an existing region takes its format from the
    /// manifest, so the request's copy may be missing or stale.
    fn data_region_tsid_hash(&self, data_region_id: RegionId) -> Result<TsidHash> {
        let format =
            self.mito
                .get_sst_format(data_region_id)
                .context(PhysicalRegionNotFoundSnafu {
                    region_id: data_region_id,
                })?;
        Ok(TsidHash::from_sst_format(Some(format.as_str())))
    }

    /// Adds columns to the physical region while holding its column-add lock.
    ///
    /// The lock serializes validation against the installed schema with the Mito ALTER.
    /// Legacy requests also allocate their IDs under this lock.
    async fn add_physical_columns(
        &self,
        physical_region_id: RegionId,
        columns: Vec<store_api::metadata::ColumnMetadata>,
        index_options: IndexOptions,
    ) -> Result<()> {
        if columns.is_empty() {
            return Ok(());
        }

        let data_region_id = utils::to_data_region_id(physical_region_id);
        let column_add_lock = {
            let state = self.state.read().unwrap();
            state
                .physical_region_states()
                .get(&data_region_id)
                .with_context(|| PhysicalRegionNotFoundSnafu {
                    region_id: data_region_id,
                })?
                .column_add_lock()
                .clone()
        };

        let _guard = column_add_lock.lock().await;
        self.data_region
            .add_columns(physical_region_id, columns, index_options)
            .await
    }
}

#[cfg(test)]
mod test {
    use std::assert_matches;
    use std::collections::HashMap;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

    use api::v1::Rows;
    use common_meta::ddl::table_meta::TableMetadataAllocator;
    use common_meta::ddl::test_util::test_create_physical_table_task;
    use common_meta::kv_backend::memory::MemoryKvBackend;
    use common_meta::sequence::SequenceBuilder;
    use common_meta::wal_provider::{WalProvider, serialize_wal_options};
    use common_query::prelude::{greptime_timestamp, greptime_value};
    use common_recordbatch::RecordBatches;
    use common_telemetry::info;
    use common_wal::options::{KafkaWalOptions, WalOptions};
    use datatypes::arrow::array::{Float64Array, TimestampMillisecondArray};
    use datatypes::value::Value as DatatypesValue;
    use datatypes::vectors::Helper;
    use mito2::sst::location::region_dir_from_table_dir;
    use mito2::test_util::{kafka_log_store_factory, prepare_test_for_kafka_log_store};
    use rstest::rstest;
    use store_api::metric_engine_consts::PHYSICAL_TABLE_METADATA_KEY;
    use store_api::mito_engine_options::{SKIP_WAL_KEY, WAL_OPTIONS_KEY};
    use store_api::region_engine::RegionRole;
    use store_api::region_request::{
        AlterKind, PathType, RegionAlterRequest, RegionCancelCompactionRequest,
        RegionCleanUpRequest, RegionCloseRequest, RegionDiscardPendingTailsRequest,
        RegionDropRequest, RegionFlushRequest, RegionOpenRequest, RegionPutRequest, RegionRequest,
        RegionTruncateRequest, SetRegionOption,
    };

    use super::*;
    use crate::maybe_skip_kafka_log_store_integration_test;
    use crate::metrics::{LOGICAL_REGION_COUNT, PHYSICAL_REGION_COUNT};
    use crate::test_util::{
        TestEnv, build_rows, create_logical_region_request, open_default_physical_region_request,
        row_schema_with_tags,
    };

    #[tokio::test]
    async fn test_build_series_index_forwarding() {
        use api::v1::region::build_index_request;
        use store_api::region_request::RegionBuildIndexRequest;

        let env = TestEnv::new().await;
        env.init_metric_region().await;
        let request = || {
            RegionRequest::BuildIndex(RegionBuildIndexRequest {
                options: Some(build_index_request::Options::SeriesIndex(Default::default())),
            })
        };
        // The physical region uses Parquet. Its Narthex-only error comes from Mito.
        let error = env
            .metric()
            .handle_request(env.default_physical_region_id(), request())
            .await
            .unwrap_err();
        let error = format!("{error:?}");
        assert!(
            error.contains("series indexes require Narthex storage"),
            "{error}"
        );
        let error = env
            .metric()
            .handle_request(env.default_logical_region_id(), request())
            .await
            .unwrap_err();
        assert_eq!(
            common_error::status_code::StatusCode::Unsupported,
            error.status_code()
        );
    }

    #[tokio::test]
    async fn test_cancel_compaction_physical_and_logical_regions() {
        let env = TestEnv::new().await;
        env.init_metric_region().await;
        let request = || {
            RegionRequest::CancelCompaction(RegionCancelCompactionRequest {
                task_id: "stale-task-id".to_string(),
            })
        };
        // Mito returns zero for an absent task; reaching that result proves forwarding.
        let response = env
            .metric()
            .handle_request(env.default_physical_region_id(), request())
            .await
            .unwrap();
        assert_eq!(response.affected_rows, 0);

        let error = env
            .metric()
            .handle_request(env.default_logical_region_id(), request())
            .await
            .unwrap_err();
        assert_eq!(
            common_error::status_code::StatusCode::Unsupported,
            error.status_code()
        );
    }

    #[tokio::test]
    async fn test_discard_pending_tails_physical_and_logical_regions() {
        let env = TestEnv::new().await;
        env.init_metric_region().await;
        let request =
            || RegionRequest::DiscardPendingTails(RegionDiscardPendingTailsRequest { node_id: 1 });
        let data_region_id = utils::to_data_region_id(env.default_physical_region_id());
        // A physical region accepts the request; neither of its Mito regions has pending tails.
        let response = env
            .metric()
            .handle_request(env.default_physical_region_id(), request())
            .await
            .unwrap();
        assert_eq!(response.affected_rows, 0);
        // The request reaches the data region, which refuses it as a follower.
        env.mito()
            .set_region_role(data_region_id, RegionRole::Follower)
            .unwrap();
        let error = env
            .metric()
            .handle_request(env.default_physical_region_id(), request())
            .await
            .unwrap_err();
        assert_eq!(
            common_error::status_code::StatusCode::RegionNotReady,
            error.status_code()
        );

        let error = env
            .metric()
            .handle_request(env.default_logical_region_id(), request())
            .await
            .unwrap_err();
        assert_eq!(
            common_error::status_code::StatusCode::Unsupported,
            error.status_code()
        );
    }

    #[tokio::test]
    async fn test_discard_unflushed_data_only() {
        let env = TestEnv::new().await;
        env.init_metric_region().await;

        let engine = env.metric();
        let mito = env.mito();
        let physical_region_id = env.default_physical_region_id();
        let logical_region_id = env.default_logical_region_id();
        let data_region_id = utils::to_data_region_id(physical_region_id);
        let metadata_region_id = utils::to_metadata_region_id(physical_region_id);

        let metadata_memtable_size = mito
            .region_statistic(metadata_region_id)
            .unwrap()
            .memtable_size;
        assert!(metadata_memtable_size > 0);

        engine
            .handle_request(
                logical_region_id,
                RegionRequest::Put(RegionPutRequest {
                    skip_wal: false,
                    rows: Rows {
                        schema: row_schema_with_tags(&["job"]),
                        rows: build_rows(1, 5),
                    },
                    hint: None,
                    partition_expr_version: None,
                }),
            )
            .await
            .unwrap();
        assert!(mito.region_statistic(data_region_id).unwrap().memtable_size > 0);

        engine
            .handle_request(
                physical_region_id,
                RegionRequest::Truncate(RegionTruncateRequest::Unflushed),
            )
            .await
            .unwrap();

        assert_eq!(
            0,
            mito.region_statistic(data_region_id).unwrap().memtable_size
        );
        assert_eq!(
            metadata_memtable_size,
            mito.region_statistic(metadata_region_id)
                .unwrap()
                .memtable_size
        );

        let stream = engine
            .scan_to_stream(logical_region_id, ScanRequest::default())
            .await
            .unwrap();
        let batches = RecordBatches::try_collect(stream).await.unwrap();
        assert_eq!(
            0,
            batches.iter().map(|batch| batch.num_rows()).sum::<usize>()
        );

        // This maintenance operation applies to a physical region group only.
        engine
            .handle_request(
                logical_region_id,
                RegionRequest::Truncate(RegionTruncateRequest::Unflushed),
            )
            .await
            .unwrap_err();
    }

    /// A reopened Narthex physical region writes the id of its stored format.
    #[tokio::test]
    async fn reopen_physical_region_keeps_writing_its_stored_format() {
        use api::v1::value::ValueData;
        use api::v1::{Row, Value};
        use datatypes::arrow::array::UInt64Array;
        use store_api::metric_engine_consts::DATA_SCHEMA_TSID_COLUMN_NAME;

        let env = TestEnv::new().await;
        let engine = env.metric();
        let physical_region_id = env.default_physical_region_id();
        env.create_narthex_physical_region(
            physical_region_id,
            &TestEnv::default_table_dir(),
            vec![("sst_format".to_string(), "narthex".to_string())],
        )
        .await;
        let logical_region_id = env.default_logical_region_id();
        engine
            .handle_request(
                logical_region_id,
                RegionRequest::Create(create_logical_region_request(
                    &["host"],
                    physical_region_id,
                    &format!("logical/{}", logical_region_id.table_id()),
                )),
            )
            .await
            .unwrap();

        engine
            .handle_request(
                physical_region_id,
                RegionRequest::Close(RegionCloseRequest::default()),
            )
            .await
            .unwrap();
        let options = [(PHYSICAL_TABLE_METADATA_KEY.to_string(), String::new())]
            .into_iter()
            .collect();
        engine
            .handle_request(
                physical_region_id,
                RegionRequest::Open(RegionOpenRequest {
                    engine: METRIC_ENGINE_NAME.to_string(),
                    table_dir: TestEnv::default_table_dir(),
                    path_type: PathType::Bare,
                    options,
                    skip_wal_replay: false,
                    checkpoint: None,
                    requirements: Default::default(),
                }),
            )
            .await
            .unwrap();
        env.mito()
            .set_region_role(
                utils::to_data_region_id(physical_region_id),
                RegionRole::Leader,
            )
            .unwrap();

        engine
            .handle_request(
                logical_region_id,
                RegionRequest::Put(RegionPutRequest {
                    skip_wal: false,
                    rows: Rows {
                        schema: row_schema_with_tags(&["host"]),
                        rows: vec![Row {
                            values: vec![
                                Value {
                                    value_data: Some(ValueData::TimestampMillisecondValue(0)),
                                },
                                Value {
                                    value_data: Some(ValueData::F64Value(0.0)),
                                },
                                Value {
                                    value_data: Some(ValueData::StringValue("host1".to_string())),
                                },
                            ],
                        }],
                    },
                    hint: None,
                    partition_expr_version: None,
                }),
            )
            .await
            .unwrap();

        let stream = engine
            .scan_to_stream(physical_region_id, ScanRequest::default())
            .await
            .unwrap();
        let batches = RecordBatches::try_collect(stream).await.unwrap();
        let mut tsids = batches
            .iter()
            .flat_map(|batch| {
                let tsids = batch
                    .column_by_name(DATA_SCHEMA_TSID_COLUMN_NAME)
                    .unwrap()
                    .as_any()
                    .downcast_ref::<UInt64Array>()
                    .unwrap();
                tsids.values().to_vec()
            })
            .collect::<Vec<_>>();
        tsids.sort_unstable();
        tsids.dedup();
        assert_eq!(vec![15516872822302840535], tsids);
    }

    async fn send(engine: &MetricEngine, region_id: RegionId, request: RegionRequest) -> usize {
        engine
            .handle_request(region_id, request)
            .await
            .unwrap()
            .affected_rows
    }

    async fn assert_built_rows(engine: &MetricEngine, region_id: RegionId, tags: &[&str]) {
        let stream = engine
            .scan_to_stream(region_id, ScanRequest::default())
            .await
            .unwrap();
        let batches = RecordBatches::try_collect(stream).await.unwrap();
        let mut rows = Vec::new();
        for batch in batches.iter() {
            let batch = batch.df_record_batch();
            let timestamps = batch
                .column_by_name(greptime_timestamp())
                .unwrap()
                .as_any()
                .downcast_ref::<TimestampMillisecondArray>()
                .unwrap();
            let values = batch
                .column_by_name(greptime_value())
                .unwrap()
                .as_any()
                .downcast_ref::<Float64Array>()
                .unwrap();
            let tag_vectors = tags
                .iter()
                .map(|name| {
                    let column = batch.column_by_name(name).unwrap();
                    Helper::try_into_vector(column.clone()).unwrap()
                })
                .collect::<Vec<_>>();
            for row in 0..batch.num_rows() {
                let row_tags = tag_vectors
                    .iter()
                    .map(|vector| match vector.get(row) {
                        DatatypesValue::String(value) => value.as_utf8().to_owned(),
                        value => panic!("unexpected tag value: {value:?}"),
                    })
                    .collect::<Vec<_>>();
                rows.push((timestamps.value(row), values.value(row), row_tags));
            }
        }
        rows.sort_by_key(|(timestamp, _, _)| *timestamp);
        let expected_tags = (0..tags.len())
            .map(|index| format!("tag_{index}"))
            .collect::<Vec<_>>();
        let expected = vec![(0, 0.0, expected_tags.clone()), (1, 1.0, expected_tags)];
        assert_eq!(rows, expected, "unexpected rows in region {region_id}");
    }

    /// Narthex live logical adds keep writes in memory across reopen and manual flush.
    #[tokio::test]
    async fn test_logical_creation_with_new_tags_on_narthex_does_not_flush_data() {
        let mut env = TestEnv::new().await;
        env.metric().inner.flush_task.stop().await.unwrap();
        let physical = env.default_physical_region_id();
        let data = utils::to_data_region_id(physical);
        env.create_narthex_physical_region(
            physical,
            &TestEnv::default_table_dir(),
            vec![("sst_format".to_string(), "narthex".to_string())],
        )
        .await;
        let engine = env.metric();
        let tag_names = ["host", "zone", "rack"];
        let logical: Vec<_> = (0..3).map(|i| RegionId::new(3 + i as u32, 2)).collect();

        for index in 0..3 {
            let tags = &tag_names[..=index];
            let region_id = logical[index];
            let create = create_logical_region_request(
                tags,
                physical,
                &format!("logical/{}", region_id.table_id()),
            );
            let _ = send(&engine, region_id, RegionRequest::Create(create)).await;
            let put = RegionRequest::Put(RegionPutRequest {
                skip_wal: false,
                rows: Rows {
                    schema: row_schema_with_tags(tags),
                    rows: build_rows(tags.len(), 2),
                },
                hint: None,
                partition_expr_version: None,
            });
            assert_eq!(send(&engine, region_id, put).await, 2);
            let stat = env.mito().region_statistic(data).unwrap();
            assert_eq!(stat.sst_num, 0, "creating {tags:?} flushed data");
            assert_eq!(stat.manifest.data_flushed_entry_id(), 0);
            assert!(stat.memtable_size > 0);
        }

        for (index, &region_id) in logical.iter().enumerate() {
            assert_built_rows(&engine, region_id, &tag_names[..=index]).await;
        }

        // Reopen from the WAL before any manual flush.
        env.reopen_engine(Default::default()).await;
        let engine = env.metric();
        engine.inner.flush_task.stop().await.unwrap();
        let open = RegionRequest::Open(open_default_physical_region_request());
        let _ = send(&engine, physical, open).await;
        engine
            .set_region_role(physical, RegionRole::Leader)
            .unwrap();
        assert_eq!(env.mito().region_statistic(data).unwrap().sst_num, 0);
        for (index, &region_id) in logical.iter().enumerate() {
            assert_built_rows(&engine, region_id, &tag_names[..=index]).await;
        }

        let _ = send(&engine, physical, RegionRequest::Flush(Default::default())).await;
        assert!(env.mito().region_statistic(data).unwrap().sst_num > 0);
        for (index, &region_id) in logical.iter().enumerate() {
            assert_built_rows(&engine, region_id, &tag_names[..=index]).await;
        }
    }

    #[tokio::test]
    async fn close_open_regions() {
        let env = TestEnv::new().await;
        env.init_metric_region().await;
        let engine = env.metric();

        // close physical region
        let physical_region_id = env.default_physical_region_id();
        engine
            .handle_request(
                physical_region_id,
                RegionRequest::Close(RegionCloseRequest::default()),
            )
            .await
            .unwrap();

        // reopen physical region
        let physical_region_option = [(PHYSICAL_TABLE_METADATA_KEY.to_string(), String::new())]
            .into_iter()
            .collect();
        let open_request = RegionOpenRequest {
            engine: METRIC_ENGINE_NAME.to_string(),
            table_dir: TestEnv::default_table_dir(),
            path_type: PathType::Bare, // Use Bare path type for engine regions
            options: physical_region_option,
            skip_wal_replay: false,
            checkpoint: None,
            requirements: Default::default(),
        };
        engine
            .handle_request(physical_region_id, RegionRequest::Open(open_request))
            .await
            .unwrap();

        // close nonexistent region won't report error
        let nonexistent_region_id = RegionId::new(12313, 12);
        engine
            .handle_request(
                nonexistent_region_id,
                RegionRequest::Close(RegionCloseRequest::default()),
            )
            .await
            .unwrap();

        // open nonexistent region won't report error
        let invalid_open_request = RegionOpenRequest {
            engine: METRIC_ENGINE_NAME.to_string(),
            table_dir: TestEnv::default_table_dir(),
            path_type: PathType::Bare, // Use Bare path type for engine regions
            options: HashMap::new(),
            skip_wal_replay: false,
            checkpoint: None,
            requirements: Default::default(),
        };
        engine
            .handle_request(
                nonexistent_region_id,
                RegionRequest::Open(invalid_open_request),
            )
            .await
            .unwrap();
    }

    #[rstest]
    #[case::follower_at_retry(false)]
    #[case::leader_at_retry(true)]
    #[tokio::test]
    async fn test_close_with_flush_closes_follower_metadata_region_once_data_region_is_closed(
        #[case] leads_at_retry: bool,
    ) {
        let env = TestEnv::new().await;
        // The periodic metadata flush must not persist the logical region before the test does.
        env.metric().inner.flush_task.stop().await.unwrap();
        env.init_metric_region().await;
        let engine = env.metric();
        let mito = env.mito();
        let physical_region_id = env.default_physical_region_id();
        let metadata_region_id = utils::to_metadata_region_id(physical_region_id);
        let data_region_id = utils::to_data_region_id(physical_region_id);
        // The metadata region holds the logical region in its memtable and cannot flush it.
        mito.set_region_role(metadata_region_id, RegionRole::Follower)
            .unwrap();
        let close = || {
            RegionRequest::Close(RegionCloseRequest {
                flush_on_close: true,
            })
        };

        let error = engine
            .handle_request(physical_region_id, close())
            .await
            .unwrap_err();
        assert_eq!(common_error::ext::RetryHint::Retryable, error.retry_hint());
        assert!(!mito.is_region_exists(data_region_id));
        assert!(mito.is_region_exists(metadata_region_id));
        assert!(engine.inner.is_physical_region(physical_region_id));

        // The retry finds the data region closed. It flushes a metadata region that leads and
        // closes a follower without the flush.
        if leads_at_retry {
            mito.set_region_role(metadata_region_id, RegionRole::Leader)
                .unwrap();
        }
        engine
            .handle_request(physical_region_id, close())
            .await
            .unwrap();
        assert!(!mito.is_region_exists(metadata_region_id));
        assert!(!engine.inner.is_physical_region(physical_region_id));

        // Without WAL replay, only a flushed metadata region still holds the logical region.
        engine
            .handle_request(
                physical_region_id,
                RegionRequest::Open(RegionOpenRequest {
                    engine: METRIC_ENGINE_NAME.to_string(),
                    table_dir: TestEnv::default_table_dir(),
                    path_type: PathType::Bare,
                    options: [(PHYSICAL_TABLE_METADATA_KEY.to_string(), String::new())]
                        .into_iter()
                        .collect(),
                    skip_wal_replay: true,
                    checkpoint: None,
                    requirements: Default::default(),
                }),
            )
            .await
            .unwrap();
        assert_eq!(
            leads_at_retry,
            engine
                .inner
                .state
                .read()
                .unwrap()
                .logical_regions()
                .contains_key(&env.default_logical_region_id())
        );
    }

    async fn open_finds_logical_region(
        env: &TestEnv,
        physical_region_id: RegionId,
        logical_region_id: RegionId,
        options: Vec<(String, String)>,
        skip_wal_replay: bool,
    ) -> bool {
        let mut request = open_default_physical_region_request();
        request.options.extend(options);
        request.skip_wal_replay = skip_wal_replay;
        let engine = env.metric();
        engine
            .handle_request(physical_region_id, RegionRequest::Open(request))
            .await
            .unwrap();
        engine.is_logical_region(logical_region_id)
    }

    /// A crash keeps the logical tables of a physical table created with `skip_wal`, whose rows
    /// it may lose.
    #[tokio::test]
    async fn test_crash_keeps_logical_region_of_skip_wal_physical_table() {
        let mut env = TestEnv::new().await;
        // The periodic metadata flush must not persist the logical region before the crash.
        env.metric().inner.flush_task.stop().await.unwrap();

        let mut task = test_create_physical_table_task("phy");
        let table_options = &mut task.table_info.meta.options;
        table_options.skip_wal = true;
        table_options
            .extra_options
            .insert(PHYSICAL_TABLE_METADATA_KEY.to_string(), String::new());
        let allocator = TableMetadataAllocator::new(
            Arc::new(SequenceBuilder::new("test", Arc::new(MemoryKvBackend::new())).build()),
            Arc::new(WalProvider::RaftEngine),
        );
        let metadata = allocator.create(&task).await.unwrap();
        let [route] = metadata.table_route.region_routes.as_slice() else {
            panic!("the table must have a single region");
        };
        let physical_region_id = route.region.id;
        // A logical region is routed to the physical region with its region number.
        let logical_region_id = RegionId::new(
            env.default_logical_region_id().table_id(),
            physical_region_id.region_number(),
        );
        let mut options = HashMap::from(&task.table_info.meta.options);
        serialize_wal_options(
            &mut options,
            physical_region_id,
            &metadata.region_wal_options,
        )
        .unwrap();
        assert_eq!(
            Some(&serde_json::to_string(&WalOptions::RaftEngine).unwrap()),
            options.get(WAL_OPTIONS_KEY)
        );
        let options = options.into_iter().collect::<Vec<_>>();

        env.create_physical_region(
            physical_region_id,
            &TestEnv::default_table_dir(),
            options.clone(),
        )
        .await;
        env.create_logical_region(physical_region_id, logical_region_id)
            .await;
        env.metric()
            .handle_request(
                logical_region_id,
                RegionRequest::Put(RegionPutRequest {
                    skip_wal: false,
                    rows: Rows {
                        schema: row_schema_with_tags(&["job"]),
                        rows: build_rows(1, 3),
                    },
                    hint: None,
                    partition_expr_version: None,
                }),
            )
            .await
            .unwrap();

        // Stops the engine without closing its regions.
        env.reopen_engine(Default::default()).await;
        assert!(
            open_finds_logical_region(&env, physical_region_id, logical_region_id, options, false)
                .await
        );
        let stream = env
            .metric()
            .scan_to_stream(logical_region_id, ScanRequest::default())
            .await
            .unwrap();
        let batches = RecordBatches::try_collect(stream).await.unwrap();
        assert_eq!(
            0,
            batches.iter().map(|batch| batch.num_rows()).sum::<usize>()
        );
    }

    /// A default close flushes a leader metadata region only if the data region skips the WAL or
    /// holds rows written without it (see the next test), so that a node without the local WAL
    /// still finds the logical regions. A close that does not flush sends Mito no flush request.
    #[rstest]
    #[case::skip_wal(true, RegionRole::Leader, true)]
    #[case::skip_wal_downgrading(true, RegionRole::DowngradingLeader, true)]
    #[case::skip_wal_follower(true, RegionRole::Follower, false)]
    #[case::ordinary(false, RegionRole::Leader, false)]
    #[tokio::test]
    async fn test_close_flushes_metadata_region_of_skip_wal_table(
        #[case] skip_wal: bool,
        #[case] metadata_role: RegionRole,
        #[case] flushed: bool,
    ) {
        /// Counts the requests Mito's workers receive.
        #[derive(Default)]
        struct RequestCounter(AtomicUsize);

        #[async_trait]
        impl mito2::engine::listener::EventListener for RequestCounter {
            fn on_recv_requests(&self, request_num: usize) {
                self.0.fetch_add(request_num, Ordering::Relaxed);
            }
        }

        let counter = Arc::new(RequestCounter::default());
        let mut mito_env = mito2::test_util::TestEnv::new().await;
        let mito = mito_env
            .create_engine_with(Default::default(), None, Some(counter.clone()), None)
            .await;
        let env = TestEnv::with_mito_engine(mito_env, mito);
        env.metric().inner.flush_task.stop().await.unwrap();
        let physical_region_id = env.default_physical_region_id();
        let options = vec![(SKIP_WAL_KEY.to_string(), skip_wal.to_string())];
        env.create_physical_region(
            physical_region_id,
            &TestEnv::default_table_dir(),
            options.clone(),
        )
        .await;
        env.create_logical_region(physical_region_id, env.default_logical_region_id())
            .await;
        env.mito()
            .set_region_role(
                utils::to_metadata_region_id(physical_region_id),
                metadata_role,
            )
            .unwrap();

        let requests_before_close = counter.0.load(Ordering::Relaxed);
        env.metric()
            .handle_request(
                physical_region_id,
                RegionRequest::Close(RegionCloseRequest::default()),
            )
            .await
            .unwrap();
        if !flushed {
            // Only the closes of the data and metadata regions.
            assert_eq!(2, counter.0.load(Ordering::Relaxed) - requests_before_close);
        }
        assert_eq!(
            flushed,
            open_finds_logical_region(
                &env,
                physical_region_id,
                env.default_logical_region_id(),
                options,
                true
            )
            .await
        );
    }

    /// A close flushes the metadata region while the data region holds rows written without the
    /// WAL, also after the table stopped skipping it.
    #[tokio::test]
    async fn test_close_flushes_metadata_region_after_skip_wal_is_turned_off() {
        let env = TestEnv::new().await;
        env.metric().inner.flush_task.stop().await.unwrap();
        let physical_region_id = env.default_physical_region_id();
        env.create_physical_region(
            physical_region_id,
            &TestEnv::default_table_dir(),
            vec![(SKIP_WAL_KEY.to_string(), "true".to_string())],
        )
        .await;
        let logical_region_id = env.default_logical_region_id();
        env.create_logical_region(physical_region_id, logical_region_id)
            .await;
        let engine = env.metric();
        engine
            .handle_request(
                logical_region_id,
                RegionRequest::Put(RegionPutRequest {
                    skip_wal: false,
                    rows: Rows {
                        schema: row_schema_with_tags(&["job"]),
                        rows: build_rows(1, 5),
                    },
                    hint: None,
                    partition_expr_version: None,
                }),
            )
            .await
            .unwrap();
        engine
            .handle_request(
                physical_region_id,
                RegionRequest::Alter(RegionAlterRequest {
                    kind: AlterKind::SetRegionOptions {
                        options: vec![SetRegionOption::SkipWal(false)],
                    },
                }),
            )
            .await
            .unwrap();
        assert!(
            env.mito()
                .has_skip_wal_writes(utils::to_data_region_id(physical_region_id))
        );

        engine
            .handle_request(
                physical_region_id,
                RegionRequest::Close(RegionCloseRequest::default()),
            )
            .await
            .unwrap();
        let options = vec![(SKIP_WAL_KEY.to_string(), "false".to_string())];
        assert!(
            open_finds_logical_region(&env, physical_region_id, logical_region_id, options, true)
                .await
        );
    }

    /// A metadata region that fails to flush still closes, as its WAL keeps the metadata, unless it
    /// has no WAL or the caller requests the flush.
    #[rstest]
    #[case::default_close(false, false, true)]
    #[case::requested_flush(true, false, false)]
    #[case::metadata_without_wal(false, true, false)]
    #[tokio::test]
    async fn test_close_after_failed_metadata_flush(
        #[case] flush_on_close: bool,
        #[case] noop_wal: bool,
        #[case] closes: bool,
    ) {
        use object_store::layers::mock::{
            Buffer, Error, ErrorKind, Metadata, MockLayerBuilder, Result, Write,
        };

        struct FailingWriter;

        impl Write for FailingWriter {
            async fn write(&mut self, _: Buffer) -> Result<()> {
                Err(Error::new(ErrorKind::Unsupported, "injected failure"))
            }

            async fn close(&mut self) -> Result<Metadata> {
                Err(Error::new(ErrorKind::Unsupported, "injected failure"))
            }

            async fn abort(&mut self) -> Result<()> {
                Ok(())
            }
        }

        // Only the first SST write fails.
        let failed = Arc::new(AtomicBool::new(false));
        let fail_once = failed.clone();
        let layer = MockLayerBuilder::default()
            .writer_factory(Arc::new(move |path, _, inner| {
                if path.ends_with(".parquet") && !fail_once.swap(true, Ordering::Relaxed) {
                    Box::new(FailingWriter)
                } else {
                    inner
                }
            }))
            .build()
            .unwrap();
        let mito_env = mito2::test_util::TestEnv::new()
            .await
            .with_mock_layer(layer);
        let env = TestEnv::with_mito_env(mito_env).await;
        env.metric().inner.flush_task.stop().await.unwrap();
        let physical_region_id = env.default_physical_region_id();
        let mut options = vec![(SKIP_WAL_KEY.to_string(), "true".to_string())];
        if noop_wal {
            let wal_options = serde_json::to_string(&WalOptions::Noop).unwrap();
            options.push((WAL_OPTIONS_KEY.to_string(), wal_options));
        }
        env.create_physical_region(
            physical_region_id,
            &TestEnv::default_table_dir(),
            options.clone(),
        )
        .await;
        env.create_logical_region(physical_region_id, env.default_logical_region_id())
            .await;

        let result = env
            .metric()
            .handle_request(
                physical_region_id,
                RegionRequest::Close(RegionCloseRequest { flush_on_close }),
            )
            .await;
        assert_eq!(closes, result.is_ok());
        assert!(failed.load(Ordering::Relaxed));
        assert_eq!(
            !closes,
            env.mito()
                .is_region_exists(utils::to_metadata_region_id(physical_region_id))
        );
        if closes {
            assert!(
                open_finds_logical_region(
                    &env,
                    physical_region_id,
                    env.default_logical_region_id(),
                    options,
                    false
                )
                .await
            );
        }
    }

    #[tokio::test]
    async fn test_offline_cleanup_physical_region() {
        let env = TestEnv::new().await;
        env.init_metric_region().await;
        let engine = env.metric();
        let mito = env.mito();
        let physical_region_id = env.default_physical_region_id();
        let metadata_region_id = crate::utils::to_metadata_region_id(physical_region_id);
        let data_region_id = crate::utils::to_data_region_id(physical_region_id);

        engine
            .handle_request(
                physical_region_id,
                RegionRequest::Close(RegionCloseRequest::default()),
            )
            .await
            .unwrap();

        let object_store = env.get_object_store().unwrap();
        let metadata_region_dir = region_dir_from_table_dir(
            &TestEnv::default_table_dir(),
            metadata_region_id,
            PathType::Metadata,
        );
        let data_region_dir = region_dir_from_table_dir(
            &TestEnv::default_table_dir(),
            data_region_id,
            PathType::Data,
        );
        assert!(object_store.exists(&metadata_region_dir).await.unwrap());
        assert!(object_store.exists(&data_region_dir).await.unwrap());

        let physical_region_option = [(PHYSICAL_TABLE_METADATA_KEY.to_string(), String::new())]
            .into_iter()
            .collect();
        let clean_up_request = RegionCleanUpRequest {
            engine: METRIC_ENGINE_NAME.to_string(),
            table_dir: TestEnv::default_table_dir(),
            path_type: PathType::Bare,
            options: physical_region_option,
        };
        engine
            .handle_request(physical_region_id, RegionRequest::CleanUp(clean_up_request))
            .await
            .unwrap();

        assert!(!mito.is_region_exists(metadata_region_id));
        assert!(!mito.is_region_exists(data_region_id));
        assert!(!object_store.exists(&metadata_region_dir).await.unwrap());
        assert!(!object_store.exists(&data_region_dir).await.unwrap());
    }

    const LEASE: std::time::Duration = std::time::Duration::from_secs(10);

    /// Asserts that both the metadata and the data region of `physical_region_id` recorded
    /// `expected` as the candidate lease id of their latest lease.
    fn assert_candidate_lease_id_recorded(
        mito: &MitoEngine,
        physical_region_id: RegionId,
        expected: Option<u64>,
    ) {
        for region_id in [
            utils::to_metadata_region_id(physical_region_id),
            utils::to_data_region_id(physical_region_id),
        ] {
            assert_eq!(mito.granted_candidate_lease_id(region_id), expected);
        }
    }

    /// The region that ignores a Leader grant is the one downgraded after the heartbeat is sent;
    /// the other one is downgraded before it.
    #[rstest]
    #[case::metadata_region_ignores(
        utils::to_data_region_id,
        utils::to_metadata_region_id,
        RegionRole::Follower
    )]
    #[case::data_region_ignores(
        utils::to_metadata_region_id,
        utils::to_data_region_id,
        RegionRole::Leader
    )]
    #[tokio::test]
    async fn test_leader_grant_ignored_by_one_region(
        #[case] downgraded_before_sent: fn(RegionId) -> RegionId,
        #[case] downgraded_after_sent: fn(RegionId) -> RegionId,
        #[case] metadata_role: RegionRole,
    ) {
        let env = TestEnv::new().await;
        env.init_metric_region().await;
        let (engine, mito) = (env.metric(), env.mito());
        let physical_region_id = env.default_physical_region_id();
        let downgrade = |region_id| {
            mito.set_region_role_state_gracefully(region_id, SettableRegionRoleState::Follower)
        };
        downgrade(downgraded_before_sent(physical_region_id))
            .await
            .unwrap();
        let sent_at = Instant::now();
        downgrade(downgraded_after_sent(physical_region_id))
            .await
            .unwrap();

        let grant = |sent_at: Instant| {
            engine
                .set_region_role_with_lease(
                    physical_region_id,
                    RegionRole::Leader,
                    sent_at,
                    sent_at + LEASE,
                    Some(7),
                )
                .unwrap()
        };
        assert!(!grant(sent_at));
        assert_eq!(engine.role(physical_region_id), Some(RegionRole::Follower));
        assert_eq!(
            mito.role(utils::to_metadata_region_id(physical_region_id)),
            Some(metadata_role)
        );
        // Both regions record the grant, including the one that is not handed it.
        assert_candidate_lease_id_recorded(&mito, physical_region_id, Some(7));

        assert!(grant(Instant::now()));
        assert_eq!(engine.role(physical_region_id), Some(RegionRole::Leader));
    }

    #[rstest]
    #[case::data_first(false)]
    #[case::metadata_first(true)]
    #[tokio::test]
    async fn test_retry_catchup_after_partial_promotion(#[case] metadata_first: bool) {
        let env = TestEnv::new().await;
        env.init_metric_region().await;
        let (engine, mito) = (env.metric(), env.mito());
        mito.require_write_lease();
        mito.renew_node_lease(Instant::now() + LEASE);
        let id = env.default_physical_region_id();
        engine
            .set_region_role_state_gracefully(id, SettableRegionRoleState::Follower)
            .await
            .unwrap();
        let request = RegionCatchupRequest {
            set_writable: true,
            candidate_lease_id: Some(7),
            ..Default::default()
        };
        // Only one half of the first upgrade reached promotion before the reply was lost.
        let first = if metadata_first {
            utils::to_metadata_region_id(id)
        } else {
            utils::to_data_region_id(id)
        };
        mito.handle_request(first, RegionRequest::Catchup(request))
            .await
            .unwrap();
        assert_eq!(Some(RegionRole::Leader), mito.role(first));
        assert_eq!(Some(false), engine.is_confirmed_leader(id));

        let mut results = engine
            .handle_batch_catchup_requests(1, vec![(id, request)])
            .await
            .unwrap();
        assert_eq!(1, results.len());
        results.pop().unwrap().1.unwrap();
        for region_id in [
            utils::to_metadata_region_id(id),
            utils::to_data_region_id(id),
        ] {
            assert_eq!(Some(RegionRole::Leader), mito.role(region_id));
        }
        assert_eq!(Some(false), engine.is_confirmed_leader(id));
    }

    #[tokio::test]
    async fn test_physical_region_is_confirmed_leader_only_after_both_leader_leases() {
        let env = TestEnv::new().await;
        env.init_metric_region().await;
        let (engine, mito) = (env.metric(), env.mito());
        mito.require_write_lease();
        mito.renew_node_lease(Instant::now() + LEASE);
        let physical_region_id = env.default_physical_region_id();
        let metadata_region_id = utils::to_metadata_region_id(physical_region_id);
        // A logical region has no role of its own.
        assert_eq!(
            engine.is_confirmed_leader(env.default_logical_region_id()),
            None
        );
        for region_id in [
            metadata_region_id,
            utils::to_data_region_id(physical_region_id),
        ] {
            mito.set_region_role_state_gracefully(region_id, SettableRegionRoleState::Follower)
                .await
                .unwrap();
        }
        let catchup = RegionCatchupRequest {
            set_writable: true,
            candidate_lease_id: Some(7),
            ..Default::default()
        };
        engine
            .handle_batch_catchup_requests(1, vec![(physical_region_id, catchup)])
            .await
            .unwrap()
            .into_iter()
            .for_each(|(_, result)| {
                result.unwrap();
            });
        assert_eq!(engine.role(physical_region_id), Some(RegionRole::Leader));
        assert_eq!(engine.is_confirmed_leader(physical_region_id), Some(false));

        // A candidate lease leaves both waiting regions writable, and the physical region
        // unconfirmed, so an upgrade still catches it up.
        let sent_at = Instant::now();
        assert!(
            engine
                .set_region_role_with_lease(
                    physical_region_id,
                    RegionRole::Follower,
                    sent_at,
                    sent_at + LEASE,
                    Some(7),
                )
                .unwrap()
        );
        for region_id in [
            metadata_region_id,
            utils::to_data_region_id(physical_region_id),
        ] {
            assert_eq!(mito.role(region_id), Some(RegionRole::Leader));
        }
        assert_eq!(engine.role(physical_region_id), Some(RegionRole::Leader));
        assert_eq!(engine.is_confirmed_leader(physical_region_id), Some(false));

        // The data region still waits after the metadata region received its lease.
        mito.set_region_role_with_lease(
            metadata_region_id,
            RegionRole::Leader,
            sent_at,
            sent_at + LEASE,
            None,
        )
        .unwrap();
        assert_eq!(engine.is_confirmed_leader(physical_region_id), Some(false));

        engine
            .set_region_role_with_lease(
                physical_region_id,
                RegionRole::Leader,
                sent_at,
                sent_at + LEASE,
                None,
            )
            .unwrap();
        assert_eq!(engine.is_confirmed_leader(physical_region_id), Some(true));

        // A confirmed data region alone does not make the physical region confirmed.
        mito.set_region_role(metadata_region_id, RegionRole::Follower)
            .unwrap();
        assert_eq!(engine.is_confirmed_leader(physical_region_id), Some(false));
    }

    /// A physical Leader lease that the metadata region ignores is still recorded for the data
    /// region and extends its deadline.
    #[tokio::test]
    async fn test_lease_ignored_by_metadata_region_extends_data_deadline() {
        let env = TestEnv::new().await;
        env.init_metric_region().await;
        let (engine, mito) = (env.metric(), env.mito());
        let physical_region_id = env.default_physical_region_id();
        let metadata_region_id = utils::to_metadata_region_id(physical_region_id);
        let data_region_id = utils::to_data_region_id(physical_region_id);
        let start = Instant::now();
        mito.require_write_lease();
        mito.renew_node_lease(start + LEASE);
        mito.set_region_role_state_gracefully(data_region_id, SettableRegionRoleState::Follower)
            .await
            .unwrap();
        // The data region's catchup sets its deadline to the node lease's.
        let catchup = RegionCatchupRequest {
            set_writable: true,
            candidate_lease_id: Some(7),
            ..Default::default()
        };
        mito.handle_request(data_region_id, RegionRequest::Catchup(catchup))
            .await
            .unwrap();
        mito.renew_node_lease(start + 10 * LEASE);
        let sent_at = Instant::now();
        mito.set_region_role_state_gracefully(
            metadata_region_id,
            SettableRegionRoleState::Follower,
        )
        .await
        .unwrap();
        // The metadata region was downgraded after `sent_at`, so it ignores the lease.
        let promoted = engine
            .set_region_role_with_lease(
                physical_region_id,
                RegionRole::Leader,
                sent_at,
                start + 5 * LEASE,
                None,
            )
            .unwrap();
        assert!(!promoted);

        // Past the deadline the data region's catchup set, before the lease's.
        mito.freeze_lease_clock(start + 2 * LEASE);
        engine
            .handle_request(
                env.default_logical_region_id(),
                RegionRequest::Put(RegionPutRequest {
                    skip_wal: false,
                    rows: Rows {
                        schema: row_schema_with_tags(&["job"]),
                        rows: build_rows(1, 5),
                    },
                    hint: None,
                    partition_expr_version: None,
                }),
            )
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn test_candidate_lease_id_reaches_metadata_and_data_regions() {
        let env = TestEnv::new().await;
        env.init_metric_region().await;
        let (engine, mito) = (env.metric(), env.mito());
        let physical_region_id = env.default_physical_region_id();
        let sent_at = Instant::now();

        engine
            .set_region_role_with_lease(
                physical_region_id,
                RegionRole::Follower,
                sent_at,
                sent_at + LEASE,
                Some(7),
            )
            .unwrap();

        assert_candidate_lease_id_recorded(&mito, physical_region_id, Some(7));
    }

    #[tokio::test]
    async fn test_reopen_loads_logical_regions_created_elsewhere() {
        let env = TestEnv::new().await;
        env.init_metric_region().await;
        let engine = env.metric();
        let physical_region_id = env.default_physical_region_id();
        let open = || RegionRequest::Open(open_default_physical_region_request());
        let close = || RegionRequest::Close(RegionCloseRequest::default());
        // Fills the metadata cache, which outlives the close.
        engine
            .get_metadata(env.default_logical_region_id())
            .await
            .unwrap();
        engine
            .handle_request(physical_region_id, close())
            .await
            .unwrap();

        // Another node takes over the region and creates a logical region.
        let other = MetricEngine::try_new(env.mito(), Default::default()).unwrap();
        other
            .handle_request(physical_region_id, open())
            .await
            .unwrap();
        other
            .set_region_role(physical_region_id, RegionRole::Leader)
            .unwrap();
        let new_logical = RegionId::new(4, 2);
        other
            .handle_request(
                new_logical,
                RegionRequest::Create(create_logical_region_request(
                    &["job"],
                    physical_region_id,
                    "test/4",
                )),
            )
            .await
            .unwrap();
        other
            .handle_request(physical_region_id, close())
            .await
            .unwrap();

        engine
            .handle_request(physical_region_id, open())
            .await
            .unwrap();
        let metadata = engine.get_metadata(new_logical).await.unwrap();
        assert!(metadata.column_by_name("job").is_some());
    }

    #[tokio::test]
    async fn test_recover_states_waits_for_uncached_logical_region_fill() {
        let env = TestEnv::new().await;
        env.init_metric_region().await;
        let inner = env.metric().inner.clone();
        let physical_region_id = env.default_physical_region_id();
        let logical_region_id = env.default_logical_region_id();
        let options = *inner
            .state
            .read()
            .unwrap()
            .physical_region_states()
            .get(&physical_region_id)
            .unwrap()
            .options();
        inner
            .state
            .write()
            .unwrap()
            .invalid_logical_regions_cache([logical_region_id]);

        // A column load that has taken the read lock and is about to publish what it read.
        let fill_guard = inner
            .metadata_region
            .read_lock_logical_region(logical_region_id)
            .await
            .unwrap();
        let mut recovery = tokio::spawn({
            let inner = inner.clone();
            async move { inner.recover_states(physical_region_id, options).await }
        });
        assert!(
            tokio::time::timeout(std::time::Duration::from_millis(100), &mut recovery)
                .await
                .is_err()
        );
        inner
            .state
            .write()
            .unwrap()
            .set_logical_columns(logical_region_id, Arc::from([]));
        drop(fill_guard);
        recovery.await.unwrap().unwrap();

        assert!(
            !inner
                .state
                .read()
                .unwrap()
                .logical_columns()
                .contains_key(&logical_region_id)
        );
    }

    #[tokio::test]
    async fn test_role() {
        let env = TestEnv::new().await;
        env.init_metric_region().await;

        let logical_region_id = env.default_logical_region_id();
        let physical_region_id = env.default_physical_region_id();

        assert!(env.metric().role(logical_region_id).is_none());
        assert!(env.metric().role(physical_region_id).is_some());
    }

    #[tokio::test]
    async fn test_region_disk_usage() {
        let env = TestEnv::new().await;
        env.init_metric_region().await;

        let logical_region_id = env.default_logical_region_id();
        let physical_region_id = env.default_physical_region_id();

        let metric = env.metric();
        let mito = env.mito();
        assert!(metric.region_statistic(logical_region_id).is_none());
        assert!(metric.heartbeat_statistic(logical_region_id).is_none());

        assert!(mito.refresh_region_storage_stats_while(|| true));
        let before = metric.region_statistic(physical_region_id).unwrap();
        metric
            .handle_request(
                logical_region_id,
                RegionRequest::Put(RegionPutRequest {
                    skip_wal: false,
                    rows: Rows {
                        schema: row_schema_with_tags(&["job"]),
                        rows: build_rows(1, 5),
                    },
                    hint: None,
                    partition_expr_version: None,
                }),
            )
            .await
            .unwrap();

        let live = metric.region_statistic(physical_region_id).unwrap();
        assert_eq!(before.num_rows + 5, live.num_rows);
        let sampled = metric.heartbeat_statistic(physical_region_id).unwrap();
        assert_eq!(before.num_rows, sampled.num_rows);
        assert_eq!(before.memtable_size, sampled.memtable_size);
        assert_eq!(live.manifest, sampled.manifest);

        assert!(mito.refresh_region_storage_stats_while(|| true));
        let refreshed = metric.heartbeat_statistic(physical_region_id).unwrap();
        assert_eq!(live.num_rows, refreshed.num_rows);
        assert_eq!(live.max_timestamp, refreshed.max_timestamp);
    }

    #[tokio::test]
    async fn test_open_region_failure() {
        let env = TestEnv::new().await;
        env.init_metric_region().await;
        let physical_region_id = env.default_physical_region_id();

        let metric_engine = env.metric();
        metric_engine
            .handle_request(
                physical_region_id,
                RegionRequest::Flush(RegionFlushRequest::default()),
            )
            .await
            .unwrap();

        let path = region_dir_from_table_dir(
            &TestEnv::default_table_dir(),
            physical_region_id,
            PathType::Metadata,
        );
        let object_store = env.get_object_store().unwrap();
        let list = object_store.list(&path).await.unwrap();
        // Delete parquet files in metadata region
        for entry in list {
            if entry.metadata().is_dir() {
                continue;
            }
            if entry.name().ends_with("parquet") {
                info!("deleting {}", entry.path());
                object_store.delete(entry.path()).await.unwrap();
            }
        }

        let physical_region_option = [(PHYSICAL_TABLE_METADATA_KEY.to_string(), String::new())]
            .into_iter()
            .collect();
        let open_request = RegionOpenRequest {
            engine: METRIC_ENGINE_NAME.to_string(),
            table_dir: TestEnv::default_table_dir(),
            path_type: PathType::Bare,
            options: physical_region_option,
            skip_wal_replay: false,
            checkpoint: None,
            requirements: Default::default(),
        };
        // Opening an already opened region should succeed.
        // Since the region is already open, no metadata recovery operations will be performed.
        metric_engine
            .handle_request(physical_region_id, RegionRequest::Open(open_request))
            .await
            .unwrap();

        // Close the region
        metric_engine
            .handle_request(
                physical_region_id,
                RegionRequest::Close(RegionCloseRequest::default()),
            )
            .await
            .unwrap();

        // Try to reopen region.
        let physical_region_option = [(PHYSICAL_TABLE_METADATA_KEY.to_string(), String::new())]
            .into_iter()
            .collect();
        let open_request = RegionOpenRequest {
            engine: METRIC_ENGINE_NAME.to_string(),
            table_dir: TestEnv::default_table_dir(),
            path_type: PathType::Bare,
            options: physical_region_option,
            skip_wal_replay: false,
            checkpoint: None,
            requirements: Default::default(),
        };
        let err = metric_engine
            .handle_request(physical_region_id, RegionRequest::Open(open_request))
            .await
            .unwrap_err();
        // Failed to open region because of missing parquet files.
        assert_eq!(err.status_code(), StatusCode::StorageUnavailable);

        let mito_engine = metric_engine.mito();
        let data_region_id = utils::to_data_region_id(physical_region_id);
        let metadata_region_id = utils::to_metadata_region_id(physical_region_id);
        // The metadata/data region should be closed.
        let err = mito_engine.get_metadata(data_region_id).await.unwrap_err();
        assert_eq!(err.status_code(), StatusCode::RegionNotFound);
        let err = mito_engine
            .get_metadata(metadata_region_id)
            .await
            .unwrap_err();
        assert_eq!(err.status_code(), StatusCode::RegionNotFound);
    }

    #[tokio::test]
    async fn test_batch_open_registered_region_recovery_failure_closes_and_cleans_state() {
        let env = TestEnv::new().await;
        env.init_metric_region().await;
        let physical_region_id = env.default_physical_region_id();
        let data_region_id = utils::to_data_region_id(physical_region_id);
        let metadata_region_id = utils::to_metadata_region_id(physical_region_id);

        let metric_engine = env.metric();
        metric_engine
            .handle_request(
                physical_region_id,
                RegionRequest::Flush(RegionFlushRequest::default()),
            )
            .await
            .unwrap();

        let metadata_region_dir = region_dir_from_table_dir(
            &TestEnv::default_table_dir(),
            physical_region_id,
            PathType::Metadata,
        );
        let data_region_dir = region_dir_from_table_dir(
            &TestEnv::default_table_dir(),
            data_region_id,
            PathType::Data,
        );
        let object_store = env.get_object_store().unwrap();
        let list = object_store.list(&metadata_region_dir).await.unwrap();
        let mut deleted_ssts = 0;
        for entry in list {
            if entry.metadata().is_dir() {
                continue;
            }
            if entry.name().ends_with("parquet") {
                info!("deleting {}", entry.path());
                object_store.delete(entry.path()).await.unwrap();
                deleted_ssts += 1;
            }
        }
        assert!(deleted_ssts > 0);
        assert!(
            metric_engine
                .inner
                .state
                .read()
                .unwrap()
                .exist_physical_region(data_region_id)
        );

        let responses = metric_engine
            .handle_batch_open_requests(
                1,
                vec![(physical_region_id, open_default_physical_region_request())],
            )
            .await
            .unwrap();
        assert_eq!(responses.len(), 1);
        let (region_id, response) = responses.into_iter().next().unwrap();
        assert_eq!(region_id, physical_region_id);
        let err = response.unwrap_err();
        assert_eq!(err.status_code(), StatusCode::StorageUnavailable);

        let mito_engine = metric_engine.mito();
        assert!(mito_engine.find_region(data_region_id).is_none());
        assert!(mito_engine.find_region(metadata_region_id).is_none());
        assert!(
            !metric_engine
                .inner
                .state
                .read()
                .unwrap()
                .exist_physical_region(data_region_id)
        );

        let clean_up_request = RegionCleanUpRequest {
            engine: METRIC_ENGINE_NAME.to_string(),
            table_dir: TestEnv::default_table_dir(),
            path_type: PathType::Bare,
            options: [(PHYSICAL_TABLE_METADATA_KEY.to_string(), String::new())]
                .into_iter()
                .collect(),
        };
        metric_engine
            .handle_request(physical_region_id, RegionRequest::CleanUp(clean_up_request))
            .await
            .unwrap();
        assert!(!object_store.exists(&metadata_region_dir).await.unwrap());
        assert!(!object_store.exists(&data_region_dir).await.unwrap());
    }

    #[tokio::test]
    async fn test_catchup_regions() {
        common_telemetry::init_default_ut_logging();
        maybe_skip_kafka_log_store_integration_test!();
        let kafka_log_store_factory = kafka_log_store_factory().unwrap();
        let mito_env = mito2::test_util::TestEnv::new()
            .await
            .with_log_store_factory(kafka_log_store_factory.clone());
        let env = TestEnv::with_mito_env(mito_env).await;
        let table_dir = |region_id| format!("table/{region_id}");
        let mut physical_region_ids = vec![];
        let mut logical_region_ids = vec![];

        let num_topics = 3;
        let num_physical_regions = 8;
        let num_logical_regions = 16;
        let parallelism = 2;
        let mut topics = Vec::with_capacity(num_topics);
        for _ in 0..num_topics {
            let topic = prepare_test_for_kafka_log_store(&kafka_log_store_factory)
                .await
                .unwrap();
            topics.push(topic);
        }

        let topic_idx = |id| (id as usize) % num_topics;
        // Creates physical regions
        for i in 0..num_physical_regions {
            let physical_region_id = RegionId::new(1, i);
            physical_region_ids.push(physical_region_id);

            let wal_options = WalOptions::Kafka(KafkaWalOptions::new(topics[topic_idx(i)].clone()));
            env.create_physical_region(
                physical_region_id,
                &table_dir(physical_region_id),
                vec![(
                    WAL_OPTIONS_KEY.to_string(),
                    serde_json::to_string(&wal_options).unwrap(),
                )],
            )
            .await;
            // Creates logical regions for each physical region
            for j in 0..num_logical_regions {
                let logical_region_id = RegionId::new(1024 + i, j);
                logical_region_ids.push(logical_region_id);
                env.create_logical_region(physical_region_id, logical_region_id)
                    .await;
            }
        }

        let metric_engine = env.metric();
        // Closes all regions
        for region_id in logical_region_ids.iter().chain(physical_region_ids.iter()) {
            metric_engine
                .handle_request(
                    *region_id,
                    RegionRequest::Close(RegionCloseRequest::default()),
                )
                .await
                .unwrap();
        }

        // Opens all regions and skip the wal
        let requests = physical_region_ids
            .iter()
            .enumerate()
            .map(|(idx, region_id)| {
                let mut options = HashMap::new();
                let wal_options =
                    WalOptions::Kafka(KafkaWalOptions::new(topics[topic_idx(idx as u32)].clone()));
                options.insert(PHYSICAL_TABLE_METADATA_KEY.to_string(), String::new());
                options.insert(
                    WAL_OPTIONS_KEY.to_string(),
                    serde_json::to_string(&wal_options).unwrap(),
                );
                (
                    *region_id,
                    RegionOpenRequest {
                        engine: METRIC_ENGINE_NAME.to_string(),
                        table_dir: table_dir(*region_id),
                        path_type: PathType::Bare,
                        options: options.clone(),
                        skip_wal_replay: true,
                        checkpoint: None,
                        requirements: Default::default(),
                    },
                )
            })
            .collect::<Vec<_>>();
        info!("Open batch regions with parallelism: {parallelism}");
        metric_engine
            .handle_batch_open_requests(parallelism, requests)
            .await
            .unwrap();
        {
            let state = metric_engine.inner.state.read().unwrap();
            for logical_region in &logical_region_ids {
                assert!(!state.logical_regions().contains_key(logical_region));
            }
        }

        let catch_requests = physical_region_ids
            .iter()
            .map(|region_id| {
                (
                    *region_id,
                    RegionCatchupRequest {
                        set_writable: true,
                        candidate_lease_id: Some(7),
                        ..Default::default()
                    },
                )
            })
            .collect::<Vec<_>>();
        metric_engine
            .handle_batch_catchup_requests(parallelism, catch_requests)
            .await
            .unwrap();
        {
            let state = metric_engine.inner.state.read().unwrap();
            for logical_region in &logical_region_ids {
                assert!(state.logical_regions().contains_key(logical_region));
            }
        }
    }

    #[tokio::test]
    async fn test_drop_region() {
        let env = TestEnv::new().await;
        let engine = env.metric();
        let physical_region_id1 = RegionId::new(1024, 0);
        let logical_region_id1 = RegionId::new(1025, 0);
        env.create_physical_region(physical_region_id1, "/test_dir1", vec![])
            .await;
        let region_create_request1 =
            create_logical_region_request(&["job"], physical_region_id1, "logical1");
        engine
            .handle_batch_ddl_requests(BatchRegionDdlRequest::Create(vec![(
                logical_region_id1,
                region_create_request1,
            )]))
            .await
            .unwrap();
        let err = engine
            .handle_request(
                physical_region_id1,
                RegionRequest::Drop(RegionDropRequest {
                    fast_path: false,
                    force: false,
                    partial_drop: false,
                }),
            )
            .await
            .unwrap_err();
        assert_matches!(
            err.as_any().downcast_ref::<Error>().unwrap(),
            &Error::PhysicalRegionBusy { .. }
        );

        engine
            .handle_request(
                physical_region_id1,
                RegionRequest::Drop(RegionDropRequest {
                    fast_path: false,
                    force: true,
                    partial_drop: false,
                }),
            )
            .await
            .unwrap();
        assert!(
            engine
                .inner
                .state
                .read()
                .unwrap()
                .physical_region_states()
                .get(&physical_region_id1)
                .is_none()
        );
        assert!(
            engine
                .inner
                .state
                .read()
                .unwrap()
                .logical_regions()
                .get(&logical_region_id1)
                .is_none()
        );
    }

    /// Returns the physical and logical region counts.
    ///
    /// The gauges are process-global. Nextest runs each test in its own process, so no other test
    /// moves them while a test runs.
    fn region_counts() -> (i64, i64) {
        (PHYSICAL_REGION_COUNT.get(), LOGICAL_REGION_COUNT.get())
    }

    async fn batch_open_physical_region(engine: &MetricEngine, physical_region_id: RegionId) {
        let responses = engine
            .handle_batch_open_requests(
                1,
                vec![(physical_region_id, open_default_physical_region_request())],
            )
            .await
            .unwrap();
        assert_eq!(responses.len(), 1);
        let (region_id, response) = responses.into_iter().next().unwrap();
        assert_eq!(region_id, physical_region_id);
        response.unwrap();
    }

    #[tokio::test]
    async fn test_region_count_gauges_after_batch_open_and_drop() {
        let env = TestEnv::new().await;
        let engine = env.metric();
        let physical_region_id = env.default_physical_region_id();
        let (physical, logical) = region_counts();
        env.init_metric_region().await;
        assert_eq!(PHYSICAL_REGION_COUNT.get(), physical + 1);
        engine
            .handle_request(
                physical_region_id,
                RegionRequest::Close(RegionCloseRequest::default()),
            )
            .await
            .unwrap();
        assert_eq!(PHYSICAL_REGION_COUNT.get(), physical);

        batch_open_physical_region(&engine, physical_region_id).await;
        assert_eq!(PHYSICAL_REGION_COUNT.get(), physical + 1);
        // Opening an opened region again must not count it twice.
        let opened = region_counts();
        batch_open_physical_region(&engine, physical_region_id).await;
        assert_eq!(region_counts(), opened);

        engine
            .set_region_role(physical_region_id, RegionRole::Leader)
            .unwrap();
        engine
            .handle_request(
                physical_region_id,
                RegionRequest::Drop(RegionDropRequest {
                    fast_path: false,
                    force: true,
                    partial_drop: false,
                }),
            )
            .await
            .unwrap();
        assert_eq!(region_counts(), (physical, logical));
    }

    #[tokio::test]
    async fn test_logical_region_count_after_create_close_reopen_and_drop() {
        let env = TestEnv::new().await;
        let engine = env.metric();
        let physical_region_id = env.default_physical_region_id();
        let (physical, logical) = region_counts();
        env.init_metric_region().await;
        let dropped_logical_region_id = RegionId::new(4, 2);
        env.create_logical_region(physical_region_id, dropped_logical_region_id)
            .await;
        assert_eq!(region_counts(), (physical + 1, logical + 2));

        engine
            .handle_request(
                physical_region_id,
                RegionRequest::Close(RegionCloseRequest::default()),
            )
            .await
            .unwrap();
        assert_eq!(region_counts(), (physical, logical));

        engine
            .handle_request(
                physical_region_id,
                RegionRequest::Open(open_default_physical_region_request()),
            )
            .await
            .unwrap();
        assert_eq!(region_counts(), (physical + 1, logical + 2));

        engine
            .set_region_role(physical_region_id, RegionRole::Leader)
            .unwrap();
        engine
            .handle_request(
                dropped_logical_region_id,
                RegionRequest::Drop(RegionDropRequest {
                    fast_path: false,
                    force: false,
                    partial_drop: false,
                }),
            )
            .await
            .unwrap();
        assert_eq!(region_counts(), (physical + 1, logical + 1));
    }

    #[tokio::test]
    async fn test_overlapping_batch_open_opposite_orders_do_not_deadlock() {
        let env = TestEnv::new().await;
        let engine = env.metric();
        let r1 = RegionId::new(1024, 0);
        let r2 = RegionId::new(1024, 1);
        let table_dir = TestEnv::default_table_dir();
        env.create_physical_region(r1, &table_dir, vec![]).await;
        env.create_physical_region(r2, &table_dir, vec![]).await;

        for region_id in [r1, r2] {
            engine
                .handle_request(
                    region_id,
                    RegionRequest::Close(RegionCloseRequest::default()),
                )
                .await
                .unwrap();
        }

        // Holds `r1` while launching `[r1, r2]` and `[r2, r1]` concurrently. Ascending lock
        // acquisition requires both batches to wait on `r1` first without locking `r2`.
        let hold_r1 = engine.inner.lock_physical_region_lifecycle(r1).await;
        let mut batch_asc = tokio::spawn({
            let engine = engine.clone();
            async move {
                engine
                    .handle_batch_open_requests(
                        2,
                        vec![
                            (r1, open_default_physical_region_request()),
                            (r2, open_default_physical_region_request()),
                        ],
                    )
                    .await
            }
        });
        let mut batch_desc = tokio::spawn({
            let engine = engine.clone();
            async move {
                engine
                    .handle_batch_open_requests(
                        2,
                        vec![
                            (r2, open_default_physical_region_request()),
                            (r1, open_default_physical_region_request()),
                        ],
                    )
                    .await
            }
        });

        assert!(
            tokio::time::timeout(std::time::Duration::from_millis(50), &mut batch_asc)
                .await
                .is_err()
        );
        assert!(
            tokio::time::timeout(std::time::Duration::from_millis(50), &mut batch_desc)
                .await
                .is_err()
        );
        let hold_r2 = tokio::time::timeout(
            std::time::Duration::from_secs(1),
            engine.inner.lock_physical_region_lifecycle(r2),
        )
        .await
        .expect("descending batch open must acquire r1 before r2");
        drop(hold_r2);
        drop(hold_r1);

        let (res_asc, res_desc) = tokio::time::timeout(std::time::Duration::from_secs(10), async {
            tokio::join!(batch_asc, batch_desc)
        })
        .await
        .expect("overlapping opposite-order batch opens must not deadlock");

        for batch in [res_asc.unwrap().unwrap(), res_desc.unwrap().unwrap()] {
            assert_eq!(batch.len(), 2);
            for (_, result) in batch {
                result.unwrap();
            }
        }
        for region_id in [r1, r2] {
            let data_id = utils::to_data_region_id(region_id);
            let meta_id = utils::to_metadata_region_id(region_id);
            assert!(engine.mito().is_region_exists(meta_id));
            assert!(engine.mito().is_region_exists(data_id));
            assert!(
                engine
                    .inner
                    .state
                    .read()
                    .unwrap()
                    .exist_physical_region(data_id)
            );
        }
        assert!(engine.inner.physical_region_lifecycle_locks.is_empty());
    }
}
