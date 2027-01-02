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

use std::time::Instant;

use common_telemetry::info;
use snafu::{OptionExt, ResultExt, ensure};
use store_api::region_engine::{RegionEngine, RegionManifestInfo, SyncRegionFromResponse};
use store_api::storage::RegionId;

use crate::engine::MetricEngineInner;
use crate::error::{
    MetricManifestInfoSnafu, MitoSyncOperationSnafu, PhysicalRegionNotFoundSnafu, Result,
};
use crate::utils;

impl MetricEngineInner {
    /// Syncs a follower's data and metadata manifests and returns newly opened logical regions.
    ///
    /// A retry recovers logical regions only when metadata advances. If the data
    /// sync fails, the follower must still have its previous metadata version.
    pub async fn sync_region_from_manifest(
        &self,
        region_id: RegionId,
        manifest_info: RegionManifestInfo,
    ) -> Result<SyncRegionFromResponse> {
        ensure!(
            manifest_info.is_metric(),
            MetricManifestInfoSnafu { region_id }
        );

        let data_region_id = utils::to_data_region_id(region_id);
        let data_manifest_version = manifest_info.data_manifest_version();
        let data_flushed_entry_id = manifest_info.data_flushed_entry_id();
        let data_region_manifest =
            RegionManifestInfo::mito(data_manifest_version, data_flushed_entry_id, 0);
        let data_synced = self
            .mito
            .sync_region(data_region_id, data_region_manifest.into())
            .await
            .context(MitoSyncOperationSnafu)?
            .is_data_synced();

        let metadata_region_id = utils::to_metadata_region_id(region_id);
        let metadata_manifest_version = manifest_info
            .metadata_manifest_version()
            .unwrap_or_default();
        let metadata_flushed_entry_id = manifest_info
            .metadata_flushed_entry_id()
            .unwrap_or_default();
        let metadata_region_manifest =
            RegionManifestInfo::mito(metadata_manifest_version, metadata_flushed_entry_id, 0);
        let metadata_synced = self
            .mito
            .sync_region(metadata_region_id, metadata_region_manifest.into())
            .await
            .context(MitoSyncOperationSnafu)?
            .is_data_synced();

        if !metadata_synced {
            return Ok(SyncRegionFromResponse::Metric {
                metadata_synced,
                data_synced,
                new_opened_logical_region_ids: vec![],
            });
        }

        let now = Instant::now();
        let physical_region_options = *self
            .state
            .read()
            .unwrap()
            .physical_region_states()
            .get(&data_region_id)
            .context(PhysicalRegionNotFoundSnafu {
                region_id: data_region_id,
            })?
            .options();
        let new_opened_logical_region_ids = self
            .recover_states(data_region_id, physical_region_options)
            .await?;
        info!(
            "Sync metadata region for physical region {}, cost: {:?}, new opened logical region ids: {:?}",
            data_region_id,
            now.elapsed(),
            new_opened_logical_region_ids
        );

        Ok(SyncRegionFromResponse::Metric {
            metadata_synced,
            data_synced,
            new_opened_logical_region_ids,
        })
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::time::{Duration, Instant};

    use api::v1::SemanticType;
    use common_error::ext::ErrorExt;
    use common_error::status_code::StatusCode;
    use common_query::prelude::greptime_timestamp;
    use common_telemetry::info;
    use datatypes::data_type::ConcreteDataType;
    use datatypes::schema::ColumnSchema;
    use store_api::metadata::ColumnMetadata;
    use store_api::region_engine::{
        RegionEngine, RegionManifestInfo, RegionRole, SyncRegionFromResponse,
    };
    use store_api::region_request::{
        AddColumn, AlterKind, RegionAlterRequest, RegionCatchupRequest, RegionFlushRequest,
        RegionRequest,
    };
    use store_api::storage::RegionId;

    use crate::test_util::TestEnv;
    use crate::utils;

    #[tokio::test]
    async fn test_sync_region_with_new_created_logical_regions() {
        common_telemetry::init_default_ut_logging();
        let mut env = TestEnv::with_prefix("sync_with_new_created_logical_regions").await;
        env.init_metric_region().await;

        info!("creating follower engine");
        // Create a follower engine.
        let (_follower_mito, follower_metric) = env.create_follower_engine().await;

        let physical_region_id = env.default_physical_region_id();

        // Flushes the physical region
        let metric_engine = env.metric();
        metric_engine
            .handle_request(
                env.default_physical_region_id(),
                RegionRequest::Flush(RegionFlushRequest::default()),
            )
            .await
            .unwrap();

        let response = follower_metric
            .sync_region(
                physical_region_id,
                RegionManifestInfo::metric(1, 0, 1, 0).into(),
            )
            .await
            .unwrap();
        assert!(response.is_metric());
        let new_opened_logical_region_ids = response.new_opened_logical_region_ids().unwrap();
        assert_eq!(new_opened_logical_region_ids, vec![RegionId::new(3, 2)]);

        // Sync again, no new logical region should be opened
        let response = follower_metric
            .sync_region(
                physical_region_id,
                RegionManifestInfo::metric(1, 0, 1, 0).into(),
            )
            .await
            .unwrap();
        assert!(response.is_metric());
        let new_opened_logical_region_ids = response.new_opened_logical_region_ids().unwrap();
        assert!(new_opened_logical_region_ids.is_empty());
    }

    #[rstest::rstest]
    #[case::data_busy(false)]
    #[case::metadata_busy(true)]
    #[tokio::test]
    async fn test_sync_retry_registers_logical_region(#[case] metadata_busy: bool) {
        let mut env = TestEnv::with_prefix("sync-retry").await;
        let physical = env.default_physical_region_id();
        let logical = env.default_logical_region_id();
        env.create_physical_region(physical, &TestEnv::default_table_dir(), vec![])
            .await;
        let (mito, follower) = env.create_follower_engine().await;

        // A demoted region still waiting for its first Leader lease refuses Sync.
        let blocked = if metadata_busy {
            utils::to_metadata_region_id(physical)
        } else {
            utils::to_data_region_id(physical)
        };
        mito.require_write_lease();
        mito.renew_node_lease(Instant::now() + Duration::from_secs(60));
        let catchup = RegionCatchupRequest {
            set_writable: true,
            ..Default::default()
        };
        mito.handle_request(blocked, RegionRequest::Catchup(catchup))
            .await
            .unwrap();
        mito.set_region_role(blocked, RegionRole::Follower).unwrap();

        // Adding the first tag changes the data schema as well as the logical metadata.
        env.create_logical_region(physical, logical).await;
        let leader = env.metric();
        leader
            .handle_request(
                physical,
                RegionRequest::Flush(RegionFlushRequest::default()),
            )
            .await
            .unwrap();
        let target = leader.region_statistic(physical).unwrap().manifest;
        let sync = || follower.sync_region(physical, target.clone().into());

        let err = sync().await.unwrap_err();
        assert_eq!(StatusCode::RegionBusy, err.status_code());
        assert!(!follower.is_logical_region(logical));

        // Confirm the promotion and return to Follower before retrying the same versions.
        mito.set_region_role(blocked, RegionRole::Leader).unwrap();
        mito.set_region_role(blocked, RegionRole::Follower).unwrap();
        let SyncRegionFromResponse::Metric {
            metadata_synced,
            data_synced,
            new_opened_logical_region_ids,
        } = sync().await.unwrap()
        else {
            panic!("expected a metric sync response");
        };
        assert_eq!(vec![logical], new_opened_logical_region_ids);
        assert!(follower.is_logical_region(logical));
        assert!(metadata_synced);
        // When metadata was busy, data already reached its target on the first attempt.
        assert_eq!(!metadata_busy, data_synced);

        let repeated = sync().await.unwrap();
        assert_eq!(Some(vec![]), repeated.new_opened_logical_region_ids());
    }

    fn test_alter_logical_region_request() -> RegionAlterRequest {
        RegionAlterRequest {
            kind: AlterKind::AddColumns {
                columns: vec![AddColumn {
                    column_metadata: ColumnMetadata {
                        column_id: 0,
                        semantic_type: SemanticType::Tag,
                        column_schema: ColumnSchema::new(
                            "tag1",
                            ConcreteDataType::string_datatype(),
                            false,
                        ),
                    },
                    location: None,
                }],
            },
        }
    }

    #[tokio::test]
    async fn test_sync_region_alter_alter_logical_region() {
        common_telemetry::init_default_ut_logging();
        let mut env = TestEnv::with_prefix("sync_region_alter_alter_logical_region").await;
        env.init_metric_region().await;

        info!("creating follower engine");
        let physical_region_id = env.default_physical_region_id();
        // Flushes the physical region
        let metric_engine = env.metric();
        metric_engine
            .handle_request(
                env.default_physical_region_id(),
                RegionRequest::Flush(RegionFlushRequest::default()),
            )
            .await
            .unwrap();

        // Create a follower engine.
        let (_follower_mito, follower_metric) = env.create_follower_engine().await;
        let metric_engine = env.metric();
        let engine_inner = env.metric().inner;
        let region_id = env.default_logical_region_id();
        // Fills the follower's caches with the schema before the alter.
        let metadata = follower_metric.get_metadata(region_id).await.unwrap();
        assert!(metadata.column_by_name("tag1").is_none());
        let request = test_alter_logical_region_request();

        engine_inner
            .alter_logical_regions(
                physical_region_id,
                vec![(region_id, request)],
                &mut HashMap::new(),
            )
            .await
            .unwrap();

        // Flushes the physical region
        metric_engine
            .handle_request(
                env.default_physical_region_id(),
                RegionRequest::Flush(RegionFlushRequest::default()),
            )
            .await
            .unwrap();

        // Sync the follower engine
        let response = follower_metric
            .sync_region(
                physical_region_id,
                RegionManifestInfo::metric(2, 0, 2, 0).into(),
            )
            .await
            .unwrap();
        assert!(response.is_metric());
        let new_opened_logical_region_ids = response.new_opened_logical_region_ids().unwrap();
        assert!(new_opened_logical_region_ids.is_empty());

        let metadata = follower_metric.get_metadata(region_id).await.unwrap();
        assert_eq!(
            metadata.column_by_name("tag1").unwrap().semantic_type,
            SemanticType::Tag
        );
        assert_eq!(
            metadata
                .column_by_name(greptime_timestamp())
                .unwrap()
                .semantic_type,
            SemanticType::Timestamp
        );
    }
}
