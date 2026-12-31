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

use snafu::ResultExt;
use store_api::region_engine::{RegionEngine, RegionRole};
use store_api::region_request::{
    AffectedRows, RegionFlushReason, RegionFlushRequest, RegionRequest,
};
use store_api::storage::RegionId;

use crate::engine::MetricEngineInner;
use crate::error::{MitoFlushOperationSnafu, Result, UnsupportedRegionRequestSnafu};
use crate::utils;

impl MetricEngineInner {
    pub async fn flush_region(
        &self,
        region_id: RegionId,
        req: RegionFlushRequest,
    ) -> Result<AffectedRows> {
        if !self.is_physical_region(region_id) {
            return UnsupportedRegionRequestSnafu {
                request: RegionRequest::Flush(req),
            }
            .fail();
        }

        let metadata_region_id = utils::to_metadata_region_id(region_id);
        // Flushes the metadata region as well, in full on a downgrade, as a downgrading region
        // flushes a request without a reason. Its next leader's catchup would replay what is left
        // (see `mito_catchup_requests`), but a full flush leaves that replay nothing to read and
        // lets a candidate that opens from the SSTs load every logical region and none that the
        // source dropped.
        // A downgrade retried after an earlier attempt flushed the metadata region and made only
        // it a Follower skips it, as a Follower is not flushable; a Follower that still holds rows
        // gets the flush, which fails.
        let downgrading = req.reason == Some(RegionFlushReason::Downgrading);
        let skip_metadata = downgrading
            && self.mito.role(metadata_region_id) == Some(RegionRole::Follower)
            && self.mito.is_memtable_empty(metadata_region_id) == Some(true);
        if !skip_metadata {
            let metadata_req = RegionFlushRequest {
                reason: req.reason.filter(|_| !downgrading),
                ..req.clone()
            };
            self.mito
                .handle_request(metadata_region_id, RegionRequest::Flush(metadata_req))
                .await
                .context(MitoFlushOperationSnafu)
                .map(|response| response.affected_rows)?;
        }

        let data_region_id = utils::to_data_region_id(region_id);
        self.mito
            .handle_request(data_region_id, RegionRequest::Flush(req.clone()))
            .await
            .context(MitoFlushOperationSnafu)
            .map(|response| response.affected_rows)
    }
}

#[cfg(test)]
mod tests {
    use std::time::{Duration, Instant};

    use api::v1::Rows;
    use common_wal::config::object_store::{FIXED_DIRECTORY_GENERATION, ObjectStoreWalConfig};
    use common_wal::options::{ObjectStoreWalOptions, WAL_OPTIONS_KEY, WalOptions};
    use futures_util::TryStreamExt;
    use itertools::Itertools as _;
    use log_store::ObjectStoreLogStore;
    use mito2::config::{IndexBuildMode, MitoConfig};
    use mito2::test_util::TestEnv as MitoTestEnv;
    use object_store::ObjectStore;
    use object_store::services::Memory;
    use store_api::region_engine::{
        RegionRole, SetRegionRoleStateResponse, SettableRegionRoleState,
    };
    use store_api::region_request::RegionPutRequest;

    use super::*;
    use crate::test_util::{TestEnv, build_rows, row_schema_with_tags};

    #[tokio::test]
    async fn test_list_ssts_after_write_and_flush_metric() {
        // The manifest snapshot includes every index path immediately after flush.
        let mut config = MitoConfig::default();
        config.index.build_mode = IndexBuildMode::Sync;
        let env = TestEnv::with_mito_config("", config, Default::default()).await;
        let engine = env.metric();

        let phy_to_logi = vec![
            (
                RegionId::new(11, 1),
                vec![RegionId::new(1111, 11), RegionId::new(1111, 12)],
            ),
            (RegionId::new(11, 2), vec![RegionId::new(1111, 2)]),
            (RegionId::new(22, 42), vec![RegionId::new(2222, 42)]),
        ];

        for (phy_region_id, logi_region_ids) in &phy_to_logi {
            env.create_physical_region(*phy_region_id, &TestEnv::default_table_dir(), vec![])
                .await;
            for logi_region_id in logi_region_ids {
                env.create_logical_region(*phy_region_id, *logi_region_id)
                    .await;
            }
        }

        // write to logical regions
        for (_, logi_region_ids) in &phy_to_logi {
            for logi_region_id in logi_region_ids {
                let schema = row_schema_with_tags(&["job"]);
                let rows = build_rows(1, 10);
                let request = RegionRequest::Put(RegionPutRequest {
                    skip_wal: false,
                    rows: Rows { schema, rows },
                    hint: None,
                    partition_expr_version: None,
                });
                engine
                    .handle_request(*logi_region_id, request)
                    .await
                    .unwrap();
            }
        }

        for (phy_region_id, _) in &phy_to_logi {
            engine
                .handle_request(*phy_region_id, RegionRequest::Flush(Default::default()))
                .await
                .unwrap();
        }

        // list from manifest
        let mito = env.mito();
        let debug_format = mito
            .all_ssts_from_manifest()
            .await
            .into_iter()
            .map(|mut e| {
                e.file_path = e.file_path.replace(&e.file_id, "<file_id>");
                e.index_file_path = e
                    .index_file_path
                    .map(|path| path.replace(&e.file_id, "<file_id>"));
                e.file_id = "<file_id>".to_string();
                e.index_version = 0;
                e.max_row_group_uncompressed_size = 0;
                // Round down sizes to nearest 1000 to avoid exact size
                // comparisons that break when the SST format changes.
                e.file_size = e.file_size / 1000 * 1000;
                e.index_file_size = e.index_file_size.map(|s| s / 1000 * 1000);
                format!("\n{:?}", e)
            })
            .sorted()
            .collect::<Vec<_>>()
            .join("");
        assert_eq!(
            debug_format,
            r#"
ManifestSstEntry { table_dir: "test_metric_region/", region_id: 47244640257(11, 1), table_id: 11, region_number: 1, region_group: 0, region_sequence: 1, file_id: "<file_id>", index_version: 0, level: 0, file_path: "test_metric_region/11_0000000001/data/<file_id>.parquet", file_size: 3000, max_row_group_uncompressed_size: 0, index_file_path: Some("test_metric_region/11_0000000001/data/index/<file_id>.puffin"), index_file_size: Some(0), num_rows: 10, num_row_groups: 1, num_series: Some(1), min_ts: 0::Millisecond, max_ts: 9::Millisecond, sequence: Some(20), partition_expr: None, origin_region_id: 47244640257(11, 1), node_id: None, visible: true, primary_key_min: Some(b"\x80\0\0\x04\x01\0\0\x04W\x80\0\0\x03\x01)\x02K\x9f\xa5A\xb7\xb3\0\0\0\x02\x01\x01tag_0\0\0\0\x05"), primary_key_max: Some(b"\x80\0\0\x04\x01\0\0\x04W\x80\0\0\x03\x01)\x02K\x9f\xa5A\xb7\xb3\0\0\0\x02\x01\x01tag_0\0\0\0\x05"), file_format: "parquet", num_parts: 1 }
ManifestSstEntry { table_dir: "test_metric_region/", region_id: 47244640258(11, 2), table_id: 11, region_number: 2, region_group: 0, region_sequence: 2, file_id: "<file_id>", index_version: 0, level: 0, file_path: "test_metric_region/11_0000000002/data/<file_id>.parquet", file_size: 3000, max_row_group_uncompressed_size: 0, index_file_path: Some("test_metric_region/11_0000000002/data/index/<file_id>.puffin"), index_file_size: Some(0), num_rows: 10, num_row_groups: 1, num_series: Some(1), min_ts: 0::Millisecond, max_ts: 9::Millisecond, sequence: Some(10), partition_expr: None, origin_region_id: 47244640258(11, 2), node_id: None, visible: true, primary_key_min: Some(b"\x80\0\0\x04\x01\0\0\x04W\x80\0\0\x03\x01)\x02K\x9f\xa5A\xb7\xb3\0\0\0\x02\x01\x01tag_0\0\0\0\x05"), primary_key_max: Some(b"\x80\0\0\x04\x01\0\0\x04W\x80\0\0\x03\x01)\x02K\x9f\xa5A\xb7\xb3\0\0\0\x02\x01\x01tag_0\0\0\0\x05"), file_format: "parquet", num_parts: 1 }
ManifestSstEntry { table_dir: "test_metric_region/", region_id: 47261417473(11, 16777217), table_id: 11, region_number: 16777217, region_group: 1, region_sequence: 1, file_id: "<file_id>", index_version: 0, level: 0, file_path: "test_metric_region/11_0000000001/metadata/<file_id>.parquet", file_size: 4000, max_row_group_uncompressed_size: 0, index_file_path: None, index_file_size: None, num_rows: 8, num_row_groups: 1, num_series: Some(8), min_ts: 0::Millisecond, max_ts: 0::Millisecond, sequence: Some(8), partition_expr: None, origin_region_id: 47261417473(11, 16777217), node_id: None, visible: true, primary_key_min: Some(b"\x01\x01__column\t_4771708\t665867_Z\t3JlcHRpb\tWVfdGltZ\tXN0YW1w\0\x07"), primary_key_max: Some(b"\x01\x01__region\t_4771708\t665868\0\0\x06"), file_format: "parquet", num_parts: 1 }
ManifestSstEntry { table_dir: "test_metric_region/", region_id: 47261417474(11, 16777218), table_id: 11, region_number: 16777218, region_group: 1, region_sequence: 2, file_id: "<file_id>", index_version: 0, level: 0, file_path: "test_metric_region/11_0000000002/metadata/<file_id>.parquet", file_size: 4000, max_row_group_uncompressed_size: 0, index_file_path: None, index_file_size: None, num_rows: 4, num_row_groups: 1, num_series: Some(4), min_ts: 0::Millisecond, max_ts: 0::Millisecond, sequence: Some(4), partition_expr: None, origin_region_id: 47261417474(11, 16777218), node_id: None, visible: true, primary_key_min: Some(b"\x01\x01__column\t_4771708\t665858_Z\t3JlcHRpb\tWVfdGltZ\tXN0YW1w\0\x07"), primary_key_max: Some(b"\x01\x01__region\t_4771708\t665858\0\0\x06"), file_format: "parquet", num_parts: 1 }
ManifestSstEntry { table_dir: "test_metric_region/", region_id: 94489280554(22, 42), table_id: 22, region_number: 42, region_group: 0, region_sequence: 42, file_id: "<file_id>", index_version: 0, level: 0, file_path: "test_metric_region/22_0000000042/data/<file_id>.parquet", file_size: 3000, max_row_group_uncompressed_size: 0, index_file_path: Some("test_metric_region/22_0000000042/data/index/<file_id>.puffin"), index_file_size: Some(0), num_rows: 10, num_row_groups: 1, num_series: Some(1), min_ts: 0::Millisecond, max_ts: 9::Millisecond, sequence: Some(10), partition_expr: None, origin_region_id: 94489280554(22, 42), node_id: None, visible: true, primary_key_min: Some(b"\x80\0\0\x04\x01\0\0\x08\xae\x80\0\0\x03\x01)\x02K\x9f\xa5A\xb7\xb3\0\0\0\x02\x01\x01tag_0\0\0\0\x05"), primary_key_max: Some(b"\x80\0\0\x04\x01\0\0\x08\xae\x80\0\0\x03\x01)\x02K\x9f\xa5A\xb7\xb3\0\0\0\x02\x01\x01tag_0\0\0\0\x05"), file_format: "parquet", num_parts: 1 }
ManifestSstEntry { table_dir: "test_metric_region/", region_id: 94506057770(22, 16777258), table_id: 22, region_number: 16777258, region_group: 1, region_sequence: 42, file_id: "<file_id>", index_version: 0, level: 0, file_path: "test_metric_region/22_0000000042/metadata/<file_id>.parquet", file_size: 4000, max_row_group_uncompressed_size: 0, index_file_path: None, index_file_size: None, num_rows: 4, num_row_groups: 1, num_series: Some(4), min_ts: 0::Millisecond, max_ts: 0::Millisecond, sequence: Some(4), partition_expr: None, origin_region_id: 94506057770(22, 16777258), node_id: None, visible: true, primary_key_min: Some(b"\x01\x01__column\t_9543417\t331754_Z\t3JlcHRpb\tWVfdGltZ\tXN0YW1w\0\x07"), primary_key_max: Some(b"\x01\x01__region\t_9543417\t331754\0\0\x06"), file_format: "parquet", num_parts: 1 }"#,
        );
        // list from storage
        let storage_entries = mito
            .all_ssts_from_storage()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        let debug_format = storage_entries
            .into_iter()
            .map(|mut e| {
                let i = e.file_path.rfind('/').unwrap();
                e.file_path.replace_range(i..(i + 37), "/<file_id>");
                e.file_size = None;
                e.last_modified_ms = None;
                format!("\n{:?}", e)
            })
            .sorted()
            .collect::<Vec<_>>()
            .join("");
        assert_eq!(
            debug_format,
            r#"
StorageSstEntry { file_path: "test_metric_region/11_0000000001/data/<file_id>.parquet", file_size: None, last_modified_ms: None, node_id: None }
StorageSstEntry { file_path: "test_metric_region/11_0000000001/data/index/<file_id>.puffin", file_size: None, last_modified_ms: None, node_id: None }
StorageSstEntry { file_path: "test_metric_region/11_0000000001/metadata/<file_id>.parquet", file_size: None, last_modified_ms: None, node_id: None }
StorageSstEntry { file_path: "test_metric_region/11_0000000002/data/<file_id>.parquet", file_size: None, last_modified_ms: None, node_id: None }
StorageSstEntry { file_path: "test_metric_region/11_0000000002/data/index/<file_id>.puffin", file_size: None, last_modified_ms: None, node_id: None }
StorageSstEntry { file_path: "test_metric_region/11_0000000002/metadata/<file_id>.parquet", file_size: None, last_modified_ms: None, node_id: None }
StorageSstEntry { file_path: "test_metric_region/22_0000000042/data/<file_id>.parquet", file_size: None, last_modified_ms: None, node_id: None }
StorageSstEntry { file_path: "test_metric_region/22_0000000042/data/index/<file_id>.puffin", file_size: None, last_modified_ms: None, node_id: None }
StorageSstEntry { file_path: "test_metric_region/22_0000000042/metadata/<file_id>.parquet", file_size: None, last_modified_ms: None, node_id: None }"#
        );
    }

    /// A downgrade's flush of a physical region whose regions publish their manifests
    /// conditionally flushes the metadata region, whose next leader replays none of this node's
    /// WAL, and the data region only if it holds rows that are not in the WAL.
    #[rstest::rstest]
    #[case::logged(false)]
    #[case::skip_wal(true)]
    #[tokio::test]
    async fn test_downgrade_flushes_metadata_region(#[case] skip_wal: bool) {
        let config = ObjectStoreWalConfig::default();
        let wal = ObjectStoreLogStore::try_new(
            ObjectStore::new(Memory::default()).unwrap(),
            &config,
            0,
            FIXED_DIRECTORY_GENERATION,
        )
        .await
        .unwrap();
        let mut mito_env = MitoTestEnv::with_prefix("metric-downgrade-flush").await;
        let mito = mito_env
            .create_engine_with_log_store(MitoConfig::default(), wal)
            .await;
        mito.require_write_lease();
        let now = Instant::now();
        mito.freeze_lease_clock(now);
        let env = TestEnv::with_mito_engine(mito_env, mito.clone());
        let region_id = RegionId::new(1, 1);
        let wal_options = WalOptions::ObjectStore(ObjectStoreWalOptions::new(
            config.node_prefix(0, FIXED_DIRECTORY_GENERATION),
        ));
        env.create_physical_region(
            region_id,
            "test_metric_table",
            vec![(
                WAL_OPTIONS_KEY.to_string(),
                serde_json::to_string(&wal_options).unwrap(),
            )],
        )
        .await;
        let engine = env.metric();
        engine
            .set_region_role_with_lease(
                region_id,
                RegionRole::Leader,
                now,
                now + Duration::from_secs(10),
                None,
            )
            .unwrap();
        // The logical region's creation writes to the metadata region, its rows to the data region.
        let logical_region_id = RegionId::new(1024, 1);
        env.create_logical_region(region_id, logical_region_id)
            .await;
        let request = RegionRequest::Put(RegionPutRequest {
            skip_wal,
            rows: Rows {
                schema: row_schema_with_tags(&["job"]),
                rows: build_rows(1, 10),
            },
            hint: None,
            partition_expr_version: None,
        });
        engine
            .handle_request(logical_region_id, request)
            .await
            .unwrap();
        assert_eq!(skip_wal, engine.has_skip_wal_writes(region_id));
        let memtable_size = |region_id| mito.region_statistic(region_id).unwrap().memtable_size;
        let metadata_region_id = utils::to_metadata_region_id(region_id);
        assert_ne!(0, memtable_size(metadata_region_id));

        set_role(
            &engine,
            region_id,
            SettableRegionRoleState::DowngradingLeader,
        )
        .await;
        let flush = RegionFlushRequest {
            reason: Some(RegionFlushReason::Downgrading),
            ..Default::default()
        };
        engine
            .handle_request(region_id, RegionRequest::Flush(flush.clone()))
            .await
            .unwrap();
        assert_eq!(0, memtable_size(metadata_region_id));
        assert_eq!(
            skip_wal,
            memtable_size(utils::to_data_region_id(region_id)) == 0
        );
        assert!(!engine.has_skip_wal_writes(region_id));

        // An attempt that timed out after making only the metadata region a Follower is retried;
        // only a downgrade's flush skips that Follower.
        set_role(&mito, metadata_region_id, SettableRegionRoleState::Follower).await;
        let err = engine
            .handle_request(region_id, RegionRequest::Flush(Default::default()))
            .await
            .unwrap_err();
        assert!(
            format!("{err:?}").contains("is in Follower state"),
            "{err:?}"
        );
        engine
            .handle_request(region_id, RegionRequest::Flush(flush))
            .await
            .unwrap();
        set_role(&engine, region_id, SettableRegionRoleState::Follower).await;
    }

    async fn set_role(
        engine: &dyn RegionEngine,
        region_id: RegionId,
        state: SettableRegionRoleState,
    ) {
        let response = engine
            .set_region_role_state_gracefully(region_id, state)
            .await;
        assert!(
            matches!(response, Ok(SetRegionRoleStateResponse::Success(_))),
            "{response:?}"
        );
    }

    /// A downgrade's flush does not skip a metadata region that became a Follower while it still
    /// holds rows: the flush fails, as a Follower is not flushable.
    #[tokio::test]
    async fn test_downgrade_flush_fails_on_metadata_follower_with_rows() {
        let env = TestEnv::new().await;
        let region_id = RegionId::new(1, 1);
        env.create_physical_region(region_id, "test_metric_table", vec![])
            .await;
        env.create_logical_region(region_id, RegionId::new(1024, 1))
            .await;
        let metadata_region_id = utils::to_metadata_region_id(region_id);
        let mito = env.mito();
        assert_eq!(Some(false), mito.is_memtable_empty(metadata_region_id));
        let engine = env.metric();
        // A downgrade that made only the metadata region a Follower is retried.
        set_role(&mito, metadata_region_id, SettableRegionRoleState::Follower).await;
        set_role(
            &engine,
            region_id,
            SettableRegionRoleState::DowngradingLeader,
        )
        .await;
        let flush = RegionFlushRequest {
            reason: Some(RegionFlushReason::Downgrading),
            ..Default::default()
        };
        let err = engine
            .handle_request(region_id, RegionRequest::Flush(flush))
            .await
            .unwrap_err();
        assert!(
            format!("{err:?}").contains("is in Follower state"),
            "{err:?}"
        );
    }

    /// On the Noop WAL the metadata region's rows are outside the WAL, so the physical region
    /// reports skip-WAL writes before any data row, and a flush clears them.
    #[tokio::test]
    async fn test_metadata_rows_on_noop_wal_are_skip_wal_writes() {
        let env = TestEnv::new().await;
        let region_id = RegionId::new(1, 1);
        env.create_physical_region(
            region_id,
            "test_metric_table",
            vec![(
                WAL_OPTIONS_KEY.to_string(),
                serde_json::to_string(&WalOptions::Noop).unwrap(),
            )],
        )
        .await;
        env.create_logical_region(region_id, RegionId::new(1024, 1))
            .await;
        let engine = env.metric();
        assert!(engine.has_skip_wal_writes(region_id));

        engine
            .handle_request(region_id, RegionRequest::Flush(Default::default()))
            .await
            .unwrap();
        assert!(!engine.has_skip_wal_writes(region_id));
    }
}
