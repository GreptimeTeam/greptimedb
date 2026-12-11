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

use common_error::ext::BoxedError;
use common_telemetry::{info, warn};
use mito2::manifest::action::RegionEdit;
use mito2::region::MitoRegion;
use snafu::{OptionExt, ResultExt};
use store_api::region_engine::{MitoCopyRegionFromRequest, SyncRegionFromResponse};
use store_api::storage::{FileId, RegionId};

use crate::engine::MetricEngineInner;
use crate::error::{
    MissingFilesSnafu, MitoCopyRegionFromOperationSnafu, MitoEditRegionSnafu,
    MitoPauseCompactionOperationSnafu, PhysicalRegionNotFoundSnafu, Result,
};
use crate::utils;

impl MetricEngineInner {
    /// Syncs the logical regions from the source region to the target region in the metric engine.
    ///
    /// This operation:
    /// 1. Copies SST files from source metadata region to target metadata region
    /// 2. Transforms logical region metadata (updates region numbers to match target)
    /// 3. Edits target manifest to remove old file entries (copied files)
    /// 4. Recovers states and returns newly opened logical region IDs
    ///
    /// **Note**: Only the metadata region is synced. The data region is not affected.
    pub(crate) async fn sync_region_from_region(
        &self,
        region_id: RegionId,
        source_region_id: RegionId,
        parallelism: usize,
    ) -> Result<SyncRegionFromResponse> {
        let source_metadata_region_id = utils::to_metadata_region_id(source_region_id);
        let target_metadata_region_id = utils::to_metadata_region_id(region_id);
        let target_data_region_id = utils::to_data_region_id(region_id);
        let source_data_region_id = utils::to_data_region_id(source_region_id);
        info!(
            "Syncing region from region {} to region {}, parallelism: {}",
            source_region_id, region_id, parallelism
        );

        // Cleanup removes the original copied file IDs, so compaction must not replace them.
        let guard = self
            .mito
            .pause_compaction(target_metadata_region_id)
            .await
            .map_err(BoxedError::new)
            .context(MitoPauseCompactionOperationSnafu {
                region_id: target_metadata_region_id,
            })?;
        let target_region = self.mito.find_region(target_metadata_region_id).context(
            PhysicalRegionNotFoundSnafu {
                region_id: target_metadata_region_id,
            },
        )?;
        // Under the compaction guard, only SSTs present before import can retain
        // source keys after we remove this attempt's copied files.
        let had_ssts = target_region.has_ssts();
        let res = self
            .mito
            .copy_region_from(
                target_metadata_region_id,
                MitoCopyRegionFromRequest {
                    source_region_id: source_metadata_region_id,
                    parallelism,
                },
            )
            .await
            .map_err(BoxedError::new)
            .context(MitoCopyRegionFromOperationSnafu {
                source_region_id: source_metadata_region_id,
                target_region_id: target_metadata_region_id,
            })?;

        if !res.copied_file_ids.is_empty() {
            self.transform_imported_files(
                &target_region,
                source_data_region_id,
                &res.copied_file_ids,
            )
            .await?;
        }
        if had_ssts && target_region.has_ssts() {
            self.metadata_region
                .remove_imported_keys(target_metadata_region_id, source_data_region_id)
                .await?;
        }
        drop(guard);
        if res.copied_file_ids.is_empty() {
            info!(
                "No files were copied from source region {} to target region {}, copied file ids are empty",
                source_metadata_region_id, target_metadata_region_id
            );
            return Ok(SyncRegionFromResponse::Metric {
                metadata_synced: false,
                data_synced: false,
                new_opened_logical_region_ids: vec![],
            });
        }

        let now = Instant::now();
        // Always recover states from the target metadata region after syncing
        // from the source metadata region.
        let physical_region_options = *self
            .state
            .read()
            .unwrap()
            .physical_region_states()
            .get(&target_data_region_id)
            .context(PhysicalRegionNotFoundSnafu {
                region_id: target_data_region_id,
            })?
            .options();
        let new_opened_logical_region_ids = self
            .recover_states(target_data_region_id, physical_region_options)
            .await?;
        info!(
            "Sync metadata region from source region {} to target region {}, recover states cost: {:?}, new opened logical region ids: {:?}",
            source_metadata_region_id,
            target_metadata_region_id,
            now.elapsed(),
            new_opened_logical_region_ids
        );

        Ok(SyncRegionFromResponse::Metric {
            metadata_synced: true,
            data_synced: false,
            new_opened_logical_region_ids,
        })
    }

    async fn transform_imported_files(
        &self,
        target_region: &MitoRegion,
        source_data_region_id: RegionId,
        file_ids: &[FileId],
    ) -> Result<()> {
        let target_metadata_region_id = target_region.region_id();
        let target_data_region_id = utils::to_data_region_id(target_metadata_region_id);
        let files_to_remove = target_region.file_metas(file_ids).await;
        let missing_file_ids = file_ids
            .iter()
            .zip(&files_to_remove)
            .filter_map(|(file_id, maybe_meta)| {
                if maybe_meta.is_none() {
                    Some(*file_id)
                } else {
                    None
                }
            })
            .collect::<Vec<_>>();
        let transform = if missing_file_ids.is_empty() {
            self.metadata_region
                .transform_logical_region_metadata(target_data_region_id, source_data_region_id)
                .await
        } else {
            MissingFilesSnafu {
                region_id: target_metadata_region_id,
                file_ids: missing_file_ids,
            }
            .fail()
        };
        let files_to_remove: Vec<_> = files_to_remove.into_iter().flatten().collect();
        if !files_to_remove.is_empty() {
            let edit = RegionEdit {
                files_to_remove,
                timestamp_ms: Some(chrono::Utc::now().timestamp_millis()),
                ..Default::default()
            };
            let cleanup = self
                .mito
                .edit_region(target_metadata_region_id, edit)
                .await
                .map_err(BoxedError::new)
                .context(MitoEditRegionSnafu {
                    region_id: target_metadata_region_id,
                });
            if let Err(err) = cleanup {
                if transform.is_ok() {
                    return Err(err);
                }
                warn!(err; "Failed to remove copied SSTs from {target_metadata_region_id} after sync failed");
            }
        }
        transform
    }
}

#[cfg(test)]
mod tests {

    use api::v1::Rows;
    use common_error::ext::ErrorExt;
    use common_error::status_code::StatusCode;
    use common_telemetry::debug;
    use datafusion::physical_plan::metrics::ExecutionPlanMetricsSet;
    use futures_util::TryStreamExt;
    use store_api::metric_engine_consts::{METRIC_ENGINE_NAME, PHYSICAL_TABLE_METADATA_KEY};
    use store_api::region_engine::{
        PrepareRequest, QueryScanContext, RegionEngine, SyncRegionFromRequest,
    };
    use store_api::region_request::{
        BatchRegionDdlRequest, PathType, RegionCloseRequest, RegionFlushRequest, RegionOpenRequest,
        RegionPutRequest, RegionRequest,
    };
    use store_api::storage::{RegionId, ScanRequest};

    use crate::metadata_region::MetadataRegion;
    use crate::test_util::{
        TestEnv, build_rows, create_logical_region_request, row_schema_with_tags,
    };

    async fn assert_logical_table_columns(
        metadata_region: &MetadataRegion,
        physical_region_id: RegionId,
        logical_region_id: RegionId,
        expected_columns: &[&str],
    ) {
        let mut columns = metadata_region
            .logical_columns(physical_region_id, logical_region_id)
            .await
            .unwrap()
            .into_iter()
            .map(|(n, _)| n)
            .collect::<Vec<_>>();
        columns.sort_unstable();
        assert_eq!(columns, expected_columns);
    }

    #[tokio::test]
    async fn test_metadata_sync_pause_on_missing_target() {
        let env = TestEnv::new().await;
        let source = env.default_physical_region_id();
        let target = RegionId::new(source.table_id(), source.region_number() + 1);
        let target_metadata = crate::utils::to_metadata_region_id(target);
        let err = env
            .metric()
            .inner
            .sync_region_from_region(target, source, 1)
            .await
            .unwrap_err();
        assert_eq!(StatusCode::RegionNotFound, err.status_code());
        let crate::error::Error::MitoPauseCompactionOperation {
            region_id, source, ..
        } = err
        else {
            panic!("unexpected sync error: {err:?}");
        };
        assert_eq!(target_metadata, region_id);
        assert!(matches!(
            source.into_inner().as_any().downcast_ref::<mito2::error::Error>(),
            Some(mito2::error::Error::RegionNotFound { region_id, .. }) if *region_id == target_metadata
        ));
    }

    #[tokio::test]
    async fn test_metadata_sync_blocks_compaction_until_cleanup() {
        let env = TestEnv::new().await;
        env.init_metric_region().await;
        let source = env.default_physical_region_id();
        let logical = env.default_logical_region_id();
        let target = RegionId::new(source.table_id(), 7);
        env.create_physical_region(target, &TestEnv::default_table_dir(), vec![])
            .await;
        // Leave target rows in the memtable so the intervening flush creates an SST.
        let existing = RegionId::new(4, target.region_number());
        env.create_logical_region(target, existing).await;
        let metric = env.metric();
        metric
            .handle_request(source, RegionRequest::Flush(Default::default()))
            .await
            .unwrap();
        let target_metadata = crate::utils::to_metadata_region_id(target);
        let metadata = &metric.inner.metadata_region;
        let mito = env.mito();

        // A source-numbered orphan column in the target memtable makes an unnecessary
        // fallback scan observable: the transform ignores it, but the fallback deletes it.
        let probe =
            MetadataRegion::concat_column_key(RegionId::new(99, source.region_number()), "probe");
        let put = MetadataRegion::build_put_request_from_iter(std::iter::once((
            probe.clone(),
            String::new(),
        )));
        mito.handle_request(target_metadata, RegionRequest::Put(put))
            .await
            .unwrap();
        assert!(!mito.find_region(target_metadata).unwrap().has_ssts());

        // Hold the transform at its metadata write. The copied source marker is
        // observable through a key-only scan while the sync waits for the lock.
        let observe = metadata.with_writes_paused(target_metadata, async {
            tokio::time::timeout(std::time::Duration::from_secs(10), async {
                while !metadata
                    .logical_regions(target)
                    .await
                    .unwrap()
                    .contains(&logical)
                {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .unwrap();
            mito.handle_request(target_metadata, RegionRequest::Flush(Default::default()))
                .await
                .unwrap();
            let err = mito
                .handle_request(target_metadata, RegionRequest::Compact(Default::default()))
                .await
                .unwrap_err();
            assert!(matches!(
                err.into_inner()
                    .as_any()
                    .downcast_ref::<mito2::error::Error>(),
                Some(mito2::error::Error::CompactionCancelled { .. })
            ));
        });
        let sync = metric.sync_region(
            target,
            SyncRegionFromRequest::FromRegion {
                source_region_id: source,
                parallelism: 1,
            },
        );
        let ((), result) = tokio::join!(observe, sync);
        result.unwrap();
        let remapped = RegionId::new(logical.table_id(), target.region_number());
        let mut recovered = metadata.logical_regions(target).await.unwrap();
        recovered.sort_unstable();
        assert_eq!(recovered, [remapped, existing]);
        assert!(mito.find_region(target_metadata).unwrap().has_ssts());
        assert!(
            metadata
                .get(target_metadata, &probe)
                .await
                .unwrap()
                .is_some()
        );
        mito.handle_request(target_metadata, RegionRequest::Compact(Default::default()))
            .await
            .unwrap();
    }

    #[rstest::rstest]
    #[case::transform_fails(true, false)]
    #[case::both_fail(true, true)]
    #[case::cleanup_fails(false, true)]
    #[tokio::test]
    async fn test_sync_cleans_imported_files_on_error(
        #[case] invalid_column: bool,
        #[case] fail_cleanup: bool,
    ) {
        use mito2::test_util::{DeltaFaults, TestEnv as MitoTestEnv};
        use store_api::region_engine::MitoCopyRegionFromRequest;

        let faults = DeltaFaults::default();
        let mito_env = MitoTestEnv::with_prefix("sync-cleanup")
            .await
            .with_mock_layer(faults.layer());
        let env = TestEnv::with_mito_env(mito_env).await;
        env.init_metric_region().await;
        let source = env.default_physical_region_id();
        let logical = env.default_logical_region_id();
        let target = RegionId::new(source.table_id(), 7);
        env.create_physical_region(target, &TestEnv::default_table_dir(), vec![])
            .await;
        let source_meta = crate::utils::to_metadata_region_id(source);
        let target_meta = crate::utils::to_metadata_region_id(target);
        let mito = env.mito();
        let source_guard = mito.pause_compaction(source_meta).await.unwrap();
        if invalid_column {
            let entries = [(format!("__column_{}_!", logical.as_u64()), String::new())];
            let put = MetadataRegion::build_put_request_from_iter(entries.into_iter());
            mito.handle_request(source_meta, RegionRequest::Put(put))
                .await
                .unwrap();
        }
        mito.handle_request(source_meta, RegionRequest::Flush(Default::default()))
            .await
            .unwrap();
        if !invalid_column {
            // Give compaction distinct flushed SSTs without changing the source schema.
            for _ in 0..4 {
                let marker = (MetadataRegion::concat_region_key(logical), String::new());
                let put = MetadataRegion::build_put_request_from_iter(std::iter::once(marker));
                mito.handle_request(source_meta, RegionRequest::Put(put))
                    .await
                    .unwrap();
                mito2::test_util::flush_region(&mito, source_meta, None).await;
            }
        }
        // Model a retry after import. The next manifest write will be the cleanup edit.
        let imported = mito
            .copy_region_from(
                target_meta,
                MitoCopyRegionFromRequest {
                    source_region_id: source_meta,
                    parallelism: 1,
                },
            )
            .await
            .unwrap();
        assert!(!imported.copied_file_ids.is_empty());
        if fail_cleanup {
            faults.fail_next_write();
        }
        let err = env
            .metric()
            .inner
            .sync_region_from_region(target, source, 1)
            .await
            .unwrap_err();
        if invalid_column {
            assert!(
                matches!(err, crate::error::Error::DecodeColumnValue { .. }),
                "{err}"
            );
        } else {
            assert!(
                matches!(err, crate::error::Error::MitoEditRegion { .. }),
                "{err}"
            );
        }
        if !invalid_column {
            drop(source_guard);
            mito.handle_request(source_meta, RegionRequest::Compact(Default::default()))
                .await
                .unwrap();
            let source_region = mito.find_region(source_meta).unwrap();
            assert!(
                source_region
                    .file_metas(&imported.copied_file_ids)
                    .await
                    .iter()
                    .any(Option::is_none)
            );
            // An uncertain manifest edit closes the target. Reopen it before retrying.
            mito.handle_request(
                target_meta,
                RegionRequest::Open(RegionOpenRequest {
                    engine: mito2::engine::MITO_ENGINE_NAME.into(),
                    table_dir: TestEnv::default_table_dir(),
                    path_type: PathType::Metadata,
                    options: Default::default(),
                    skip_wal_replay: false,
                    checkpoint: None,
                    requirements: Default::default(),
                }),
            )
            .await
            .unwrap();
            mito.set_region_role(target_meta, store_api::region_engine::RegionRole::Leader)
                .unwrap();
            env.metric()
                .inner
                .sync_region_from_region(target, source, 1)
                .await
                .unwrap();
            let metadata = env.metadata_region();
            let remapped = RegionId::new(logical.table_id(), target.region_number());
            assert_eq!(metadata.logical_regions(target).await.unwrap(), [remapped]);
            assert_logical_table_columns(&metadata, target, logical, &[]).await;
            assert_logical_table_columns(
                &metadata,
                target,
                remapped,
                &["greptime_timestamp", "greptime_value", "job"],
            )
            .await;
        }
        if !fail_cleanup {
            let region = mito.find_region(target_meta).unwrap();
            assert!(
                region
                    .file_metas(&imported.copied_file_ids)
                    .await
                    .iter()
                    .all(Option::is_none)
            );
        }
    }

    #[tokio::test]
    async fn test_sync_region_from_region() {
        common_telemetry::init_default_ut_logging();
        let env = TestEnv::new().await;
        let metric_engine = env.metric();
        let source_physical_region_id = RegionId::new(1024, 0);
        let logical_region_id1 = RegionId::new(1025, 0);
        let logical_region_id2 = RegionId::new(1026, 0);
        env.create_physical_region(source_physical_region_id, "/test_dir1", vec![])
            .await;
        let region_create_request1 =
            create_logical_region_request(&["job"], source_physical_region_id, "logical1");
        let region_create_request2 =
            create_logical_region_request(&["host"], source_physical_region_id, "logical2");
        metric_engine
            .handle_batch_ddl_requests(BatchRegionDdlRequest::Create(vec![
                (logical_region_id1, region_create_request1),
                (logical_region_id2, region_create_request2),
            ]))
            .await
            .unwrap();
        debug!("Flushing source physical region");
        metric_engine
            .handle_request(
                source_physical_region_id,
                RegionRequest::Flush(RegionFlushRequest::default()),
            )
            .await
            .unwrap();
        let logical_regions = metric_engine
            .logical_regions(source_physical_region_id)
            .await
            .unwrap();
        assert!(logical_regions.contains(&logical_region_id1));
        assert!(logical_regions.contains(&logical_region_id2));

        let target_physical_region_id = RegionId::new(1024, 1);
        let target_logical_region_id1 = RegionId::new(1025, 1);
        let target_logical_region_id2 = RegionId::new(1026, 1);
        // Prepare target physical region
        env.create_physical_region(target_physical_region_id, "/test_dir1", vec![])
            .await;
        let r = metric_engine
            .sync_region(
                target_physical_region_id,
                SyncRegionFromRequest::FromRegion {
                    source_region_id: source_physical_region_id,
                    parallelism: 1,
                },
            )
            .await
            .unwrap();
        let new_opened_logical_region_ids = r.new_opened_logical_region_ids().unwrap();
        assert_eq!(new_opened_logical_region_ids.len(), 2);
        assert!(new_opened_logical_region_ids.contains(&target_logical_region_id1));
        assert!(new_opened_logical_region_ids.contains(&target_logical_region_id2));
        debug!("Sync region from again");
        assert_logical_table_columns(
            &env.metadata_region(),
            target_physical_region_id,
            target_logical_region_id1,
            &["greptime_timestamp", "greptime_value", "job"],
        )
        .await;
        assert_logical_table_columns(
            &env.metadata_region(),
            target_physical_region_id,
            target_logical_region_id2,
            &["greptime_timestamp", "greptime_value", "host"],
        )
        .await;
        let logical_regions = env
            .metadata_region()
            .logical_regions(target_physical_region_id)
            .await
            .unwrap();
        assert_eq!(logical_regions.len(), 2);
        assert!(logical_regions.contains(&target_logical_region_id1));
        assert!(logical_regions.contains(&target_logical_region_id2));

        // Should be ok to sync region from again.
        let r = metric_engine
            .sync_region(
                target_physical_region_id,
                SyncRegionFromRequest::FromRegion {
                    source_region_id: source_physical_region_id,
                    parallelism: 1,
                },
            )
            .await
            .unwrap();
        let new_opened_logical_region_ids = r.new_opened_logical_region_ids().unwrap();
        assert!(new_opened_logical_region_ids.is_empty());

        // Try to close region and reopen it, should be ok.
        metric_engine
            .handle_request(
                target_physical_region_id,
                RegionRequest::Close(RegionCloseRequest::default()),
            )
            .await
            .unwrap();
        let physical_region_option = [(PHYSICAL_TABLE_METADATA_KEY.to_string(), String::new())]
            .into_iter()
            .collect();
        metric_engine
            .handle_request(
                target_physical_region_id,
                RegionRequest::Open(RegionOpenRequest {
                    engine: METRIC_ENGINE_NAME.to_string(),
                    table_dir: "/test_dir1".to_string(),
                    path_type: PathType::Bare,
                    options: physical_region_option,
                    skip_wal_replay: false,
                    checkpoint: None,
                    requirements: Default::default(),
                }),
            )
            .await
            .unwrap();
        let logical_regions = env
            .metadata_region()
            .logical_regions(target_physical_region_id)
            .await
            .unwrap();
        assert_eq!(logical_regions.len(), 2);
        assert!(logical_regions.contains(&target_logical_region_id1));
        assert!(logical_regions.contains(&target_logical_region_id2));
    }

    #[tokio::test]
    async fn test_sync_replays_partial_column_batch_after_restart() {
        use store_api::region_engine::{MitoCopyRegionFromRequest, RegionRole};

        let mut env = TestEnv::new().await;
        let source = env.default_physical_region_id();
        let logical = env.default_logical_region_id();
        let target = RegionId::new(source.table_id(), source.region_number() + 1);
        let target_logical = RegionId::new(logical.table_id(), target.region_number());
        let dir = TestEnv::default_table_dir();
        env.init_metric_region().await;
        env.create_physical_region(target, &dir, vec![]).await;
        let engine = env.metric();
        engine.inner.flush_task.stop().await.unwrap();
        engine
            .handle_request(source, RegionRequest::Flush(Default::default()))
            .await
            .unwrap();

        // Model a crash after the input SSTs are installed and one column put
        // has reached the WAL, before the new region marker has been written.
        let target_metadata = crate::utils::to_metadata_region_id(target);
        env.mito()
            .copy_region_from(
                target_metadata,
                MitoCopyRegionFromRequest {
                    source_region_id: crate::utils::to_metadata_region_id(source),
                    parallelism: 1,
                },
            )
            .await
            .unwrap();
        let (name, column) = env
            .metadata_region()
            .logical_columns(source, logical)
            .await
            .unwrap()
            .pop()
            .unwrap();
        let put = MetadataRegion::build_put_request_from_iter(std::iter::once((
            MetadataRegion::concat_column_key(target_logical, &name),
            MetadataRegion::serialize_column_metadata(&column),
        )));
        env.mito()
            .handle_request(target_metadata, RegionRequest::Put(put))
            .await
            .unwrap();
        env.reopen_engine(Default::default()).await;
        let engine = env.metric();
        engine
            .handle_request(
                target,
                RegionRequest::Open(RegionOpenRequest {
                    engine: METRIC_ENGINE_NAME.to_string(),
                    table_dir: dir,
                    path_type: PathType::Bare,
                    options: [(PHYSICAL_TABLE_METADATA_KEY.to_string(), String::new())]
                        .into_iter()
                        .collect(),
                    skip_wal_replay: false,
                    checkpoint: None,
                    requirements: Default::default(),
                }),
            )
            .await
            .unwrap();
        // The heartbeat sync handler only sends FromRegion to a writable leader.
        engine.set_region_role(target, RegionRole::Leader).unwrap();
        let result = engine
            .sync_region(
                target,
                SyncRegionFromRequest::FromRegion {
                    source_region_id: source,
                    parallelism: 1,
                },
            )
            .await
            .unwrap();
        assert_eq!(
            result.new_opened_logical_region_ids().unwrap(),
            vec![target_logical]
        );
        assert_eq!(
            engine.logical_regions(target).await.unwrap(),
            vec![target_logical]
        );
        assert_logical_table_columns(
            &env.metadata_region(),
            target,
            target_logical,
            &["greptime_timestamp", "greptime_value", "job"],
        )
        .await;
    }

    #[tokio::test]
    async fn test_sync_region_from_region_with_no_files() {
        common_telemetry::init_default_ut_logging();
        let env = TestEnv::new().await;
        let metric_engine = env.metric();
        let source_physical_region_id = RegionId::new(1024, 0);
        env.create_physical_region(source_physical_region_id, "/test_dir1", vec![])
            .await;
        let target_physical_region_id = RegionId::new(1024, 1);
        env.create_physical_region(target_physical_region_id, "/test_dir1", vec![])
            .await;
        let r = metric_engine
            .sync_region(
                target_physical_region_id,
                SyncRegionFromRequest::FromRegion {
                    source_region_id: source_physical_region_id,
                    parallelism: 1,
                },
            )
            .await
            .unwrap();
        let new_opened_logical_region_ids = r.new_opened_logical_region_ids().unwrap();
        assert!(new_opened_logical_region_ids.is_empty());
    }

    #[tokio::test]
    async fn test_sync_region_from_region_source_not_exist() {
        common_telemetry::init_default_ut_logging();
        let env = TestEnv::new().await;
        let metric_engine = env.metric();
        let source_physical_region_id = RegionId::new(1024, 0);
        let target_physical_region_id = RegionId::new(1024, 1);
        env.create_physical_region(target_physical_region_id, "/test_dir1", vec![])
            .await;
        let err = metric_engine
            .sync_region(
                target_physical_region_id,
                SyncRegionFromRequest::FromRegion {
                    source_region_id: source_physical_region_id,
                    parallelism: 1,
                },
            )
            .await
            .unwrap_err();
        assert_eq!(err.status_code(), StatusCode::InvalidArguments);
    }

    async fn open_physical_region(
        metric: &crate::engine::MetricEngine,
        physical_region_id: RegionId,
        table_dir: &str,
    ) {
        metric
            .handle_request(
                physical_region_id,
                RegionRequest::Open(RegionOpenRequest {
                    engine: METRIC_ENGINE_NAME.to_string(),
                    table_dir: table_dir.to_string(),
                    path_type: PathType::Bare,
                    options: [(PHYSICAL_TABLE_METADATA_KEY.to_string(), String::new())]
                        .into_iter()
                        .collect(),
                    skip_wal_replay: false,
                    checkpoint: None,
                    requirements: Default::default(),
                }),
            )
            .await
            .unwrap();
    }

    async fn logical_row_count(
        metric: &crate::engine::MetricEngine,
        logical_region_id: RegionId,
        projection: Vec<usize>,
    ) -> usize {
        let request = ScanRequest {
            projection: Some(projection),
            ..Default::default()
        };
        let mut scanner = RegionEngine::handle_query(metric, logical_region_id, request)
            .await
            .unwrap();
        let ranges = scanner
            .properties()
            .partitions
            .iter()
            .flatten()
            .copied()
            .collect::<Vec<_>>();
        scanner
            .prepare(
                PrepareRequest::default()
                    .with_ranges(vec![ranges])
                    .with_target_partitions(1),
            )
            .unwrap();
        let metrics = ExecutionPlanMetricsSet::default();
        let context = QueryScanContext::default();
        let mut stream = scanner.scan_partition(&context, &metrics, 0).unwrap();
        let mut rows = 0;
        while let Some(batch) = stream.try_next().await.unwrap() {
            rows += batch.num_rows();
        }
        rows
    }

    // INV-3a counterexample of TLC `b2-remap/Generation` (`Together`) in
    // /home/discord9/.cache/tla/metric-engine-map. The window is the interval between the
    // imported files entering the target manifest (metadata_region/copy.rs:80-100, entered at
    // engine/sync/region.rs:76-88) and the last target marker put
    // (metadata_region/copy.rs:119-135): data published, target marker not yet visible.
    #[tokio::test]
    async fn test_inv3a_window_claims_source_number_not_target() {
        use store_api::region_engine::{MitoCopyRegionFromRequest, RegionRole};

        let mut env = TestEnv::new().await;
        let table_dir = TestEnv::default_table_dir();
        // Model S=(7,1), T=(7,2) on physical regions (table 1, region 1) and (table 1, region 2).
        let source = RegionId::new(1, 1);
        let target = RegionId::new(1, 2);
        let source_logical = RegionId::new(7, 1);
        let target_logical = RegionId::new(7, 2);
        env.create_physical_region(source, &table_dir, vec![]).await;
        env.create_physical_region(target, &table_dir, vec![]).await;
        let metric = env.metric();
        metric
            .handle_request(
                source_logical,
                RegionRequest::Create(create_logical_region_request(&["job"], source, &table_dir)),
            )
            .await
            .unwrap();
        let put = |rows: usize| {
            RegionRequest::Put(RegionPutRequest {
                skip_wal: false,
                rows: Rows {
                    schema: row_schema_with_tags(&["job"]),
                    rows: build_rows(1, rows),
                },
                hint: None,
                partition_expr_version: None,
            })
        };
        metric.handle_request(source_logical, put(3)).await.unwrap();
        metric
            .handle_request(source, RegionRequest::Flush(Default::default()))
            .await
            .unwrap();
        assert_eq!(
            logical_row_count(&metric, source_logical, vec![0, 1]).await,
            3
        );

        let source_metadata = crate::utils::to_metadata_region_id(source);
        let target_metadata = crate::utils::to_metadata_region_id(target);
        // The sync's first step: the imported files are installed, no target marker exists.
        let copied = env
            .mito()
            .copy_region_from(
                target_metadata,
                MitoCopyRegionFromRequest {
                    source_region_id: source_metadata,
                    parallelism: 1,
                },
            )
            .await
            .unwrap();
        assert!(!copied.copied_file_ids.is_empty());

        // A restart in this window is the reachable observer: the target recovers from the
        // persisted state instead of from the in-memory state the sync was building.
        metric.inner.flush_task.stop().await.unwrap();
        env.reopen_engine(Default::default()).await;
        let metric = env.metric();
        open_physical_region(&metric, source, &table_dir).await;
        open_physical_region(&metric, target, &table_dir).await;

        // (a) The target's recovery reads the copied source-numbered marker and does not know
        // the target-numbered one, so it claims the source's logical id for the target region.
        assert_eq!(
            metric.logical_regions(target).await.unwrap(),
            vec![source_logical]
        );
        assert_eq!(metric.loaded_logical_regions(target), vec![source_logical]);
        assert!(
            !metric
                .loaded_logical_regions(target)
                .contains(&target_logical)
        );
        // The same logical id is now loaded by two physical regions of one engine.
        assert_eq!(metric.loaded_logical_regions(source), vec![source_logical]);

        // (b) Reads of the migrating id are served by the target's data region, which holds no
        // rows, while the not-yet-published target identity is unknown to read and write.
        assert_eq!(
            logical_row_count(&metric, source_logical, vec![0, 1]).await,
            0
        );
        let err = RegionEngine::handle_query(
            &metric,
            target_logical,
            ScanRequest {
                projection: Some(vec![0, 1]),
                ..Default::default()
            },
        )
        .await
        .unwrap_err();
        assert_eq!(err.status_code(), StatusCode::RegionNotFound);
        let err = metric
            .handle_request(target_logical, put(1))
            .await
            .unwrap_err();
        assert_eq!(err.status_code(), StatusCode::RegionNotFound);

        // (c) The sync's own final recovery publishes the target marker and opens the target
        // identity, but it rebuilds only the physical region's reverse set; the forward
        // logical-to-physical index keeps the claim taken inside the window.
        metric.set_region_role(target, RegionRole::Leader).unwrap();
        let result = metric
            .sync_region(
                target,
                SyncRegionFromRequest::FromRegion {
                    source_region_id: source,
                    parallelism: 1,
                },
            )
            .await
            .unwrap();
        assert_eq!(
            result.new_opened_logical_region_ids().unwrap(),
            vec![target_logical]
        );
        assert_eq!(
            metric.logical_regions(target).await.unwrap(),
            vec![target_logical]
        );
        let mut loaded = metric.loaded_logical_regions(target);
        loaded.sort_unstable();
        assert_eq!(loaded, vec![target_logical]);
        assert_eq!(metric.loaded_logical_regions(source), vec![source_logical]);
        // The forward index still resolves the source id, so its reads keep going to the
        // target's data region and return no rows after the window has closed.
        assert_eq!(
            logical_row_count(&metric, source_logical, vec![0, 1]).await,
            0
        );
    }

    // INV-5 counterexample of TLC `Canon` (`Canonical`) in
    // /home/discord9/.cache/tla/metric-engine-map. The pre-existing target SST mirrors the
    // model's `old`/prior-SST keys; the deletion kept by
    // `SyncRegionFromRegion`'s `had_ssts` branch (engine/sync/region.rs:94-103) only removes
    // keys whose region number equals the source's (metadata_region.rs:561-594).
    #[tokio::test]
    async fn test_inv5_foreign_number_column_keys_survive_remove_imported_keys() {
        let env = TestEnv::new().await;
        let table_dir = TestEnv::default_table_dir();
        // Model S=(7,1), T=(7,2), N=(7,3).
        let source = RegionId::new(1, 1);
        let target = RegionId::new(1, 2);
        let foreign_physical = RegionId::new(1, 3);
        let source_logical = RegionId::new(7, 1);
        let target_logical = RegionId::new(7, 2);
        let foreign_logical = RegionId::new(7, 3);
        let metric = env.metric();
        for (physical, logical, tag) in [
            (source, source_logical, "job"),
            (foreign_physical, foreign_logical, "foreign_tag"),
        ] {
            env.create_physical_region(physical, &table_dir, vec![])
                .await;
            metric
                .handle_request(
                    logical,
                    RegionRequest::Create(create_logical_region_request(
                        &[tag],
                        physical,
                        &table_dir,
                    )),
                )
                .await
                .unwrap();
        }
        env.create_physical_region(target, &table_dir, vec![]).await;
        metric
            .handle_request(
                foreign_logical,
                RegionRequest::Put(RegionPutRequest {
                    skip_wal: false,
                    rows: Rows {
                        schema: row_schema_with_tags(&["foreign_tag"]),
                        rows: build_rows(1, 1),
                    },
                    hint: None,
                    partition_expr_version: None,
                }),
            )
            .await
            .unwrap();

        let metadata = env.metadata_region();
        let timestamp_column = metadata
            .logical_columns(source, source_logical)
            .await
            .unwrap()
            .into_iter()
            .find(|(name, _)| name == "greptime_timestamp")
            .map(|(_, column)| column)
            .unwrap();
        let foreign_tag_column = metadata
            .logical_columns(foreign_physical, foreign_logical)
            .await
            .unwrap()
            .into_iter()
            .find(|(name, _)| name == "foreign_tag")
            .map(|(_, column)| column)
            .unwrap();

        // A column key of the source's region number (no source region has table 99) and one of
        // the foreign region number, both already visible in a flushed target SST.
        let target_metadata = crate::utils::to_metadata_region_id(target);
        let source_number_key =
            MetadataRegion::concat_column_key(RegionId::new(99, source.region_number()), "central");
        let foreign_number_key = MetadataRegion::concat_column_key(foreign_logical, "ghost");
        let put = MetadataRegion::build_put_request_from_iter(
            [
                (
                    source_number_key.clone(),
                    MetadataRegion::serialize_column_metadata(&timestamp_column),
                ),
                (
                    foreign_number_key.clone(),
                    MetadataRegion::serialize_column_metadata(&foreign_tag_column),
                ),
            ]
            .into_iter(),
        );
        env.mito()
            .handle_request(target_metadata, RegionRequest::Put(put))
            .await
            .unwrap();
        env.mito()
            .handle_request(target_metadata, RegionRequest::Flush(Default::default()))
            .await
            .unwrap();
        assert!(env.mito().find_region(target_metadata).unwrap().has_ssts());
        metric
            .handle_request(source, RegionRequest::Flush(Default::default()))
            .await
            .unwrap();

        let result = metric
            .sync_region(
                target,
                SyncRegionFromRequest::FromRegion {
                    source_region_id: source,
                    parallelism: 1,
                },
            )
            .await
            .unwrap();
        assert_eq!(
            result.new_opened_logical_region_ids().unwrap(),
            vec![target_logical]
        );
        let metadata = env.metadata_region();
        assert_eq!(
            metadata
                .get(target_metadata, &source_number_key)
                .await
                .unwrap(),
            None
        );
        assert!(
            metadata
                .get(target_metadata, &foreign_number_key)
                .await
                .unwrap()
                .is_some()
        );
        // The residual makes a logical id without a marker report a column.
        assert_eq!(
            metadata
                .logical_columns(target, foreign_logical)
                .await
                .unwrap()
                .into_iter()
                .map(|(name, _)| name)
                .collect::<Vec<_>>(),
            vec!["ghost".to_string()]
        );
        assert!(
            !metadata
                .logical_regions(target)
                .await
                .unwrap()
                .contains(&foreign_logical)
        );
        // The residual does not make the id routable: its reads still resolve to its own
        // physical region and return that region's row.
        assert!(
            !metric
                .loaded_logical_regions(target)
                .contains(&foreign_logical)
        );
        assert_eq!(
            logical_row_count(&metric, foreign_logical, vec![0, 1]).await,
            1
        );

        // The model compares keys after a second pass; the residual survives the retried sync.
        metric
            .sync_region(
                target,
                SyncRegionFromRequest::FromRegion {
                    source_region_id: source,
                    parallelism: 1,
                },
            )
            .await
            .unwrap();
        assert!(
            env.metadata_region()
                .get(target_metadata, &foreign_number_key)
                .await
                .unwrap()
                .is_some()
        );

        // A later sync from a source of that region number remaps the residual into the live
        // target logical region, which never had that column.
        metric
            .handle_request(foreign_physical, RegionRequest::Flush(Default::default()))
            .await
            .unwrap();
        metric
            .sync_region(
                target,
                SyncRegionFromRequest::FromRegion {
                    source_region_id: foreign_physical,
                    parallelism: 1,
                },
            )
            .await
            .unwrap();
        let columns = env
            .metadata_region()
            .logical_columns(target, target_logical)
            .await
            .unwrap();
        assert!(
            columns.iter().any(|(name, _)| name == "ghost"),
            "{:?}",
            columns
                .iter()
                .map(|(name, _)| name.as_str())
                .collect::<Vec<_>>()
        );
    }
}
