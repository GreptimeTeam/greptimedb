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

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use common_meta::instruction::{GcRegions, GcRegionsReply, InstructionReply, PackedGcRegions};
use common_meta::key::table_info::TableInfoManager;
use common_meta::key::table_route::TableRouteManager;
use common_telemetry::{debug, warn};
use mito2::access_layer::{AccessLayer, AccessLayerRef};
use mito2::engine::MitoEngine;
use mito2::gc::LocalGcWorker;
use mito2::region::MitoRegionRef;
use mito2::sst::location::region_dir_from_table_dir;
use object_store::ObjectStore;
use snafu::{OptionExt, ResultExt};
use store_api::path_utils::table_dir;
use store_api::region_request::PathType;
use store_api::storage::{FileRefsManifest, GcReport, RegionId};
use table::requests::STORAGE_KEY;
use tracing::Instrument;

use crate::error::{GcMitoEngineSnafu, GetMetadataSnafu, RemoveDirSnafu, Result, UnexpectedSnafu};
use crate::heartbeat::handler::{HandlerContext, InstructionHandler};

pub struct GcRegionsHandler;
pub struct PackedGcRegionsHandler;

#[async_trait::async_trait]
impl InstructionHandler for GcRegionsHandler {
    type Instruction = GcRegions;

    async fn handle(
        &self,
        ctx: &HandlerContext,
        gc_regions: Self::Instruction,
    ) -> Option<InstructionReply> {
        let region_ids = gc_regions.regions.clone();
        debug!("Received gc regions instruction: {:?}", region_ids);

        if region_ids.is_empty() {
            return Some(InstructionReply::GcRegions(GcRegionsReply {
                result: Ok(GcReport::default()),
            }));
        }

        // Always use the smallest region id on datanode as the target region id for task tracker
        let mut sorted_region_ids = gc_regions.regions.clone();
        sorted_region_ids.sort_by_key(|r| r.region_number());
        let target_region_id = sorted_region_ids[0];

        // Group regions by table_id
        let mut table_to_regions: HashMap<u32, Vec<RegionId>> = HashMap::new();
        for rid in region_ids {
            table_to_regions
                .entry(rid.table_id())
                .or_default()
                .push(rid);
        }

        let file_refs_manifest = gc_regions.file_refs_manifest;
        let full_file_listing = gc_regions.full_file_listing;

        let ctx_clone = ctx.clone();
        let register_result = ctx
            .gc_tasks
            .try_register(
                target_region_id,
                Box::pin(
                    async move {
                        let mut reports = Vec::with_capacity(table_to_regions.len());
                        for (table_id, regions) in table_to_regions {
                            debug!(
                                "Starting gc worker for table {}, regions: {:?}",
                                table_id, regions
                            );
                            let (gc_worker, dropped_metric_regions) =
                                GcRegionsHandler::create_gc_worker(
                                    &ctx_clone,
                                    table_id,
                                    regions,
                                    &file_refs_manifest,
                                    full_file_listing,
                                )
                                .await?;

                            let report = gc_worker.run().await.context(GcMitoEngineSnafu {
                                region_id: target_region_id,
                            })?;
                            if let Some(dropped) = dropped_metric_regions {
                                remove_metadata_region_dirs(
                                    &dropped.object_store,
                                    &dropped.table_dir,
                                    &dropped.region_ids,
                                )
                                .await?;
                            }
                            debug!(
                                "Gc worker for table {} finished, report: {:?}",
                                table_id, report
                            );
                            reports.push(report);
                        }

                        // Merge reports
                        let mut merged_report = GcReport::default();
                        for report in reports {
                            merged_report.merge(report);
                        }

                        Ok(merged_report)
                    }
                    .instrument(common_telemetry::tracing::info_span!("gc_worker_run")),
                ),
            )
            .await;

        if register_result.is_busy() {
            warn!("Another gc task is running for the region: {target_region_id}");
            return Some(InstructionReply::GcRegions(GcRegionsReply {
                result: Err(
                    common_meta::instruction::InstructionError::legacy_internal_retryable(format!(
                        "Another gc task is running for the region: {target_region_id}"
                    )),
                ),
            }));
        }
        let mut watcher = register_result.into_watcher();
        let result = ctx.gc_tasks.wait_until_finish(&mut watcher).await;
        match result {
            Ok(report) => Some(InstructionReply::GcRegions(GcRegionsReply {
                result: Ok(report),
            })),
            Err(err) => Some(InstructionReply::GcRegions(GcRegionsReply {
                result: Err(common_meta::instruction::InstructionError::from_error(&err)),
            })),
        }
    }
}

#[async_trait::async_trait]
impl InstructionHandler for PackedGcRegionsHandler {
    type Instruction = PackedGcRegions;

    async fn handle(
        &self,
        ctx: &HandlerContext,
        instruction: Self::Instruction,
    ) -> Option<InstructionReply> {
        let manifest = match instruction.packed_file_refs_manifest.into_manifest() {
            Ok(manifest) => manifest,
            Err(err) => {
                return Some(InstructionReply::GcRegions(GcRegionsReply {
                    result: Err(common_meta::instruction::InstructionError::from_error(&err)),
                }));
            }
        };
        GcRegionsHandler
            .handle(
                ctx,
                GcRegions {
                    regions: instruction.regions,
                    file_refs_manifest: manifest,
                    full_file_listing: instruction.full_file_listing,
                },
            )
            .await
    }
}

impl GcRegionsHandler {
    /// Create a GC worker for the given table and region IDs. For a metric table it also returns
    /// the regions the worker treats as dropped, whose metadata regions GC removes afterwards.
    async fn create_gc_worker(
        ctx: &HandlerContext,
        table_id: u32,
        region_ids: Vec<RegionId>,
        file_ref_manifest: &FileRefsManifest,
        full_file_listing: bool,
    ) -> Result<(LocalGcWorker, Option<DroppedMetricRegions>)> {
        debug_assert!(!region_ids.is_empty(), "region_ids should not be empty");

        let mito_engine = ctx
            .region_server
            .mito_engine()
            .with_context(|| UnexpectedSnafu {
                violated: "MitoEngine not found".to_string(),
            })?;

        let (access_layer, mito_regions) =
            Self::get_access_layer(ctx, &mito_engine, table_id, &region_ids).await?;

        let dropped_metric_regions =
            dropped_metric_region_ids(access_layer.path_type(), &mito_regions).map(|region_ids| {
                DroppedMetricRegions {
                    object_store: access_layer.object_store().clone(),
                    table_dir: access_layer.table_dir().to_string(),
                    region_ids,
                }
            });
        let cache_manager = mito_engine.cache_manager();

        let gc_worker = LocalGcWorker::try_new(
            access_layer,
            Some(cache_manager),
            mito_regions,
            mito_engine.mito_config().gc.clone(),
            file_ref_manifest.clone(),
            &mito_engine.gc_limiter(),
            full_file_listing,
            mito_engine.region_hook(),
        )
        .await
        .context(GcMitoEngineSnafu {
            region_id: region_ids[0],
        })?;

        Ok((gc_worker, dropped_metric_regions))
    }

    /// Get the access layer for the given table and region IDs.
    /// It also returns the mito regions if they are found in the engine.
    ///
    /// This method validates:
    /// 1. Any found region must be a Leader (not Follower)
    /// 2. Any missing region must not be routed to another datanode
    ///
    /// The AccessLayer is always constructed from table metadata for consistency.
    async fn get_access_layer(
        ctx: &HandlerContext,
        mito_engine: &MitoEngine,
        table_id: u32,
        region_ids: &[RegionId],
    ) -> Result<(AccessLayerRef, BTreeMap<RegionId, Option<MitoRegionRef>>)> {
        // 1. Collect mito regions and validate Leader status
        let mut mito_regions = BTreeMap::new();

        for rid in region_ids {
            let region = mito_engine.find_region(*rid);

            if let Some(ref r) = region {
                // Validation: Check if region is a leader
                if r.is_follower() {
                    return Err(UnexpectedSnafu {
                        violated: format!(
                            "Region {} is a follower, cannot perform GC on follower regions",
                            rid
                        ),
                    }
                    .build());
                }
            }
            mito_regions.insert(*rid, region);
        }

        // 2. Validate that missing regions are not routed to other datanodes
        let missing_regions: Vec<_> = mito_regions
            .iter()
            .filter(|(_, r)| r.is_none())
            .map(|(rid, _)| *rid)
            .collect();

        if !missing_regions.is_empty() {
            Self::validate_regions_not_routed_elsewhere(ctx, table_id, &missing_regions).await?;
        }

        // 3. Construct AccessLayer directly from table metadata
        let access_layer = Self::construct_access_layer(ctx, mito_engine, table_id).await?;

        Ok((access_layer, mito_regions))
    }

    /// Manually construct an access layer from table metadata.
    async fn construct_access_layer(
        ctx: &HandlerContext,
        mito_engine: &MitoEngine,
        table_id: u32,
    ) -> Result<AccessLayerRef> {
        let table_info_manager = TableInfoManager::new(ctx.kv_backend.clone());
        let table_info_value = table_info_manager
            .get(table_id)
            .await
            .context(GetMetadataSnafu)?
            .with_context(|| UnexpectedSnafu {
                violated: format!("Table metadata not found for table {}", table_id),
            })?;

        let table_dir = table_dir(&table_info_value.region_storage_path(), table_id);
        let storage_name = table_info_value
            .table_info
            .meta
            .options
            .extra_options
            .get(STORAGE_KEY);
        let engine = &table_info_value.table_info.meta.engine;
        let path_type = match engine.as_str() {
            common_catalog::consts::MITO2_ENGINE => PathType::Bare,
            common_catalog::consts::MITO_ENGINE => PathType::Bare,
            common_catalog::consts::METRIC_ENGINE => PathType::Data,
            _ => PathType::Bare,
        };

        let object_store = if let Some(name) = storage_name {
            mito_engine
                .object_store_manager()
                .find(name)
                .cloned()
                .with_context(|| UnexpectedSnafu {
                    violated: format!("Object store {} not found", name),
                })?
        } else {
            mito_engine
                .object_store_manager()
                .default_object_store()
                .clone()
        };

        Ok(Arc::new(AccessLayer::new(
            table_dir,
            path_type,
            object_store,
            mito_engine.puffin_manager_factory().clone(),
            mito_engine.intermediate_manager().clone(),
        )))
    }

    /// Validate that the given regions are not routed to other datanodes.
    ///
    /// If any region is still active on another datanode (has a leader_peer in route table),
    /// this function returns an error to prevent accidental deletion of files
    /// that are still in use.
    async fn validate_regions_not_routed_elsewhere(
        ctx: &HandlerContext,
        table_id: u32,
        missing_region_ids: &[RegionId],
    ) -> Result<()> {
        if missing_region_ids.is_empty() {
            return Ok(());
        }

        let table_route_manager = TableRouteManager::new(ctx.kv_backend.clone());

        // Get table route
        let table_route = match table_route_manager
            .table_route_storage()
            .get(table_id)
            .await
            .context(GetMetadataSnafu)?
        {
            Some(route) => route,
            None => {
                // Table route not found, all regions are likely deleted
                debug!(
                    "Table route not found for table {}, regions {:?} are considered deleted",
                    table_id, missing_region_ids
                );
                return Ok(());
            }
        };

        // Get region routes for physical table
        let region_routes = match table_route.region_routes() {
            Ok(routes) => routes,
            Err(_) => {
                // Logical table, skip validation
                debug!(
                    "Table {} is a logical table, skipping region route validation",
                    table_id
                );
                return Ok(());
            }
        };

        let region_routes_map: HashMap<RegionId, _> = region_routes
            .iter()
            .map(|route| (route.region.id, route))
            .collect();

        // Check each missing region
        for region_id in missing_region_ids {
            if let Some(route) = region_routes_map.get(region_id) {
                if let Some(leader_peer) = &route.leader_peer {
                    // Region still has a leader on some datanode.
                    return Err(UnexpectedSnafu {
                        violated: format!(
                            "Region {} is not on this datanode but is routed to datanode {}. \
                             GC request may have been sent to wrong datanode.",
                            region_id, leader_peer.id
                        ),
                    }
                    .build());
                }

                return Err(UnexpectedSnafu {
                    violated: format!(
                        "Region {} has no leader in route table; refusing GC without explicit tombstone/deleted state.",
                        region_id
                    ),
                }
                .build());
            }
            // Region not in route table: treat as deleted and allow GC.
        }

        Ok(())
    }
}

/// Returns the regions the GC treats as dropped (not open here; `get_access_layer` has checked
/// that they are routed nowhere) if they belong to a metric table, the only engine that keeps
/// its data regions under [PathType::Data].
fn dropped_metric_region_ids<R>(
    path_type: PathType,
    regions: &BTreeMap<RegionId, Option<R>>,
) -> Option<Vec<RegionId>> {
    (path_type == PathType::Data).then(|| {
        regions
            .iter()
            .filter(|(_, region)| region.is_none())
            .map(|(region_id, _)| *region_id)
            .collect()
    })
}

/// Regions of a metric table that are routed nowhere and not open on this datanode.
struct DroppedMetricRegions {
    object_store: ObjectStore,
    table_dir: String,
    region_ids: Vec<RegionId>,
}

/// Removes the metadata regions of dropped metric regions. A drop removes the metadata region
/// itself, but a region that was closed instead of dropped (for example one a repartition
/// retired) keeps it, and nothing references a metadata region's files.
async fn remove_metadata_region_dirs(
    object_store: &ObjectStore,
    table_dir: &str,
    region_ids: &[RegionId],
) -> Result<()> {
    for region_id in region_ids {
        let path = region_dir_from_table_dir(table_dir, *region_id, PathType::Metadata);
        object_store
            .delete_with(&path)
            .recursive(true)
            .await
            .context(RemoveDirSnafu { path })?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use common_test_util::temp_dir::create_temp_dir;
    use object_store::services::Fs;

    use super::*;

    #[test]
    fn test_dropped_metric_region_ids_skips_open_regions_and_other_engines() {
        let open = RegionId::new(1024, 1);
        let dropped = RegionId::new(1024, 2);
        let regions = BTreeMap::from([(open, Some(())), (dropped, None)]);

        assert_eq!(
            dropped_metric_region_ids(PathType::Data, &regions),
            Some(vec![dropped])
        );
        assert_eq!(dropped_metric_region_ids(PathType::Bare, &regions), None);
    }

    #[tokio::test]
    async fn test_remove_metadata_region_dirs_keeps_data_regions() {
        let dir = create_temp_dir("gc_metadata_region_dirs");
        let object_store =
            ObjectStore::new(Fs::default().root(dir.path().to_str().unwrap())).unwrap();
        let table_dir = "data/greptime/public/1024/";
        let dropped = RegionId::new(1024, 1);
        let kept = RegionId::new(1024, 2);
        let file = |region_id, path_type| {
            format!(
                "{}manifest/00000000000000000001.json",
                region_dir_from_table_dir(table_dir, region_id, path_type)
            )
        };
        for path in [
            file(dropped, PathType::Metadata),
            file(dropped, PathType::Data),
            file(kept, PathType::Metadata),
        ] {
            object_store.write(&path, "{}").await.unwrap();
        }

        remove_metadata_region_dirs(&object_store, table_dir, &[dropped])
            .await
            .unwrap();

        assert!(
            !object_store
                .exists(&file(dropped, PathType::Metadata))
                .await
                .unwrap()
        );
        assert!(
            object_store
                .exists(&file(dropped, PathType::Data))
                .await
                .unwrap()
        );
        assert!(
            object_store
                .exists(&file(kept, PathType::Metadata))
                .await
                .unwrap()
        );
    }
}
