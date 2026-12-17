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
use std::time::Instant;

use common_error::ext::BoxedError;
use common_telemetry::{debug, info};
use futures::future::try_join_all;
use partition::expr::PartitionExpr;
use snafu::{OptionExt, ResultExt, ensure};
use store_api::storage::RegionId;

use crate::error::{self, FetchManifestsSnafu, InvalidRequestSnafu, MissingManifestSnafu, Result};
use crate::manifest::action::RegionManifest;
use crate::region::{MitoRegionRef, RegionMetadataLoader};
use crate::remap_manifest::RemapManifest;
use crate::request::RemapManifestsRequest;
use crate::sst::location::region_dir_from_table_dir;
use crate::worker::RegionWorkerLoop;

impl<S> RegionWorkerLoop<S> {
    pub(crate) fn handle_remap_manifests_request(&mut self, request: RemapManifestsRequest) {
        let region_id = request.region_id;
        let sender = request.sender;
        if request.validate_only {
            // The pre-publication check of the repartition procedure: nothing is staged yet, so
            // this reads the region's ordinary manifest and reports whether it holds a file it
            // did not create itself. It writes nothing and returns no manifest paths.
            let Some(region) = self.regions.get_region(region_id) else {
                let _ = sender.send(error::RegionNotFoundSnafu { region_id }.fail());
                return;
            };
            common_runtime::spawn_global(async move {
                let manifest = region.manifest_ctx.manifest().await;
                let result =
                    crate::remap_manifest::ensure_region_owns_its_files(region_id, &manifest)
                        .map(|()| HashMap::new());
                let _ = sender.send(result);
            });
            return;
        }

        let region = match self.regions.staging_region(region_id) {
            Ok(region) => region,
            Err(e) => {
                let _ = sender.send(Err(e));
                return;
            }
        };

        let same_table = request
            .input_regions
            .iter()
            .map(|r| r.table_id())
            .all(|t| t == region_id.table_id());

        if !same_table {
            let _ = sender.send(
                InvalidRequestSnafu {
                    region_id,
                    reason: "Input regions must be from the same table",
                }
                .fail(),
            );
            return;
        }

        let Some(staging_session) = region.staging_session() else {
            let _ = sender.send(error::RegionBusySnafu { region_id }.fail());
            return;
        };
        let region_metadata_loader = RegionMetadataLoader::new(
            self.config.clone(),
            self.object_store_manager.clone(),
            self.node_lease.is_enabled(),
            self.file_ref_manager.file_metadata_interner.clone(),
        );
        common_runtime::spawn_global(async move {
            let result = Self::fetch_and_remap_manifests(
                region,
                region_metadata_loader,
                staging_session,
                request.input_regions,
                request.new_partition_exprs,
                request.region_mapping,
            )
            .await;

            let _ = sender.send(result);
        });
    }

    // Fetches manifests for input regions, remaps them according to the provided
    // mapping and partition expressions.
    //
    // Returns a map from each new region to its relative staging manifest path.
    async fn fetch_and_remap_manifests(
        region: MitoRegionRef,
        region_metadata_loader: RegionMetadataLoader,
        staging_session: u64,
        input_regions: Vec<RegionId>,
        new_partition_exprs: HashMap<RegionId, PartitionExpr>,
        region_mapping: HashMap<RegionId, Vec<RegionId>>,
    ) -> Result<HashMap<RegionId, String>> {
        let now = Instant::now();
        let local = if input_regions == [region.region_id]
            && region.manifest_ctx.has_valid_leader_lease()
        {
            local_remap_manifest(&region, staging_session, &new_partition_exprs).await
        } else {
            None
        };
        let local_version = local.as_ref().map(|manifest| manifest.manifest_version);
        let manifests = if let Some(manifest) = local {
            HashMap::from([(region.region_id, manifest)])
        } else {
            let options = &region.version().options;
            let loader = &region_metadata_loader;
            let tasks = input_regions.iter().map(|&region_id| {
                let dir =
                    region_dir_from_table_dir(region.table_dir(), region_id, region.path_type());
                async move { loader.load_manifest(&dir, options).await }
            });
            try_join_all(tasks)
                .await
                .map_err(BoxedError::new)
                .context(FetchManifestsSnafu)?
                .into_iter()
                .zip(input_regions)
                .map(|(manifest, region_id)| {
                    let manifest = manifest.context(MissingManifestSnafu { region_id })?;
                    Ok((region_id, manifest))
                })
                .collect::<Result<_>>()?
        };
        let mut mapper = RemapManifest::new(manifests, new_partition_exprs, region_mapping);
        let remap_result = mapper.remap_manifests()?;

        // Write new manifests to staging blob storage.
        let manifest_manager = region.manifest_ctx.manifest_manager.write().await;
        // Staging may have ended while the mapper was building the targets.
        ensure!(
            region.staging_session() == Some(staging_session),
            error::RegionBusySnafu {
                region_id: region.region_id
            }
        );
        if let Some(version) = local_version {
            ensure!(
                region.manifest_ctx.has_valid_leader_lease()
                    && manifest_manager
                        .committed_manifest_if_certain()
                        .is_some_and(|m| m.manifest_version == version),
                error::RegionBusySnafu {
                    region_id: region.region_id
                }
            );
        }
        let manifest_storage = manifest_manager.store();
        let staging_blob_storage = manifest_storage.staging_storage().blob_storage().clone();
        let mut tasks = Vec::with_capacity(remap_result.new_manifests.len());

        for (remap_region_id, manifest) in &remap_result.new_manifests {
            let bytes = serde_json::to_vec(&manifest).context(error::SerializeManifestSnafu {
                region_id: *remap_region_id,
            })?;
            let key = remap_manifest_key(remap_region_id);
            tasks.push(async {
                debug!(
                    "Putting manifest to staging blob storage, region_id: {}, key: {}",
                    *remap_region_id, key
                );
                staging_blob_storage.put(&key, bytes).await?;
                Ok((*remap_region_id, key))
            });
        }
        let r = try_join_all(tasks).await?;
        info!(
            "Remap manifests cost: {:?}, region: {}",
            now.elapsed(),
            region.region_id
        );

        Ok(r.into_iter().collect::<HashMap<_, _>>())
    }
}

/// Reuses only the committed view. A lost commit response can leave storage
/// ahead of the installed manifest even though the region is now staging.
async fn local_remap_manifest(
    region: &MitoRegionRef,
    session: u64,
    targets: &HashMap<RegionId, PartitionExpr>,
) -> Option<Arc<RegionManifest>> {
    let info = region.manifest_ctx.staging_partition_info()?;
    let target = targets
        .get(&region.region_id)
        .map(|expr| expr.as_json_str())
        .transpose()
        .ok()?;
    if info.partition_expr() != target.as_deref() {
        return None;
    }

    let (snapshot, store) = {
        let manager = region.manifest_ctx.manifest_manager.read().await;
        (manager.committed_manifest_if_certain()?, manager.store())
    };
    if store
        .has_version_after(snapshot.manifest_version)
        .await
        .ok()?
        || !region.manifest_ctx.has_valid_leader_lease()
    {
        return None;
    }
    (region.staging_session() == Some(session)).then_some(snapshot)
}

fn remap_manifest_key(region_id: &RegionId) -> String {
    format!("remap_manifest_{}", region_id.as_u64())
}
