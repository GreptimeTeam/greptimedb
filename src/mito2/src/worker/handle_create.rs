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

//! Handling create request.

use common_meta::instruction::PRIVATE_SPLIT_OPTION;
use common_telemetry::info;
use snafu::ensure;
use store_api::logstore::LogStore;
use store_api::metadata::RegionMetadataBuilder;
use store_api::region_request::{AffectedRows, PathType, RegionCreateRequest};
use store_api::storage::RegionId;

use crate::error::{InvalidRequestSnafu, Result};
use crate::region::opener::{RegionOpener, check_recovered_region};
use crate::sst::index::handler::IndexKindProviderRef;
#[cfg(feature = "hdfs-object-store")]
use crate::temp_file_sweeper;
use crate::worker::{RegionWorkerLoop, index_registry};

impl<S: LogStore> RegionWorkerLoop<S> {
    pub(crate) async fn handle_create_request(
        &mut self,
        region_id: RegionId,
        mut request: RegionCreateRequest,
    ) -> Result<AffectedRows> {
        // This marker belongs to the Create RPC, not to the region's persistent options.
        let private_split = if let Some(value) = request.options.remove(PRIVATE_SPLIT_OPTION) {
            ensure!(
                value == "true"
                    && request.path_type == PathType::Bare
                    && request
                        .partition_expr_json
                        .as_ref()
                        .is_some_and(|s| !s.is_empty()),
                InvalidRequestSnafu {
                    region_id,
                    reason: "Private split requires a native target partition",
                }
            );
            true
        } else {
            false
        };

        // Direct SST writers receive RegionMetadata without the region options. Carry the
        // table window on the time index so all writers use the same bucket grid.
        #[cfg(feature = "enterprise")]
        {
            use store_api::mito_engine_options::SketchWindow;
            if let Some(value) = request.options.get(SketchWindow::KEY) {
                let window = value
                    .parse::<SketchWindow>()
                    .map_err(|reason| crate::error::InvalidRegionOptionsSnafu { reason }.build())?;
                store_api::metadata::ColumnMetadata::set_sketch_window(
                    &mut request.column_metadatas,
                    Some(window.to_string()),
                );
            }
        }
        // Checks whether the table exists.
        if let Some(region) = self.regions.get_region(region_id) {
            // Region already exists.
            check_recovered_region(
                &region.metadata(),
                region_id,
                &request.column_metadatas,
                &request.primary_key,
            )?;
            if private_split {
                ensure!(
                    region.is_private_split()
                        && region.metadata().partition_expr == request.partition_expr_json,
                    InvalidRequestSnafu {
                        region_id,
                        reason: "Private split target is not in its original staging session",
                    }
                );
            }

            return Ok(0);
        }

        // Convert the request into a RegionMetadata and validate it.
        let mut builder = RegionMetadataBuilder::new(region_id);
        for column in request.column_metadatas {
            builder.push_column_metadata(column);
        }
        builder.primary_key(request.primary_key);
        if let Some(expr_json) = request.partition_expr_json.as_ref() {
            builder.partition_expr_json(Some(expr_json.clone()));
        }

        // Create a MitoRegion from the RegionMetadata.
        let requirements = request.requirements;
        let registry = index_registry(&self.config, self.plugins.get::<IndexKindProviderRef>())?;
        let opener = RegionOpener::new(
            region_id,
            &request.table_dir,
            request.path_type,
            self.node_lease.clone(),
            self.memtable_builder_provider.clone(),
            self.object_store_manager.clone(),
            self.purge_scheduler.clone(),
            self.puffin_manager_factory.clone(),
            self.intermediate_manager.clone(),
            self.time_provider.clone(),
            self.file_ref_manager.clone(),
            self.partition_expr_fetcher.clone(),
        )
        .metadata_builder(builder)
        .parse_options(request.options)?
        .cache(Some(self.cache_manager.clone()))
        .hook(self.plugins.get())
        .with_index_registry(registry);

        opener.ensure_region_requirements(requirements)?;

        let region = opener
            .create_or_open(&self.config, &self.wal, private_split)
            .await?;
        if private_split {
            region.init_private_split()?;
        }

        // A Create retried after a crash opens an existing region as a leader
        // without a role-state change, so sweep here as well.
        #[cfg(feature = "hdfs-object-store")]
        temp_file_sweeper::spawn_region_sweep(
            region.access_layer(),
            region_id,
            self.config.gc.unknown_file_lingering_time,
            self.sweep_limiter.clone(),
        );

        info!(
            "A new region created with requirement {:?}, worker: {}, region: {:?}",
            requirements,
            self.id,
            region.metadata()
        );

        self.region_count.inc();

        // Notify the region hook that the region has been opened (created).
        // Fires before registration; allocates nothing when no hook is registered.
        if let Some(hook) = region.manifest_ctx.hook() {
            hook.on_region_opened(region_id, &region.metadata()).await;
        }

        // The region takes writes under the node lease until its first Leader grant.
        self.node_lease.seed(&region.manifest_ctx.leader_deadline);
        // Insert the MitoRegion into the RegionMap.
        self.register_region(region);

        Ok(0)
    }
}
