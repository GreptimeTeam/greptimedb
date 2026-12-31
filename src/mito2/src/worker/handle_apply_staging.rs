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

use common_telemetry::{debug, info};
use futures::stream::{self, StreamExt};
use parquet::file::metadata::PageIndexPolicy;
use store_api::logstore::LogStore;
use store_api::region_request::ApplyStagingManifestRequest;
use store_api::storage::RegionId;
use tokio::sync::oneshot;

use crate::error::{RegionStateSnafu, Result, StagingPartitionExprMismatchSnafu, UnexpectedSnafu};
use crate::manifest::action::{RegionEdit, RemapStagingBlob};
use crate::manifest::storage::manifest_dir;
use crate::manifest::storage::staging::{StagingBlobStorage, staging_blob_path};
use crate::region::version::NEW_REGION_IMPORT_SEQUENCE;
use crate::region::{LeaderState, MitoRegionRef, RegionAction, RegionState};
use crate::request::{
    BackgroundNotify, OptionOutputTx, RegionEditRequest, SplitFileSequence, SplitImportOrder,
    SplitSourceSequences, WorkerRequest, WorkerRequestWithTime,
};
use crate::sst::file::{FileFormat, FileMeta, FileMetaRef};
use crate::sst::location::region_dir_from_table_dir;
use crate::sst::parquet::format::{need_override_sequence, stored_row_sequence_bounds};
use crate::sst::parquet::metadata::{MetadataLoader, sequence_leaf_index};
use crate::sst::parquet::reader::MetadataCacheMetrics;
use crate::worker::RegionWorkerLoop;
use crate::worker::drain_ended_staging;
use crate::worker::handle_reload::notify_if_fenced;

impl<S: LogStore> RegionWorkerLoop<S> {
    pub(crate) async fn handle_apply_staging_manifest_request(
        &mut self,
        region_id: RegionId,
        request: ApplyStagingManifestRequest,
        sender: OptionOutputTx,
    ) {
        let region = match self.get_region_for_action(region_id, RegionAction::ApplyStaging) {
            Ok(region) => region,
            Err(e) => {
                sender.send(Err(e));
                return;
            }
        };

        if !region.is_staging() {
            let manifest_partition_expr = region.metadata().partition_expr.as_ref().cloned();
            let is_match = manifest_partition_expr.as_ref() == Some(&request.partition_expr);
            debug!(
                "region {} manifest partition expr: {:?}, request partition expr: {:?}",
                region_id, manifest_partition_expr, request.partition_expr
            );
            if is_match {
                // If current partition expr is already the same as the request,
                // treats the region already applied the staging manifest.
                info!(
                    "Region {} already applied the staging manifest, partition expr: {}, ignore the apply staging manifest request",
                    region_id, request.partition_expr
                );
                sender.send(Ok(0));
                return;
            }

            sender.send(
                RegionStateSnafu {
                    region_id,
                    state: region.state(),
                    expect: RegionState::Leader(LeaderState::STAGING),
                }
                .fail(),
            );
            return;
        }

        let staging_partition_info = region.state_control().staging_partition_info();

        let staging_partition_expr = staging_partition_info
            .as_ref()
            .and_then(|info| info.partition_expr());
        // If the partition expr mismatch, return error.
        if staging_partition_expr != Some(request.partition_expr.as_str()) {
            sender.send(
                StagingPartitionExprMismatchSnafu {
                    manifest_expr: staging_partition_info
                        .as_ref()
                        .and_then(|info| info.partition_expr().map(ToString::to_string)),
                    request_expr: request.partition_expr,
                }
                .fail(),
            );
            return;
        }

        let worker_sender = self.sender.clone();
        self.request_queue.begin_applying_staging(region_id);
        common_runtime::spawn_global(async move {
            let result = Self::apply_staging_manifest(&worker_sender, &region, request).await;
            let _ = worker_sender
                .send(WorkerRequestWithTime::new(WorkerRequest::Background {
                    region_id,
                    notify: BackgroundNotify::ApplyStagingFinished(region),
                }))
                .await;
            sender.send(result.map(|_| 0));
        });
    }

    async fn apply_staging_manifest(
        worker_sender: &tokio::sync::mpsc::Sender<WorkerRequestWithTime>,
        region: &MitoRegionRef,
        request: ApplyStagingManifestRequest,
    ) -> Result<()> {
        let region_id = region.region_id;
        let (edit, split_import_order) = Self::fetch_staging_edit(region, &request).await?;
        let (tx, rx) = oneshot::channel();
        info!("Applying staging manifest request to region {}", region_id);
        let mut request =
            RegionEditRequest::new(region_id, edit, false, tx).for_staging(request.partition_expr);
        request.split_import_order = split_import_order;
        let _ = worker_sender
            .send(WorkerRequestWithTime::new(WorkerRequest::Background {
                region_id,
                notify: BackgroundNotify::StagingEditReady(region.clone(), request),
            }))
            .await;
        rx.await.map_err(|_| {
            UnexpectedSnafu {
                reason: "edit region receiver channel closed",
            }
            .build()
        })??;
        let manager = region.manifest_ctx.manifest_manager.write().await;
        let drain = drain_ended_staging(worker_sender, region);
        match region.end_staging(manager, drain).await {
            Ok(Some(payload)) => payload.fire().await,
            Ok(None) => {}
            Err(e) => {
                notify_if_fenced(worker_sender, region).await;
                return Err(e);
            }
        }
        Ok(())
    }

    /// The central region retains the blob until the other targets have applied it.
    async fn fetch_staging_edit(
        region: &MitoRegionRef,
        request: &ApplyStagingManifestRequest,
    ) -> Result<(RegionEdit, Option<SplitImportOrder>)> {
        let split_staging = region.state_control().split_import_staging();
        let source = request.central_region_id;
        let region_dir = region_dir_from_table_dir(region.table_dir(), source, region.path_type());
        let staging_blob_path = staging_blob_path(&manifest_dir(&region_dir));
        let staging_blob_storage = StagingBlobStorage::new(
            staging_blob_path,
            region.access_layer().object_store().clone(),
        );
        let bytes = staging_blob_storage.get(&request.manifest_path).await?;
        let blob = RemapStagingBlob::decode_staged(&request.manifest_path, &bytes)?;
        let is_new_split_target = region.region_id != source
            && request.manifest_path == RemapStagingBlob::blob_key(source)
            && blob.partition_exprs.len() > 1
            && blob.partition_exprs.contains_key(&source);
        let edit = blob.into_region_edit(region.region_id, &request.partition_expr)?;

        let split_import_order = if is_new_split_target
            && let Some((staging_session, info)) = split_staging
            && info.import_sequence == Some(NEW_REGION_IMPORT_SEQUENCE)
            && (info.split_import_sequences.is_some()
                || region.version_control.current().last_sequence == NEW_REGION_IMPORT_SEQUENCE)
            && let Some(sequences) =
                Self::prove_split_file_sequences(region, source, &edit.files_to_add).await?
        {
            Some(SplitImportOrder {
                staging_session,
                sequences: Arc::new(sequences),
            })
        } else {
            None
        };

        Ok((edit, split_import_order))
    }

    /// Resolves how the source reads every Parquet file in the split.
    async fn prove_split_file_sequences(
        region: &MitoRegionRef,
        source_region_id: RegionId,
        files: &[FileMetaRef],
    ) -> Result<Option<SplitSourceSequences>> {
        if files.is_empty()
            || files
                .iter()
                .any(|file| !matches!(file.format, FileFormat::Parquet))
        {
            return Ok(None);
        }

        let region = region.clone();
        let mut reads = stream::iter(files.to_vec())
            .map(move |file| {
                let region = region.clone();
                async move {
                    Self::split_source_file_sequence(&region, source_region_id, &file)
                        .await
                        .map(|sequence| (file.file_id, sequence))
                }
            })
            .buffered(8);

        let mut sequences = HashMap::with_capacity(files.len());
        while let Some(proof) = reads.next().await {
            let (file_id, Some(sequence)) = proof? else {
                return Ok(None);
            };
            sequences.insert(file_id, sequence);
        }

        if sequences.len() == 1
            && matches!(
                sequences.values().next(),
                Some(SplitFileSequence::Uniform(_))
            )
        {
            return Ok(None);
        }

        Ok(Some(sequences))
    }

    /// Determines whether the source reads a uniform sequence or the stored ones.
    async fn split_source_file_sequence(
        region: &MitoRegionRef,
        source_region_id: RegionId,
        file: &FileMeta,
    ) -> Result<Option<SplitFileSequence>> {
        if file.region_id != source_region_id
            && let Some(sequence) = file.sequence
        {
            return Ok(Some(SplitFileSequence::Uniform(sequence.get())));
        }

        let path = file.file_path(region.table_dir(), region.path_type());
        let access_layer = region.access_layer();
        let mut loader =
            MetadataLoader::new(access_layer.object_store().clone(), &path, file.file_size);
        loader.with_page_index_policy(PageIndexPolicy::Skip);
        let mut metrics = MetadataCacheMetrics::default();
        let metadata = loader.load(&mut metrics).await?;
        let Some(sequence_column) = sequence_leaf_index(metadata.file_metadata().schema_descr())
        else {
            return Ok(None);
        };

        let sequence = match stored_row_sequence_bounds(&metadata, sequence_column) {
            Some((0, 0))
                if file.region_id == source_region_id
                    && !file.preserve_row_sequence
                    && need_override_sequence(&metadata) =>
            {
                SplitFileSequence::Uniform(file.sequence.map_or(0, |sequence| sequence.get()))
            }
            Some((min, max)) if min == max => SplitFileSequence::Uniform(max),
            Some((_, max)) => SplitFileSequence::Stored { max },
            // Without complete statistics the source reader uses the physical column.
            None => SplitFileSequence::Stored {
                max: loader
                    .read_max_row_sequence(metadata, sequence_column)
                    .await?,
            },
        };
        Ok(Some(sequence))
    }
}
